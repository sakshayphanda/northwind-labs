import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from fastapi.testclient import TestClient

from broker.api import create_app
from broker.replay import TRACE, TraceSubmission, load_trace, replay, submit_trace_jobs
from broker.simulation import Broker, CapacityUnavailable, Conflict, Node
from broker.store import Store


class PredictableProvider:
    def __init__(self, reject=0, fail=0):
        self.reject = reject
        self.fail = fail

    def launch_node(self, node_id, team, capacity, now):
        if self.reject:
            self.reject -= 1
            raise CapacityUnavailable
        fails = self.fail > 0
        if fails:
            self.fail -= 1
        return Node(node_id, team, capacity, now, now + (900 if fails else 240), fails)

    def terminate_node(self, node, now, status="terminated"):
        node.status = status
        node.terminated_at = now


class BrokerTests(unittest.TestCase):
    def test_same_team_shares_capacity_and_cancellation_releases_it(self):
        broker = Broker(0)
        broker.provider = PredictableProvider()
        first, _ = broker.submit("vision", 2, 30, "normal", "a")
        second, _ = broker.submit("vision", 2, 30, "normal", "b")
        other, _ = broker.submit("speech", 2, 30, "normal", "c")
        queued, _ = broker.submit("speech", 8, 30, "low", "d")
        broker.schedule()
        broker.finish(queued, "cancelled")
        broker.advance(240)
        self.assertEqual(first.node_id, second.node_id)
        self.assertNotEqual(first.node_id, other.node_id)
        self.assertIsNone(queued.started_at)
        self.assertEqual(broker.used_gpus()[first.node_id], 4)

        broker.advance(300)
        broker.finish(first, "cancelled")
        broker.finish(first, "cancelled")
        self.assertEqual(broker.used_gpus()[first.node_id], 2)
        self.assertIsNone(broker.nodes[first.node_id].idle_since)
        with self.assertRaises(Conflict):
            broker.finish(first, "succeeded")

    def test_rejected_launch_and_failed_boot_recover(self):
        broker = Broker(0)
        broker.provider = PredictableProvider(reject=2, fail=1)
        job, _ = broker.submit("vision", 1, 2, "high", "a")
        broker.schedule()
        broker.advance(120)
        self.assertEqual(len(broker.nodes), 1)
        self.assertEqual(broker.capacity_rejections, 2)
        broker.advance(1260)
        self.assertEqual(broker.nodes[1].status, "failed")
        self.assertEqual(job.started_at, 1260)

    def test_reaping_and_cost_windows_split_the_minimum(self):
        broker = Broker(0, idle_minutes=0)
        broker.provider = PredictableProvider()
        job, _ = broker.submit("vision", 2, 2, "normal", "short")
        broker.schedule()
        broker.advance(360)
        self.assertEqual(job.status, "succeeded")
        self.assertEqual(len(broker.active_nodes()), 1)
        broker.advance(361)
        self.assertEqual(broker.nodes[1].terminated_at, 361)

        first = broker.cost(0, 300)
        last = broker.cost(300, 361)
        total = broker.cost(0, 361)
        self.assertAlmostEqual(total["gpu_hours"], 2 * 120 / 3600)
        self.assertAlmostEqual(total["cost_usd"], 4.50 * 600 / 3600)
        for field in ("gpu_hours", "cost_usd"):
            self.assertAlmostEqual(first[field] + last[field], total[field])
            self.assertEqual(broker.cost(361, 361)[field], 0)

    def test_node_cap_and_age_promotion(self):
        broker = Broker(0)
        broker.provider = PredictableProvider()
        for index in range(11):
            broker.submit(f"team-{index}", 8, 30, "low", str(index))
        broker.schedule()
        broker.advance(240)
        self.assertEqual(len(broker.active_nodes()), 10)
        self.assertEqual(broker.jobs[11].status, "queued")
        broker.advance(4700)
        self.assertEqual(broker.jobs[11].status, "succeeded")

        old, _ = broker.submit("vision", 1, 30, "low", "old")
        broker.advance(8300)
        fresh, _ = broker.submit("vision", 1, 30, "high", "fresh")
        self.assertLess(broker.queue_order(old), broker.queue_order(fresh))
        peer, _ = broker.submit("speech", 1, 30, "high", "peer")
        broker.record_team_grant("vision")
        self.assertLess(broker.queue_order(peer), broker.queue_order(old))

    def test_replay_queues_same_time_submissions_before_scheduling(self):
        broker = Broker(0)
        broker.provider = PredictableProvider()
        submissions = [
            TraceSubmission(0, "vision", 2, 5, 5, "low", "succeeded"),
            TraceSubmission(240, "vision", 1, 5, 5, "normal", "succeeded"),
            TraceSubmission(240, "vision", 4, 5, 5, "high", "succeeded"),
        ]

        submit_trace_jobs(broker, submissions)

        self.assertEqual(broker.jobs[3].started_at, 240)
        self.assertEqual(broker.jobs[1].status, "queued")
        self.assertEqual(broker.jobs[2].status, "queued")

    def test_trace_replays_failed_and_cancelled_rows_for_full_runtime(self):
        rows, stats = load_trace(TRACE)
        self.assertEqual(stats, {"rows": 494, "duplicates": 14, "invalid": 2})
        fair = replay(rows, "fair", 10, 42)
        fifo = replay(rows, "fifo", 10, 42)
        self.assertEqual(len(fair.jobs), 478)
        for job, row in zip(fair.jobs.values(), rows):
            self.assertEqual(job.status, row.outcome)
            self.assertEqual(job.finished_at - job.started_at, row.actual_minutes * 60)
        self.assertAlmostEqual(fair.cost(fair.origin, fair.now)["gpu_hours"],
                               fifo.cost(fifo.origin, fifo.now)["gpu_hours"])
        self.assertFalse(fair.active_nodes())


class StoreTests(unittest.TestCase):
    def test_migrates_legacy_database_and_rolls_back_failed_mutations(self):
        broker = Broker(1740960000, seed=0)
        job, _ = broker.submit("vision", 2, 5, "high", "legacy")
        broker.schedule()
        broker.advance(broker.now + 500)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "legacy.sqlite3"
            with sqlite3.connect(path) as db:
                db.execute("CREATE TABLE broker (id INTEGER PRIMARY KEY, state TEXT NOT NULL)")
                db.execute("INSERT INTO broker VALUES (1, ?)", (json.dumps(broker.snapshot()),))

            store = Store(path, Broker(0))
            with store.broker() as migrated:
                self.assertEqual(migrated.snapshot(), broker.snapshot())
            with self.assertRaises(RuntimeError), store.broker(write=True) as mutation:
                mutation.finish(mutation.jobs[job.id], "cancelled")
                raise RuntimeError("Abort the transaction")
            with Store(path, Broker(0)).broker() as reopened:
                self.assertEqual(reopened.snapshot(), broker.snapshot())
                existing, created = reopened.submit("vision", 2, 5, "high", "legacy")
                self.assertEqual(existing.id, job.id)
                self.assertFalse(created)

    def test_advancing_clock_does_not_rewrite_completed_jobs(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / "broker.sqlite3", Broker(0))
            with store.broker(write=True) as broker:
                job, _ = broker.submit("vision", 1, 30, "low", "a")
                broker.finish(job, "cancelled")
            with store.connect() as db:
                db.execute(
                    "CREATE TRIGGER protect_history BEFORE UPDATE ON jobs "
                    "BEGIN SELECT RAISE(ABORT, 'Unchanged job was rewritten'); END"
                )
            with store.broker(write=True) as broker:
                broker.advance(broker.now + 300)
                broker.submit("speech", 1, 30, "normal", "b")
            with store.broker() as reopened:
                self.assertEqual(reopened.now, 300)
                self.assertEqual([job.status for job in reopened.jobs.values()], ["cancelled", "queued"])


class HttpTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "broker.sqlite3"
        self.open_client()
        self.addCleanup(lambda: self.client.close())

    def open_client(self):
        store = Store(self.path, Broker(1740960000, seed=0))
        self.client = TestClient(create_app(store))

    def request(self, method, route, body=None, key=None, content_type="application/json"):
        headers = {"Content-Type": content_type}
        if key is not None:
            headers["Idempotency-Key"] = key
        path = route if route.startswith("/") else f"/api/{route}"
        response = self.client.request(method, path, json=body, headers=headers)
        return response.status_code, response.json()

    def test_concurrent_idempotency_and_restart(self):
        payload = {"team": "vision", "gpus": 2, "estimated_minutes": 30}

        def submit(_):
            return self.request("POST", "jobs", payload, "same-key")

        with ThreadPoolExecutor(max_workers=4) as concurrent:
            results = list(concurrent.map(submit, range(4)))
        self.assertEqual(sorted(status for status, _ in results), [200, 200, 200, 201])
        self.assertEqual({job["id"] for _, job in results}, {1})
        self.assertEqual(self.request("POST", "jobs", {**payload, "gpus": 4}, "same-key")[0], 409)
        self.assertEqual(self.request("GET", "queue")[1][0]["id"], 1)
        self.assertEqual(self.request("POST", "jobs/1/complete", {"outcome": "succeeded"})[0], 409)
        self.assertEqual(self.request("POST", "clock/advance", {"seconds": 1000})[0], 200)
        before = self.request("GET", "state")
        self.assertEqual(before[1]["jobs"][0]["status"], "running")
        self.assertTrue(before[1]["nodes"])
        self.assertGreater(before[1]["cost"]["cost_usd"], 0)
        self.client.close()
        self.open_client()
        self.assertEqual(self.request("GET", "state"), before)
        self.assertEqual(submit(0)[0], 200)
        self.assertEqual(self.request("POST", "jobs/1/complete", {"outcome": "failed"})[1]["status"], "failed")
        self.assertEqual(self.request("POST", "clock/advance", {"seconds": 1000})[0], 200)
        self.assertEqual(self.request("GET", "nodes")[1], [])
        self.assertEqual(self.request("GET", "nodes?history=true")[1][0]["status"], "terminated")
        self.assertEqual(self.request("GET", "cost?lookback=300")[0], 200)
        self.assertEqual(self.request("GET", "cost?end=2030-01-01T00%3A00%3A00Z")[0], 400)

    def test_rejects_invalid_requests(self):
        self.assertEqual(self.request("GET", "jobs/999")[0], 404)
        self.assertEqual(self.request("POST", "jobs", {"team": "vision", "gpus": 3}, "key")[0], 400)
        self.assertEqual(self.request("POST", "clock/advance", {"seconds": -1})[0], 400)
        self.assertEqual(self.request("POST", "jobs", {}, content_type="text/plain")[0], 415)
        self.assertEqual(self.request("POST", "jobs", {"team": "a" * 8192})[0], 413)
        self.assertEqual(self.request("GET", "cost?start=")[0], 400)
        self.assertEqual(self.request("POST", "unknown", {})[0], 404)

    def test_openapi_lists_full_routes_and_submission_schema(self):
        status, schema = self.request("GET", "/openapi.json")
        self.assertEqual(status, 200)
        submit = schema["paths"]["/api/jobs"]["post"]
        self.assertEqual(submit["parameters"][0]["name"], "Idempotency-Key")
        self.assertIn("application/json", submit["requestBody"]["content"])
        self.assertEqual(self.client.get("/docs").status_code, 200)

    def test_write_routes_require_the_api_prefix(self):
        payload = {"team": "vision", "gpus": 1, "estimated_minutes": 30}
        self.assertEqual(self.request("POST", "/other/jobs", payload, "new-job")[0], 404)
        self.assertEqual(self.request("GET", "queue")[1], [])

    def test_dashboard_and_queue_use_the_same_scheduling_order(self):
        payload = {"team": "vision", "gpus": 8, "estimated_minutes": 30}
        _, low = self.request("POST", "jobs", {**payload, "priority": "low"}, "low")
        _, high = self.request("POST", "jobs", {**payload, "priority": "high"}, "high")
        _, queue = self.request("GET", "queue")
        _, dashboard = self.request("GET", "state")
        self.assertEqual([job["id"] for job in queue], [high["id"], low["id"]])
        self.assertEqual(dashboard["jobs"], queue)

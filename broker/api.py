"""Run the HTTP API and serve the built Angular dashboard."""

import argparse
import json
import mimetypes
import sqlite3
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

from .replay import demo, timestamp
from .simulation import Broker, COMPLETION_OUTCOMES, Conflict, NODE_LIMIT
from .store import Store

WEB_ROOT = Path(__file__).resolve().parents[1] / "web" / "dist" / "broker" / "browser"
API_PREFIX = "/api/"
MAX_REQUEST_BODY_BYTES = 8192
MAX_CLOCK_ADVANCE_SECONDS = 7 * 86400


class RequestError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def send_bytes(self, status, payload, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(payload)

    def send_json(self, status, value):
        self.send_bytes(status, json.dumps(value).encode("utf-8"), "application/json; charset=utf-8")

    def json_body(self):
        lengths = self.headers.get_all("Content-Length", ["0"])
        if (self.headers.get("Transfer-Encoding") or len(lengths) != 1
                or not lengths[0].isascii() or not lengths[0].isdigit()):
            raise ValueError("Provide a single valid Content-Length for the request body")
        length = int(lengths[0])
        if length == 0:
            return {}
        if length > MAX_REQUEST_BODY_BYTES:
            raise RequestError(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                f"Request body exceeds {MAX_REQUEST_BODY_BYTES} bytes",
            )
        if self.headers.get_content_type() != "application/json":
            raise RequestError(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, "Use Content-Type: application/json")
        data = self.rfile.read(length)
        if len(data) != length:
            raise ValueError("Incomplete request body")
        try:
            body = json.loads(data.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            raise ValueError("Provide valid UTF-8 JSON") from exc
        if not isinstance(body, dict):
            raise ValueError("Provide a JSON object")
        return body

    def serve_static(self, path):
        if path == "/":
            path = "/index.html"
        target = (WEB_ROOT / unquote(path).lstrip("/")).resolve()
        if target.is_relative_to(WEB_ROOT) and target.is_file():
            content_type = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
            self.send_bytes(HTTPStatus.OK, target.read_bytes(), content_type)
        elif path == "/index.html":
            self.send_json(HTTPStatus.NOT_FOUND, {"error": "Build the dashboard with npm --prefix web run build"})
        else:
            self.send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def dispatch(self):
        try:
            url = urlsplit(self.path)
            if not url.path.startswith(API_PREFIX):
                if self.command == "GET":
                    self.serve_static(url.path)
                    return
                raise RequestError(HTTPStatus.NOT_FOUND, "Not found")

            parts = url.path.removeprefix(API_PREFIX).split("/")
            write = self.command == "POST"
            body = self.json_body() if write else {}
            query = parse_qs(url.query, keep_blank_values=True, max_num_fields=32)
            with self.server.store.broker(write=write) as broker:
                if write:
                    status, result = self.write_route(broker, parts, body)
                else:
                    status, result = self.read_route(broker, parts, query)
        except RequestError as exc:
            status, result = exc.status, {"error": str(exc)}
        except (ValueError, OverflowError) as exc:
            status, result = HTTPStatus.BAD_REQUEST, {"error": str(exc)}
        except Conflict as exc:
            status, result = HTTPStatus.CONFLICT, {"error": str(exc)}
        except sqlite3.OperationalError as exc:
            self.log_error("SQLite operation failed: %s", exc)
            status, result = HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Database unavailable. Retry shortly."}
        self.send_json(status, result)

    do_GET = do_POST = dispatch

    def read_route(self, broker, parts, query):
        match parts:
            case ["state"]:
                return HTTPStatus.OK, self.dashboard_state(broker, self.cost_report(broker, query))
            case ["cost"]:
                return HTTPStatus.OK, self.cost_report(broker, query)
            case ["queue"]:
                return HTTPStatus.OK, self.queued_jobs(broker)
            case ["nodes"]:
                return HTTPStatus.OK, self.nodes(broker, history=query.get("history") == ["true"])
            case ["jobs", job_id]:
                return HTTPStatus.OK, self.find_job(broker, job_id).public()
            case _:
                raise RequestError(HTTPStatus.NOT_FOUND, "Not found")

    def write_route(self, broker, parts, body):
        match parts:
            case ["jobs"]:
                job, created = broker.submit(
                    body.get("team"), body.get("gpus"), body.get("estimated_minutes"),
                    body.get("priority", "normal"), self.headers.get("Idempotency-Key"),
                )
                if created:
                    broker.schedule()
                return (HTTPStatus.CREATED if created else HTTPStatus.OK), job.public()
            case ["clock", "advance"]:
                seconds = body.get("seconds")
                if type(seconds) is not int or not 1 <= seconds <= MAX_CLOCK_ADVANCE_SECONDS:
                    raise ValueError(f"seconds must be an integer from 1 to {MAX_CLOCK_ADVANCE_SECONDS}")
                broker.advance(broker.now + seconds)
                return HTTPStatus.OK, {"now": broker.now}
            case ["jobs", job_id, ("cancel" | "complete") as action]:
                job = self.find_job(broker, job_id)
                outcome = "cancelled"
                if action == "complete":
                    outcome = body.get("outcome")
                    if outcome not in COMPLETION_OUTCOMES:
                        raise ValueError("outcome must be succeeded or failed")
                broker.finish(job, outcome)
                broker.schedule()
                return HTTPStatus.OK, job.public()
            case _:
                raise RequestError(HTTPStatus.NOT_FOUND, "Not found")

    @staticmethod
    def cost_report(broker, query):
        start = timestamp(query["start"][0]) if "start" in query else broker.origin
        end = timestamp(query["end"][0]) if "end" in query else broker.now
        if "lookback" in query and "start" not in query:
            seconds = int(query["lookback"][0])
            if seconds <= 0:
                raise ValueError("lookback must be a positive number of seconds")
            start = end - seconds
        return broker.cost(start, end)

    def dashboard_state(self, broker, report):
        other_jobs = [
            job.public() for job in reversed(broker.jobs.values()) if job.status != "queued"
        ]
        return {
            "now": broker.now,
            "origin": broker.origin,
            "node_limit": NODE_LIMIT,
            "idle_minutes": broker.idle_seconds // 60,
            "jobs": self.queued_jobs(broker) + other_jobs,
            "nodes": self.nodes(broker),
            "cost": report,
        }

    @staticmethod
    def find_job(broker, job_id):
        if not job_id.isascii() or not job_id.isdigit():
            raise RequestError(HTTPStatus.NOT_FOUND, "Not found")
        job = broker.jobs.get(int(job_id))
        if job is None:
            raise RequestError(HTTPStatus.NOT_FOUND, "Job not found")
        return job

    @staticmethod
    def queued_jobs(broker):
        queue = (job for job in broker.jobs.values() if job.status == "queued")
        return [job.public() for job in sorted(queue, key=broker.queue_order)]

    @staticmethod
    def nodes(broker, history=False):
        used = broker.used_gpus()
        nodes = broker.nodes.values() if history else broker.active_nodes()
        return [node.public(used.get(node.id, 0)) for node in nodes]


def make_server(address, store):
    server = ThreadingHTTPServer(address, Handler)
    server.store = store
    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("broker.sqlite3"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=8000, type=int)
    parser.add_argument("--idle-minutes", default=10, type=int, help="Idle timeout for a new database")
    parser.add_argument("--seed", default=42, type=int, help="Provider seed for a new database")
    parser.add_argument("--demo", action="store_true", help="Initialize a new database with trace jobs")
    args = parser.parse_args()
    if args.idle_minutes < 0:
        parser.error("--idle-minutes must be nonnegative")
    initial = demo(args.idle_minutes, args.seed) if args.demo else Broker(
        timestamp("2025-03-03T00:00:00Z"), args.idle_minutes, seed=args.seed,
    )
    with make_server((args.host, args.port), Store(args.db, initial)) as server:
        print(f"GPU Job Broker available at http://{args.host}:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()

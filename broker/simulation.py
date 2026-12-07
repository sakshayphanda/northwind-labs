"""Deterministic, event-driven scheduling and accounting."""

from dataclasses import asdict, dataclass
from random import Random

NODE_TYPES = {1: ("gpu-s", 100), 4: ("gpu-m", 450), 8: ("gpu-l", 850)}
GPU_REQUESTS = (1, 2, 4, 8)
PRIORITIES = ("low", "normal", "high")
COMPLETION_OUTCOMES = ("succeeded", "failed")
TERMINAL = (*COMPLETION_OUTCOMES, "cancelled")
NODE_LIMIT = 10
MINIMUM_SECONDS = 600
OUTAGE_WINDOW = 300
RETRY_SECONDS = 60
AGING_SECONDS = 1800


@dataclass
class Job:
    id: int
    team: str
    gpus: int
    estimated_minutes: int
    priority: str
    submitted_at: int
    idempotency_key: str
    status: str = "queued"
    node_id: int | None = None
    started_at: int | None = None
    finished_at: int | None = None
    simulated_minutes: int | None = None
    simulated_outcome: str = "succeeded"

    def public(self):
        values = asdict(self)
        for field in ("idempotency_key", "simulated_minutes", "simulated_outcome"):
            del values[field]
        return values

    @property
    def completion_at(self):
        minutes = self.simulated_minutes or self.estimated_minutes
        return self.started_at + minutes * 60


@dataclass
class Node:
    id: int
    team: str
    gpus: int
    launched_at: int
    boot_event_at: int
    boot_fails: bool
    status: str = "booting"
    ready_at: int | None = None
    idle_since: int | None = None
    terminated_at: int | None = None

    def public(self, used):
        values = asdict(self)
        del values["boot_event_at"], values["boot_fails"]
        return {**values, "type": NODE_TYPES[self.gpus][0], "used_gpus": used}


class CapacityUnavailable(Exception):
    pass


class FakeProvider:
    def __init__(self, seed):
        self.seed = seed

    def launch_node(self, node_id, team, capacity, now):
        # Every launch in the same affected five-minute window is rejected.
        window = Random(f"capacity:{self.seed}:{now // OUTAGE_WINDOW}")
        if window.random() < 0.08:
            raise CapacityUnavailable
        launch = Random(f"boot:{self.seed}:{node_id}")
        fails = launch.random() < 0.03
        seconds = 900 if fails else launch.randint(240, 480)
        return Node(node_id, team, capacity, now, now + seconds, fails)

    def terminate_node(self, node, now, status="terminated"):
        node.status = status
        node.terminated_at = now


class Broker:
    def __init__(self, now, idle_minutes=10, policy="fair", seed=42):
        self.now = now
        self.origin = now
        self.idle_seconds = idle_minutes * 60
        self.policy = policy
        self.seed = seed
        self.provider = FakeProvider(seed)
        self.jobs: dict[int, Job] = {}
        self.nodes: dict[int, Node] = {}
        self.keys: dict[str, int] = {}
        self.last_grant: dict[str, int] = {}
        self.grants = 0
        self.retry_at = None
        self.capacity_rejections = 0

    def snapshot(self):
        return {
            "now": self.now,
            "origin": self.origin,
            "idle_seconds": self.idle_seconds,
            "policy": self.policy,
            "seed": self.seed,
            "jobs": [asdict(job) for job in self.jobs.values()],
            "nodes": [asdict(node) for node in self.nodes.values()],
            "last_grant": self.last_grant,
            "grants": self.grants,
            "retry_at": self.retry_at,
            "capacity_rejections": self.capacity_rejections,
        }

    @classmethod
    def restore(cls, state):
        broker = cls(state["now"], state["idle_seconds"] // 60, state["policy"], state["seed"])
        for name in ("origin", "grants", "retry_at", "capacity_rejections"):
            setattr(broker, name, state[name])
        broker.last_grant = state["last_grant"].copy()
        broker.jobs = {job["id"]: Job(**job) for job in state["jobs"]}
        broker.keys = {job.idempotency_key: job.id for job in broker.jobs.values()}
        broker.nodes = {node["id"]: Node(**node) for node in state["nodes"]}
        return broker

    def submit(self, team, gpus, estimated_minutes, priority, key, *,
               actual_minutes=None, outcome="succeeded"):
        team = team.strip() if isinstance(team, str) else ""
        if not team or len(team) > 64:
            raise ValueError("team must contain 1–64 characters")
        if type(gpus) is not int or gpus not in GPU_REQUESTS:
            raise ValueError("gpus must be 1, 2, 4 or 8")
        if type(estimated_minutes) is not int or not 1 <= estimated_minutes <= 525600:
            raise ValueError("estimated_minutes must be an integer from 1 to 525600")
        if priority not in PRIORITIES:
            raise ValueError("priority must be low, normal or high")
        if not isinstance(key, str) or not key.strip() or len(key) > 128:
            raise ValueError("Idempotency-Key must contain 1–128 characters")
        if key in self.keys:
            job = self.jobs[self.keys[key]]
            if (job.team, job.gpus, job.estimated_minutes, job.priority) != (
                team, gpus, estimated_minutes, priority
            ):
                raise Conflict("Idempotency-Key was already used with a different payload")
            return job, False

        job = Job(len(self.jobs) + 1, team, gpus, estimated_minutes, priority, self.now, key,
                  simulated_minutes=actual_minutes, simulated_outcome=outcome)
        self.jobs[job.id] = job
        self.keys[key] = job.id
        return job, True

    def finish(self, job, outcome):
        if outcome not in TERMINAL:
            raise ValueError("Invalid terminal outcome")
        if job.status == outcome:
            return job
        if job.status in TERMINAL or (job.status != "running" and outcome != "cancelled"):
            raise Conflict(f"Cannot mark a {job.status} job as {outcome}")
        job.status = outcome
        job.finished_at = self.now
        if job.node_id is not None:
            if not any(
                other.node_id == job.node_id and other.status == "running"
                for other in self.jobs.values()
            ):
                self.nodes[job.node_id].idle_since = self.now
        return job

    def active_nodes(self):
        return [node for node in self.nodes.values() if node.terminated_at is None]

    def used_gpus(self):
        used = {}
        for job in self.jobs.values():
            if job.status == "running":
                used[job.node_id] = used.get(job.node_id, 0) + job.gpus
        return used

    def queue_order(self, job):
        if self.policy == "fifo":
            return (job.submitted_at, job.id)
        priority = min(2, PRIORITIES.index(job.priority) + (self.now - job.submitted_at) // AGING_SECONDS)
        return (-priority, self.last_grant.get(job.team, 0), job.submitted_at, job.id)

    def grant(self, team):
        self.grants += 1
        self.last_grant[team] = self.grants

    def schedule(self):
        active = self.active_nodes()
        used = self.used_gpus()
        reserved = {}
        pending = [job for job in self.jobs.values() if job.status == "queued"]
        if self.retry_at is not None and self.now >= self.retry_at:
            self.retry_at = None
        while pending:
            job = min(pending, key=self.queue_order)
            pending.remove(job)
            eligible = sorted(
                (node for node in active if node.team == job.team),
                key=lambda node: (node.gpus - used.get(node.id, 0), node.id),
            )
            ready = next((node for node in eligible if node.status == "ready"
                          and node.gpus - used.get(node.id, 0) >= job.gpus), None)
            if ready:
                job.status = "running"
                job.node_id = ready.id
                job.started_at = self.now
                ready.idle_since = None
                used[ready.id] = used.get(ready.id, 0) + job.gpus
                self.grant(job.team)
                continue

            booting = next((node for node in eligible if node.status == "booting"
                            and node.gpus - reserved.get(node.id, 0) >= job.gpus), None)
            if booting:
                reserved[booting.id] = reserved.get(booting.id, 0) + job.gpus
            elif len(active) < NODE_LIMIT and self.retry_at is None:
                capacity = next(size for size in NODE_TYPES if size >= job.gpus)
                try:
                    node = self.provider.launch_node(len(self.nodes) + 1, job.team, capacity, self.now)
                except CapacityUnavailable:
                    self.retry_at = self.now + RETRY_SECONDS
                    self.capacity_rejections += 1
                else:
                    self.nodes[node.id] = node
                    active.append(node)
                    reserved[node.id] = job.gpus
                    self.grant(job.team)

    def next_event(self):
        events = [job.completion_at for job in self.jobs.values() if job.status == "running"]
        for node in self.active_nodes():
            if node.status == "booting":
                events.append(node.boot_event_at)
            elif node.idle_since is not None:
                events.append(node.idle_since + self.idle_seconds + 1)
        if self.retry_at is not None:
            events.append(self.retry_at)
        return min(events, default=None)

    def advance(self, target, *, schedule_at_target=True):
        if target < self.now:
            raise ValueError("The clock cannot move backward")
        while (event := self.next_event()) is not None and event <= target:
            self.now = event
            for job in self.jobs.values():
                if job.status == "running" and job.completion_at == event:
                    self.finish(job, job.simulated_outcome)
            for node in self.active_nodes():
                if node.status == "booting" and node.boot_event_at == event:
                    if node.boot_fails:
                        self.provider.terminate_node(node, event, "failed")
                    else:
                        node.status = "ready"
                        node.ready_at = node.idle_since = event
                elif node.idle_since is not None and event - node.idle_since > self.idle_seconds:
                    self.provider.terminate_node(node, event)
            if event < target or schedule_at_target:
                self.schedule()
            else:
                break
        self.now = target

    def cost(self, start, end):
        if start > end or end > self.now:
            raise ValueError("Use a start on or before end, with end at or before the simulated clock")

        def overlap(first, last):
            return max(0, min(end, last) - max(start, first))

        teams = {}

        def team_totals(team):
            return teams.setdefault(team, {"gpu_seconds": 0, "cost_units": 0})

        for job in self.jobs.values():
            if job.started_at is not None:
                seconds = overlap(job.started_at, job.finished_at if job.finished_at is not None else self.now)
                if seconds:
                    team_totals(job.team)["gpu_seconds"] += job.gpus * seconds
        for node in self.nodes.values():
            stop = node.terminated_at if node.terminated_at is not None else self.now
            seconds = overlap(node.launched_at, stop)
            # Put the minimum-charge true-up in the window containing the final live second.
            if node.terminated_at is not None and start < stop <= end:
                seconds += max(0, MINIMUM_SECONDS - (stop - node.launched_at))
            if seconds:
                team_totals(node.team)["cost_units"] += seconds * NODE_TYPES[node.gpus][1]

        def public(totals):
            return {
                "gpu_hours": totals["gpu_seconds"] / 3600,
                "cost_usd": totals["cost_units"] / 360000,
            }

        return {
            "start": start,
            "end": end,
            "teams": [{"team": team, **public(totals)} for team, totals in sorted(teams.items())],
            **public({field: sum(team[field] for team in teams.values())
                      for field in ("gpu_seconds", "cost_units")}),
        }


class Conflict(Exception):
    pass

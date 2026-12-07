"""Normalize the supplied trace and replay it through the same broker as the API."""

import argparse
import csv
from dataclasses import dataclass
from datetime import datetime
from math import ceil
from pathlib import Path

from .simulation import Broker, GPU_REQUESTS, PRIORITIES, TERMINAL

TRACE = Path(__file__).resolve().parents[1] / "data" / "01a_trace.csv"
FIELDS = ("submitted_at", "team", "gpus", "estimated_minutes", "actual_minutes", "priority", "outcome")


def timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None or parsed.microsecond:
        raise ValueError("Timestamps require a UTC offset and whole-second precision")
    return int(parsed.timestamp())


@dataclass(frozen=True)
class Submission:
    at: int
    team: str
    gpus: int
    estimate: int
    actual: int
    priority: str
    outcome: str

    def submit(self, broker, key):
        broker.submit(self.team, self.gpus, self.estimate, self.priority, key,
                      actual_minutes=self.actual, outcome=self.outcome)


def load_trace(path):
    accepted = set()
    submissions = []
    stats = {"rows": 0, "duplicates": 0, "invalid": 0}
    with open(path, newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames != list(FIELDS):
            raise ValueError("Unexpected trace header")
        for row in reader:
            stats["rows"] += 1
            try:
                submission = Submission(
                    timestamp(row["submitted_at"]), row["team"].strip(), int(row["gpus"]),
                    int(row["estimated_minutes"]), int(row["actual_minutes"]),
                    row["priority"], row["outcome"],
                )
                if (None in row or submission.gpus not in GPU_REQUESTS
                        or not 1 <= len(submission.team) <= 64
                        or not 1 <= submission.estimate <= 525600 or submission.actual < 1
                        or submission.priority not in PRIORITIES or submission.outcome not in TERMINAL):
                    raise ValueError("Invalid trace row")
            except (ValueError, AttributeError, TypeError, OverflowError):
                stats["invalid"] += 1
                continue
            if submission in accepted:
                stats["duplicates"] += 1
                continue
            accepted.add(submission)
            submissions.append(submission)
    return sorted(submissions, key=lambda row: row.at), stats


def feed(broker, submissions):
    previous = None
    for index, row in enumerate(submissions, start=1):
        if row.at != previous:
            if previous is not None:
                broker.schedule()
            broker.advance(row.at, schedule_at_target=False)
            previous = row.at
        row.submit(broker, f"trace-{index}")
    broker.schedule()


def demo(idle_minutes, seed):
    submissions, _ = load_trace(TRACE)
    sample = submissions[:14]
    broker = Broker(sample[0].at, idle_minutes, seed=seed)
    feed(broker, sample)
    return broker


def replay(submissions, policy, idle_minutes, seed):
    broker = Broker(submissions[0].at, idle_minutes, policy, seed)
    feed(broker, submissions)
    deadline = submissions[-1].at + 7 * 86400
    while (event := broker.next_event()) is not None:
        if event > deadline:
            raise RuntimeError("Replay did not drain within seven days of the last submission")
        broker.advance(event)
    if any(job.status not in TERMINAL for job in broker.jobs.values()):
        raise RuntimeError("Replay ended with unfinished jobs")
    return broker


def summarize(broker):
    waits = {}
    for job in broker.jobs.values():
        waits.setdefault(job.team, []).append((job.started_at - job.submitted_at) / 60)
    costs = {row["team"]: row for row in broker.cost(broker.origin, broker.now)["teams"]}
    print("| Team | Jobs | p50 wait | p95 wait | p99 wait | GPU-hours | Cost |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for team, samples in sorted(waits.items()):
        samples.sort()
        count = len(samples)
        p50, p95, p99 = (samples[ceil(count * p) - 1] for p in (0.5, 0.95, 0.99))
        cost = costs[team]
        print(f"| {team} | {count} | {p50:.2f} | {p95:.2f} | {p99:.2f} | "
              f"{cost['gpu_hours']:.2f} | ${cost['cost_usd']:.2f} |")
    total = broker.cost(broker.origin, broker.now)
    failed = sum(node.status == "failed" for node in broker.nodes.values())
    within_ten = sum(wait <= 10 for samples in waits.values() for wait in samples)
    print(f"\nTotal ${total['cost_usd']:.2f}, {total['gpu_hours']:.2f} GPU-hours. "
          f"{within_ten}/{len(broker.jobs)} starts within 10 minutes.\n"
          f"{len(broker.nodes)} launches, {failed} boot failures, "
          f"{broker.capacity_rejections} rejected attempts.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path, nargs="?", default=TRACE)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--idle-minutes", type=int, default=10)
    args = parser.parse_args()
    if args.idle_minutes < 0:
        parser.error("--idle-minutes must be nonnegative")
    submissions, stats = load_trace(args.trace)
    if not submissions:
        parser.error("Trace has no valid submissions")
    print(f"{stats['rows']} input rows, {stats['duplicates']} duplicates, "
          f"{stats['invalid']} invalid, {len(submissions)} replayed. Waits in minutes.")
    for policy in ("fair", "fifo"):
        print(f"\n## {policy.upper()}\n")
        summarize(replay(submissions, policy, args.idle_minutes, args.seed))


if __name__ == "__main__":
    main()

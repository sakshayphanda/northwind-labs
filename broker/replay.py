"""Normalize the supplied trace and replay it through the same broker as the API."""

import argparse
import csv
from dataclasses import dataclass
from datetime import datetime
from itertools import groupby
from math import ceil
from pathlib import Path

from .simulation import Broker, GPU_REQUESTS, MAX_ESTIMATED_MINUTES, PRIORITIES, TERMINAL

TRACE = Path(__file__).resolve().parents[1] / "data" / "01a_trace.csv"
FIELDS = ("submitted_at", "team", "gpus", "estimated_minutes", "actual_minutes", "priority", "outcome")


def parse_utc_timestamp(value: str) -> int:
    """Convert an offset-aware ISO timestamp to whole Unix seconds."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None or parsed.microsecond:
        raise ValueError("Timestamps require a UTC offset and whole-second precision")
    return int(parsed.timestamp())


@dataclass(frozen=True)
class TraceSubmission:
    submitted_at: int
    team: str
    gpus: int
    estimated_minutes: int
    actual_minutes: int
    priority: str
    outcome: str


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
                submission = TraceSubmission(
                    submitted_at=parse_utc_timestamp(row["submitted_at"]),
                    team=row["team"].strip(),
                    gpus=int(row["gpus"]),
                    estimated_minutes=int(row["estimated_minutes"]),
                    actual_minutes=int(row["actual_minutes"]),
                    priority=row["priority"],
                    outcome=row["outcome"],
                )
                if (None in row or submission.gpus not in GPU_REQUESTS
                        or not 1 <= len(submission.team) <= 64
                        or not 1 <= submission.estimated_minutes <= MAX_ESTIMATED_MINUTES
                        or submission.actual_minutes < 1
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
    return sorted(submissions, key=lambda submission: submission.submitted_at), stats


def submit_trace_jobs(broker: Broker, submissions: list[TraceSubmission]) -> None:
    """Queue all submissions at a timestamp before choosing which jobs to start."""
    job_number = 0
    for submitted_at, batch in groupby(submissions, key=lambda job: job.submitted_at):
        broker.advance(submitted_at, schedule_at_target=False)
        for job in batch:
            job_number += 1
            broker.submit(
                job.team, job.gpus, job.estimated_minutes, job.priority, f"trace-{job_number}",
                actual_minutes=job.actual_minutes, outcome=job.outcome,
            )
        broker.schedule()


def create_demo_broker(idle_minutes, seed):
    submissions, _ = load_trace(TRACE)
    sample = submissions[:14]
    broker = Broker(sample[0].submitted_at, idle_minutes, seed=seed)
    submit_trace_jobs(broker, sample)
    return broker


def replay(submissions, policy, idle_minutes, seed):
    broker = Broker(submissions[0].submitted_at, idle_minutes, policy, seed)
    submit_trace_jobs(broker, submissions)
    deadline = submissions[-1].submitted_at + 7 * 86400
    while (event_time := broker.next_event_time()) is not None:
        if event_time > deadline:
            raise RuntimeError("Replay did not drain within seven days of the last submission")
        broker.advance(event_time)
    if any(job.status not in TERMINAL for job in broker.jobs.values()):
        raise RuntimeError("Replay ended with unfinished jobs")
    return broker


def print_replay_report(broker):
    waits = {}
    for job in broker.jobs.values():
        waits.setdefault(job.team, []).append((job.started_at - job.submitted_at) / 60)
    report = broker.cost(broker.origin, broker.now)
    costs = {row["team"]: row for row in report["teams"]}
    print("| Team | Jobs | p50 wait | p95 wait | p99 wait | GPU-hours | Cost |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for team, samples in sorted(waits.items()):
        samples.sort()
        count = len(samples)
        p50, p95, p99 = (samples[ceil(count * p) - 1] for p in (0.5, 0.95, 0.99))
        cost = costs[team]
        print(f"| {team} | {count} | {p50:.2f} | {p95:.2f} | {p99:.2f} | "
              f"{cost['gpu_hours']:.2f} | ${cost['cost_usd']:.2f} |")
    failed = sum(node.status == "failed" for node in broker.nodes.values())
    within_ten = sum(wait <= 10 for samples in waits.values() for wait in samples)
    print(f"\nTotal ${report['cost_usd']:.2f}, {report['gpu_hours']:.2f} GPU-hours. "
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
        print_replay_report(replay(submissions, policy, args.idle_minutes, args.seed))


if __name__ == "__main__":
    main()

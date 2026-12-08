# Northwind Labs GPU Job Broker

The broker assigns simulated GPU jobs to team-owned nodes and tracks their cost. It includes a Python HTTP API, a SQLite database, an Angular dashboard, and a deterministic replay of the supplied synthetic trace.

## Run locally

Use Python 3.10+ and Node.js 22.22.3+, 24.15.0+, or 26.x.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
npm --prefix web ci
npm --prefix web run build
python -m broker.api --demo --db demo.sqlite3
```

Open [the dashboard](http://127.0.0.1:8000). **Advance 5 min** moves the simulated clock, and **New job** submits a job for any team. The demo seeds a new database with the first 14 valid trace submissions. Omit `--demo` and use a different database to start with an empty cluster. Use the same database when restarting. `--idle-minutes` configures the idle threshold (10 by default) when creating a database.

```sh
python -m pip install -r requirements-dev.txt
python -m unittest discover -v
python -m broker.replay
```

For Angular development, run `npm --prefix web start` alongside the API and open [the development dashboard](http://localhost:4200).

## HTTP API

FastAPI routes are defined in `broker/api.py` and are rooted at `/api`. Try them in the [interactive API docs](http://127.0.0.1:8000/docs). Send request bodies as UTF-8 JSON with `Content-Type: application/json`. Response timestamps are Unix seconds in UTC.

| Method | Route | Behavior |
| --- | --- | --- |
| POST | `/jobs` | Submit `team`, `gpus`, `estimated_minutes`, and optional `priority` (default `normal`). Send an `Idempotency-Key` header. Returns the job with its ID and HTTP 201. Repeating the same normalized payload and key returns the existing job and HTTP 200. Reusing the key for different inputs returns HTTP 409. |
| GET | `/jobs/{id}` | Fetch a job in any lifecycle state. |
| POST | `/jobs/{id}/cancel` | Cancel a queued or running job. Repeating a cancellation returns the cancelled job. |
| POST | `/jobs/{id}/complete` | Set a running job's `outcome` to `succeeded` or `failed`. A repeated report of the same outcome is idempotent. |
| GET | `/queue` | List queued jobs in scheduling order. A job may be bypassed if no capacity fits it. |
| GET | `/nodes` | List live nodes, including booting nodes. Add `history=true` for failed and terminated nodes. |
| GET | `/cost` | Return team and overall GPU-hours and USD for a half-open time window. Optional `start` and `end` take ISO timestamps with explicit offsets. Defaults are the simulation start and current clock. `lookback` in seconds selects a rolling window when `start` is omitted. |
| GET | `/state` | Return a consistent dashboard snapshot with jobs, live nodes, clock, and cost. Accepts the same window parameters as `/cost`. |
| POST | `/clock/advance` | Move the clock by `seconds` (integer, 1 through 604800) and process all intervening events. |

Example against the local API

```sh
curl -sS http://127.0.0.1:8000/api/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: vision-example-1' \
  -d '{"team":"vision","gpus":2,"estimated_minutes":30,"priority":"high"}'

curl -sS http://127.0.0.1:8000/api/clock/advance \
  -H 'Content-Type: application/json' -d '{"seconds":600}'
```

## Code walkthrough

Suppose Vision submits a two-GPU job. The dashboard sends it through [`BrokerApi`](web/src/app/dashboard/broker-api.ts). FastAPI validates the request, and [`submit_job()`](broker/api.py) passes it to the broker. A retry with the same key and inputs gets the original job ID.

[`Broker.schedule()`](broker/simulation.py) looks for two free GPUs on one of Vision's ready nodes. It can also reserve space on a booting node. If neither has room and the cluster can launch another node, the broker requests a four-GPU node, the smallest size that fits.

`Broker.advance()` jumps to each event, applies changes such as a node becoming ready or a job finishing, then runs the scheduler. [`Store.broker()`](broker/store.py) saves the result of each write request in one transaction. The cost report uses job runtime for GPU-hours and node lifetime for dollars.

[`submit_trace_jobs()`](broker/replay.py) queues all CSV rows with the same timestamp before the scheduler decides which jobs to start. The trace's actual duration sets the completion time.

## Implementation decisions

- **Scheduling.** A job uses one node. Each node belongs to one team throughout its lifetime. Placement uses the smallest remaining capacity on a ready node that fits, then considers free capacity on booting nodes before launching the smallest fitting type. Booting capacity is reserved for the current scheduling pass. The 10-node cap includes booting nodes. High priority affects ordering and never preempts running jobs.
- **Fairness.** Each 30 minutes of waiting promotes a job one priority level, up to high. Within a priority level, the broker favors the team that received a start or new node least recently, then the oldest job. This gives competing teams opportunities while letting jobs use available, team-owned space. It cannot eliminate waits when the cluster is full or a large job needs a node of its own.
- **Provider and clock.** The seeded provider rejects all attempts during selected five-minute capacity windows. The broker retries every simulated minute and can still place jobs on ready nodes. Other launches boot in 4–8 minutes, with a 3% chance of reporting failure after 15 minutes. Idle nodes terminate once they exceed the configured threshold. Live submissions auto-succeed after their estimate unless completed or cancelled earlier. Trace completions use actual durations and outcomes.
- **Cost.** Each team pays for the entire lifetime of its nodes, including boot failures, startup, and idle capacity. Live costs accrue per second. At termination the broker applies any remaining part of the 10-minute minimum in the accounting window containing the final live second. This keeps adjacent windows additive. GPU-hours count only time when a job was running, multiplied by its requested GPUs.
- **Persistence.** SQLite stores the clock and scheduler state alongside separate job and node records. A write transaction saves changes together and serializes concurrent submissions with the same key. On startup, earlier databases migrate automatically with jobs, nodes, and cost history intact. The broker still reads the full job and node history for each request. A larger deployment would query active work and reporting windows through indexes.

## Trace replay

The CSV contains 494 rows. The loader normalizes timezone offsets to UTC, preserves file order for equal timestamps, and drops 14 duplicates after normalization. With no source job IDs, identical normalized rows are treated as retries. Two rows request unsupported GPU counts (3 and 16) and are excluded. The remaining 478 jobs include 30 failures and 16 cancellations. Both count toward wait time, consumption, and cost. Replay drains all jobs and reaps all nodes after the last submission.

Seed 42, 10-minute idle timeout. Percentiles use nearest rank over time from submission to start, in minutes. FIFO uses submission order with the same placement rules, provider model, and ability to bypass a job that cannot fit.

| Team | Jobs | Fair p50 | Fair p95 | Fair p99 | FIFO p50 | FIFO p95 | FIFO p99 | Fair cost | FIFO cost |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Forecast | 63 | 5.37 | 31.97 | 39.97 | 4.55 | 32.35 | 50.20 | $260.64 | $259.54 |
| NLP | 80 | 5.47 | 18.55 | 25.55 | 5.70 | 18.37 | 47.78 | $611.24 | $565.98 |
| Platform | 24 | 4.18 | 219.02 | 220.02 | 0.00 | 253.73 | 254.73 | $414.27 | $380.35 |
| Speech | 56 | 5.60 | 14.20 | 197.52 | 5.67 | 23.82 | 234.38 | $1,162.44 | $1,173.76 |
| Vision | 255 | 88.27 | 223.65 | 234.35 | 105.35 | 253.23 | 268.05 | $628.06 | $621.26 |
| **Total cost** | **478** | | | | | | | **$3,076.65** | **$3,000.91** |

Both policies consumed 2,092.37 GPU-hours. Fair scheduling lowered every team's p99 at this seed and started 267 jobs within 10 minutes, versus 262 with FIFO. It cost $75.74 more, about 2.5%. Vision submitted over half the work, and the p95 waits for Vision and Platform both exceeded three hours even under fair scheduling. Across seeds 40–44, fair scheduling started more jobs within 10 minutes in four runs and cost more in three. I kept it as the default for the lower tail waits in the baseline run. The next experiment would vary idle thresholds and reserve capacity for large jobs during bursts to measure their effect on tails and spend.

## Scope and AI use

This implementation uses on-demand nodes. Interruptible nodes, production authentication, and real cloud integrations are outside the simulator's scope. ChatGPT Codex generated the application, analyzed the trace, and verified the build and behavior. The initial AI-assisted build took about 10 minutes on 7 December 2026, from around 20:45 to 20:55 IST.

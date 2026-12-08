# GPU Job Broker

- `broker/simulation.py` contains the event-driven scheduler and fake provider. Time advances through explicit events. Nodes are team-exclusive for life and booting nodes count toward the ten-node limit.
- `broker/api.py` declares FastAPI routes and serves the built Angular dashboard. Interactive API docs are at `/docs`. `broker/store.py` commits scheduler metadata and changed job/node records in one SQLite transaction. Initial single-row snapshots migrate automatically at startup.
- Angular bootstraps from `web/src/main.ts`. In `web/src/app/dashboard/`, the dashboard owns API calls and passes broker state to the Job Queue, Node Pool, and Team Costs components.
- Node costs go to the owning team. GPU-hours are requested GPUs multiplied by actual running time. Minimum billing is settled at node termination.
- `python3 -m broker.replay` normalizes timestamps to UTC before deduplication and excludes unsupported GPU requests. Submissions at the same timestamp enter the queue together before the scheduler runs.

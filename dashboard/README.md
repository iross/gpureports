# GPU State Dashboard

**Status: image builds and pushes on every merge to main
(`hub.opensciencegrid.org/xdd/gpu_dashboard`, via `Dockerfile.dashboard`), but the
actual Kubernetes Deployment/Service rollout is still open (TASK-48) — not yet
publicly accessible.**

A FastAPI web dashboard for real-time GPU state monitoring. Reads gpu_state Parquet
files (or, for months predating the Parquet migration, SQLite) through the same
canonical pipeline as the email reports (`classify_slots.prepare_frames()`).

## What it does

- Heatmap of GPU utilization across the cluster over a selectable time window,
  auto-refreshing on an interval
- GPU counts by category over time
- Anonymized per-user open-capacity usage chart
- All times, including the custom range inputs, are in the viewer's local timezone
  (named in the status bar). The API's times are naive UTC; `static/time.js` converts.

## How to run locally

From the repo root:

```bash
just dashboard   # uv run uvicorn dashboard.server:app --reload --port 8051
```

Then open `http://localhost:8051`.

The app reads `gpu_state_*.parquet` (or `.db`) files from the directory in
`GPU_DATA_DIR`, or from the repo root when it is unset. To use the published data,
copy the bucket into a folder first (see OPERATIONS.md for the `gpu-reader` profile):

```bash
AWS_PROFILE=gpu-reader uv run bucket.py pull gpu-health-data data/
GPU_DATA_DIR=data just dashboard
```

The host lists `chtc_owned` and `masked_hosts.yaml` are read from the repo root (the
app directory in the image), not from `GPU_DATA_DIR`. The server refuses to start if
either is missing or if `GPU_DATA_DIR` is not a directory. Data files are read on each
request that misses the 5-minute response cache, so files replaced in `GPU_DATA_DIR`
while it runs show up without a restart.

## What still needs work before deployment

- Access control (currently open, no auth)
- The Kubernetes Deployment + Service rollout itself (TASK-48 AC #3-5): the pod
  reads from the `gpu-health-data` bucket, not the collectors' PVC. A second container
  runs `bucket.py pull` into a shared volume every 5 minutes and the dashboard reads
  it through `GPU_DATA_DIR` (decisions recorded in TASK-48)
- CI should build/push the dashboard image only when dashboard source changes, not on
  every push to main (TASK-48 AC #4)
- Mobile/narrow viewport layout

## Structure

```
dashboard/
├── server.py       # FastAPI app, API routes, response caching
├── data.py         # Parquet/SQLite loading, dedup/classify via classify_slots.prepare_frames()
├── templates/      # Jinja2 HTML templates
└── static/         # CSS, JS
```

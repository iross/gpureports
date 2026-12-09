---
id: TASK-56
title: Publish collector Parquet output to S3 object storage
status: In Progress
assignee:
  - '@claude'
created_date: '2026-12-01 19:30'
updated_date: '2026-12-03 01:29'
labels:
  - infra
  - data
dependencies:
  - TASK-48
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Every consumer of the collected data (local analysis, the planned dashboard deployment) currently has to reach into gpu-stats-data-pvc, a Ceph RBD ReadWriteOnce volume that can only be attached to one node at a time. Local analysis needs a temporary pod pinned to the volume's node (scripts/pull_data.sh), and TASK-48 had to settle for pinning the dashboard to the same node as the collectors. Having collector.py and get_job_pressure.py also publish their monthly Parquet files to an S3-compatible bucket would let analysis code and the dashboard read the data directly (e.g. polars scan_parquet over s3://) with no kubectl access or node co-location, while the PVC stays the collectors' working store.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 After each successful run, collector.py and get_job_pressure.py (both CHTC and OSPool streams) upload the monthly Parquet file they just wrote to the configured bucket under the same file name
- [x] #2 Readers never see a partially written object: a GET during an upload returns either the previous complete file or the new complete file
- [x] #3 A failed upload is logged with the bucket, key, and error, and does not fail the collection run or lose the PVC copy
- [ ] #4 Bucket endpoint, name, and credentials come from a Kubernetes Secret referenced by the CronJob manifests; no credentials are committed to either repo
- [x] #5 read_data.py can load gpu_state and job_pressure data from the bucket as well as from a local directory, and an existing report (e.g. the FY report) produces the same output from either source
- [ ] #6 A one-time backfill uploads all existing Parquet files from the PVC to the bucket
- [x] #7 OPERATIONS.md documents the bucket layout, required credentials, and how to read the data locally
<!-- AC:END -->

## Implementation Plan

<!-- SECTION:PLAN:BEGIN -->
1. Add bucket.py: S3 config from env (AWS_* + GPU_DATA_BUCKET), publish() that uploads a file and logs (never raises) on failure, sync() that mirrors bucket Parquet objects into a local dir via atomic temp+rename, and a CLI (upload for the backfill, pull for local copies)
2. Call publish() from collector.py and get_job_pressure.py (inside the per-file lock) after each write
3. read_data.resolve_data_dir(): s3://bucket -> synced local cache; wire into usage_stats.py, report.py and the dashboard
4. Tests with moto: upload, failure logging, sync, collector/job pressure publish, FY-style report parity local vs bucket
5. Backfill script (one-off pod on the PVC node with the Secret) and OPERATIONS.md docs; decision record for the read approach
<!-- SECTION:PLAN:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
Approach: one shared module, bucket.py (boto3, path-style addressing for Ceph RGW). publish() uploads a file under its own name at the bucket root and never raises: failures go to stderr with bucket, key and error. collector.py calls it after each write; get_job_pressure.py calls it inside the per-month flock so overlapping runs can't publish out of order. S3 PUT/multipart semantics make objects visible only when complete (AC #2).

Read path (decision: backlog/decisions/task-56-bucket-read-path.md): read_data.resolve_data_dir('s3://<bucket>') mirrors changed objects (size/LastModified) into ~/.cache/gpu_health_monitoring/<bucket> via temp+rename and returns that dir, so loaders don't change. usage_stats.py --data-dir accepts s3://. bucket.py CLI: 'upload' (backfill) and 'pull'.

Verification: tests/test_bucket.py (moto) covers upload, failure logging (missing bucket, refused endpoint), both collectors and both job-pressure pools, sync, and identical usage_stats/load_job_pressure output from local vs bucket. Mutation-checked. Real data: a 720h Nov-2026 report from local files vs mocked bucket produced the same lines; line order differs only among tied users in per-user lists, which also happens between two local runs (existing nondeterminism).

Still open: AC #4 needs the gpu-data-bucket Secret created in the chtc namespace and env/envFrom added to the gpu-stat-gathering, gpu-job-pressure and ospool-job-pressure CronJobs in tiger-chtc-config (manifests/production/chtc-reports/gpu-reports/). AC #6 needs scripts/backfill_bucket.sh run once per PVC (gpu-stats-data-pvc, ospool-job-pressure-data-pvc) once the Secret exists and the image includes bucket.py.

2026-12-09: the GPU reports moved from xdddev (tiger-xdd-config) to the chtc namespace (tiger-chtc-config). pull_data.sh, backfill_bucket.sh and OPERATIONS.md now target chtc and take the PVC as an argument, since the OSPool stream writes to its own PVC. scripts/allocation_table.py now accepts s3://<bucket> too.

Files: bucket.py (new), scripts/backfill_bucket.sh (new), tests/test_bucket.py (new), backlog/decisions/task-56-bucket-read-path.md (new), collector.py, get_job_pressure.py, read_data.py, usage_stats.py, Dockerfile (bucket.py, uv sync --no-dev), Dockerfile.dashboard (--no-dev), pyproject.toml/uv.lock (boto3; moto dev group), OPERATIONS.md.

Target store decided: CHTC's Ceph S3 at https://s3.chtc.chtc.io (it's CHTC data). Following swamp's manifests in tiger-chtc-config: endpoint and bucket are plain env values in the CronJob manifests, only the keys are in the gpu-data-bucket SealedSecret. Bucket name to request from the Tiger admins: gpu-health-data. scripts/backfill_bucket.sh now takes the bucket (and optional endpoint) as arguments.
<!-- SECTION:NOTES:END -->

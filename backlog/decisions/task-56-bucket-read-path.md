# Decision: Read bucket data through a local mirror

**Date:** 2026-12-02
**Status:** Accepted
**Task:** TASK-56

## Context

The collectors now publish their monthly Parquet files to an S3-compatible bucket. Readers
(`read_data.py` and everything built on it, including the FY report) need to load that data
as well as local directories, and give the same results either way.

`read_data.py` assumes a local directory throughout: `glob` for file discovery, `Path.exists()`
in the per-month lookups, and DuckDB `read_parquet()` over local globs in `get_time_filtered_data`,
`load_job_pressure` and `attribute_claimed_jobs`.

## Options

1. **Native S3 reads.** Teach every loader to take `s3://` URLs: polars `scan_parquet` with
   `storage_options`, DuckDB's `httpfs` extension with an S3 secret, and S3 listing in place of
   `glob`. Every loader changes, DuckDB downloads its extension at runtime, and each run
   re-reads the whole window over the network (about 400 MB for a fiscal year).
2. **Mirror into a local cache.** `read_data.resolve_data_dir("s3://<bucket>")` downloads only
   the objects whose size or LastModified differ from the cached copy, then returns the cache
   directory. The loaders don't change.

## Decision

Option 2. Results match by construction because the loaders read the same bytes. After the
first sync, a run usually only fetches the current month. One new dependency (`boto3`) covers
both publishing and syncing.

## Consequences

- The first `s3://` run downloads every file. The cache (`~/.cache/gpu_health_monitoring/<bucket>/`)
  grows with the bucket and is never pruned.
- A long-running reader (e.g. a future dashboard deployment) must call `resolve_data_dir` again
  to pick up new data. This change doesn't wire in the dashboard.

# Operations Guide

This system collects GPU state data from HTCondor and sends allocation reports via
email on a daily/weekly/monthly schedule. It runs as containers on Kubernetes:
collector.py, get_job_pressure.py, and the emailer all ship in one image
(`hub.opensciencegrid.org/xdd/gpu_reporting`, built from `Dockerfile`); the dashboard
ships separately (`hub.opensciencegrid.org/xdd/gpu_dashboard`, `Dockerfile.dashboard`).
Both are built and pushed by `.github/workflows/build-stat-collector.yml` on every push
to `main`. The k8s manifests (CronJob schedules, volumes, etc.) are not in this repo: they
live in tiger-chtc-config under `manifests/production/chtc-reports/gpu-reports/` and run in
the `chtc` namespace.

## Data flow

```
HTCondor collector
    → collector.py (intended: every 5 min)
    → gpu_state_YYYY-MM.parquet (one file per calendar month)
    → usage_stats.py (via emailer.sh)
    → email report

CHTC schedds (ap2001, ap2002)
    → get_job_pressure.py (every 30 min, CronJob gpu-job-pressure)
    → job_pressure_YYYY-MM.parquet (one file per calendar month)

OSPool schedds (ap23.uc, ap40-ap43.uw .osg-htc.org)
    → get_job_pressure.py --pool ospool (every 30 min, CronJob ospool-job-pressure)
    → ospool_job_pressure_YYYY-MM.parquet (one file per calendar month)
```

Every file above is also copied to an S3 bucket after each write -- see
[Object storage copy](#object-storage-copy).

The two job pressure streams are two CronJobs running the same image:

```bash
python get_job_pressure.py /data --poll-interval 1800                 # CHTC (default --pool chtc)
python get_job_pressure.py /data --pool ospool --poll-interval 1800   # OSPool
```

The OSPool schedds answer anonymous queries. The CHTC schedds (ap2001, ap2002) stopped allowing
anonymous queries on 2026-12-03, so the CHTC stream needs credentials it does not have yet; until
then every run logs an authentication failure per schedd and records no jobs.

collector.py, the CHTC job pressure stream, and emailer.sh all read/write through a shared PVC
(`gpu-stats-data-pvc`) mounted at `/data` in these containers; the OSPool stream writes to its own
PVC, `ospool-job-pressure-data-pvc`. See
[backlog/decisions/task-48-dashboard-pvc-concurrency.md](backlog/decisions/task-48-dashboard-pvc-concurrency.md)
for the storage class and concurrency details (it's ReadWriteOnce, so anything else
mounting the same volume needs same-node affinity).

To get local copies, run `just pull-data [pattern] [dest] [pvc]`. `pattern` is a shell glob
matched on the PVC (default `*.parquet`, e.g. `'gpu_state_2026-1*'` or `'job_pressure_*'`);
`dest` defaults to the current directory; `pvc` defaults to `gpu-stats-data-pvc` (pass
`ospool-job-pressure-data-pvc` for the OSPool files). It starts a short-lived, read-only pod pinned to the node the volume
is attached to, copies only the matching files whose size differs from the local copy, and
deletes the pod. The pod also
removes itself after 15 minutes if the script is interrupted. Needs `kubectl` access to the
`chtc` namespace.

## Object storage copy

The PVC is the collectors' working store; after each successful write, collector.py and both
get_job_pressure.py streams also upload the month's file to an S3-compatible bucket
(`bucket.py`), so readers need neither `kubectl` nor co-location with the volume.

**Layout.** Flat: every file sits at the bucket root under the same name it has on the PVC
(`gpu_state_YYYY-MM.parquet`, `job_pressure_YYYY-MM.parquet`, `ospool_job_pressure_YYYY-MM.parquet`).
Each run replaces the current month's object. S3 only makes an object visible once its upload
completes, so a reader gets either the previous or the new complete file, never a partial one.
get_job_pressure.py uploads while it still holds the month's lock, so overlapping runs cannot
publish out of order.

**Where.** Bucket `gpu-health-data` on CHTC's Ceph S3 service at `https://s3.chtc.chtc.io`
(the same one swamp uses for `swamp-artifacts`). That endpoint is the Rook `chtc` object store
in the `rook-ceph-raddus` namespace, whose realm, zone group, and zone are all named `chtc`.

**Users.** Two RGW users:

- `gpu-health-data` owns the bucket and has read/write access. Only the collectors use its keys
  (the `gpu-data-bucket` Secret below).
- `gpu-health-reader` can list and download, through a bucket policy, and cannot create buckets.
  Use its keys for reading: local analysis and the dashboard.

Both were created from the Rook toolbox (needs cluster-admin access to `rook-ceph-raddus`). The
realm flags matter: the cluster has several realms, and the default one is not `chtc`.

```bash
sudo kubectl -n rook-ceph-raddus exec deploy/rook-ceph-tools -- \
  radosgw-admin user create --uid=gpu-health-reader --display-name="CHTC GPU health read-only" \
    --max-buckets=-1 --rgw-realm=chtc --rgw-zonegroup=chtc --rgw-zone=chtc
```

The owner created the bucket (`aws --endpoint-url https://s3.chtc.chtc.io s3 mb
s3://gpu-health-data`) and, with the owner's keys, granted the reader access with
`scripts/set_bucket_read_policy.sh gpu-health-data gpu-health-reader`.

**Configuration.** Following swamp's manifests in tiger-chtc-config, the endpoint and bucket are
plain env values on each collector CronJob's container, and only the keys come from a
SealedSecret, `gpu-data-bucket` in `chtc`:

| variable | source |
|----------|--------|
| `AWS_ENDPOINT_URL` | `https://s3.chtc.chtc.io`, in the manifest |
| `GPU_DATA_BUCKET` | `gpu-health-data`, in the manifest; publishing is skipped (one stderr line per run) when unset |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | keys of the `gpu-data-bucket` SealedSecret |

Seal the keys the same way as the repo's other SealedSecrets, e.g.:

```bash
kubectl -n chtc create secret generic gpu-data-bucket --dry-run=client -o yaml \
  --from-literal=AWS_ACCESS_KEY_ID=<key> --from-literal=AWS_SECRET_ACCESS_KEY=<secret> \
  | kubeseal -o yaml > gpu-data-bucket-sealed.yaml
```

and add to the container spec of `gpu-stat-gathering`, `gpu-job-pressure`, and
`ospool-job-pressure` in tiger-chtc-config's `manifests/production/chtc-reports/gpu-reports/`:

```yaml
env:
  - name: AWS_ENDPOINT_URL
    value: "https://s3.chtc.chtc.io"
  - name: GPU_DATA_BUCKET
    value: "gpu-health-data"
envFrom:
  - secretRef:
      name: gpu-data-bucket
```

The pods' existing egress NetworkPolicies already allow all outbound traffic.

Only the sealed (encrypted) form of the keys belongs in a repo. A failed upload logs
`Warning: upload of <file> to s3://<bucket>/<key> failed: <error>` and the run still succeeds;
the next run uploads the month's file again, so a transient failure only delays the bucket copy.
A past month written before an outage stays stale until it is re-uploaded (e.g. by the backfill
below).

**Backfill.** Once the Secret exists and the image includes `bucket.py`, run
`scripts/backfill_bucket.sh gpu-health-data` and then
`scripts/backfill_bucket.sh gpu-health-data ospool-job-pressure-data-pvc`. Each uploads every
`*.parquet` on that PVC from a short-lived pod on the volume's node (like `just pull-data`) and
prints its log. It is safe to re-run.

**Reading the data locally.** Export `AWS_ENDPOINT_URL=https://s3.chtc.chtc.io` and the
`gpu-health-reader` access keys (or put them in an AWS profile and set `AWS_PROFILE`). The RGW
rejects the chunked, checksummed uploads that AWS CLI >= 2.23 and boto3 >= 1.36 send by default
(`MissingContentLength`). bucket.py turns that off itself; to use the `aws` CLI against the
bucket, set it in the profile:

```bash
aws configure set request_checksum_calculation when_required --profile gpu-reader
aws configure set response_checksum_validation when_required --profile gpu-reader
```

Then either pass the bucket as the data directory:

```bash
uv run usage_stats.py --data-dir s3://gpu-health-data --hours-back 8760 --end-time "2026-07-01 00:00:00" \
  --exclude-hosts-yaml masked_hosts.yaml --group-by-device
```

or copy the files into a directory and point any script at that:

```bash
uv run bucket.py pull gpu-health-data .
```

In Python, `read_data.resolve_data_dir("s3://<bucket>")` returns a local directory that every
`read_data` loader (`scan_time_filtered`, `load_job_pressure`, `attribute_claimed_jobs`, ...)
accepts. Both paths mirror the bucket into a local directory (for `s3://`, under
`~/.cache/gpu_health_monitoring/<bucket>/`) and download only files whose size or modification
time differ, so after the first run, usually only the current month is fetched. Results are the
same as reading the PVC files because the bytes are the same.

**Querying with DuckDB.** DuckDB reads the bucket's Parquet files directly, fetching only the
columns and row groups a query needs. With the `gpu-reader` profile above:

```sql
INSTALL httpfs; LOAD httpfs; INSTALL aws; LOAD aws;
CREATE SECRET gpu (
    TYPE s3, PROVIDER credential_chain, CHAIN 'config', PROFILE 'gpu-reader',
    ENDPOINT 's3.chtc.chtc.io', URL_STYLE 'path', REGION 'us-east-1'
);
SELECT strftime(timestamp, '%Y-%m') AS month, count(DISTINCT timestamp) AS snapshots
FROM read_parquet('s3://gpu-health-data/gpu_state_*.parquet', union_by_name = true)
GROUP BY 1 ORDER BY 1;
```

`URL_STYLE 'path'` is required (the RGW serves `s3.chtc.chtc.io/<bucket>/<key>`), `ENDPOINT`
takes a host name without `https://`, and RGW ignores `REGION`. `union_by_name` lines up the
columns of older months, whose schemas differ slightly. Without a profile, replace the
`PROVIDER`/`CHAIN`/`PROFILE` lines with `KEY_ID '<access key>', SECRET '<secret key>'`.

## Report schedule

`emailer.sh`/`_emailer.sh` support four modes, each intended to run on its own
schedule as a separate k8s CronJob:

```
daily    → full recipient list, 24h report   (intended: 06:00 daily)
weekly   → full recipient list, 168h report   (intended: 06:00 Mondays)
monthly  → full recipient list, monthly summary (intended: 06:00 on the 1st)
test     → iaross only, 24h report            (safe to run anytime)
```

`_emailer.sh` is a dev/test variant: recipients restricted to `iaross@wisc.edu` and
subjects prefixed `[DEV]`.

## Database files

```
gpu_state_YYYY-MM.parquet     ← GPU slot state (collector.py), one per calendar month
job_pressure_YYYY-MM.parquet         ← CHTC idle + running GPU job intervals (get_job_pressure.py), one per calendar month
ospool_job_pressure_YYYY-MM.parquet  ← OSPool idle + running GPU job intervals (get_job_pressure.py --pool ospool), same schema
```

Each script (and each job pressure pool) creates a new file on the first run of each month (UTC).

Both job pressure streams share one schema (`read_data.JOB_PRESSURE_SCHEMA`) with `ChtcProjects` and
`ProjectName` per job; OSPool jobs have an empty `ChtcProjects`. Files written before `ProjectName` was
collected read back with it null, and the next poll adds the column to the current month's file.
Rows for jobs first seen before then also keep a null `ProjectName`.

GPU memory requirements are recorded as `GPUsMinMemory` (MB, set by the `gpus_minimum_memory` submit
command) and `RequireGPUs` (the job's GPU constraint expression as text, which also carries
requirements written directly, e.g. `require_gpus = GlobalMemoryMB >= 40000`). Both are null when
the job sets neither. Files written before 2026-11-11 have neither column (read back as null) and
instead carry an always-null `RequestGPUMemory` column, which named a nonexistent job attribute;
readers drop it and the next poll rewrites the current month's file without it. As with
`ProjectName`, an interval already open at that point keeps null values until the job opens a new one.

Each `job_pressure` file has one row per contiguous interval a job spent in one `JobState` (`idle` or `running`),
with `first_seen`/`last_seen` in Unix seconds. Each run reads the month's file, extends or opens
intervals, and atomically replaces it (dot-prefixed `.tmp` file + `os.replace`); an flock on
`.<file>.lock` serializes overlapping runs of the same pool. Run it with `--poll-interval <seconds>`
equal to the CronJob period (default 1800): a job unseen for 3 polls is treated as gone. Readers use
`read_data.load_job_pressure()` (time-window intervals; CHTC by default, the OSPool with
`prefix=read_data.OSPOOL_JOB_PRESSURE_PREFIX`) and `read_data.attribute_claimed_jobs()` (joins claimed
`gpu_state` jobs to their `ChtcProjects` on `GlobalJobId`; CHTC stream only). The `ospool_` prefix keeps
OSPool files out of the CHTC glob `job_pressure_*.parquet`.

### Converting old SQLite job_pressure files

Historical `job_pressure_YYYY-MM.db` files (from the baremetal cron) are converted, read-only, with:

```bash
uv run migrate_job_pressure.py --output-dir /data job_pressure_2026-05.db job_pressure_2026-06.db ...
```

Interval-schema files are copied as recorded; the old per-snapshot schema (e.g. 2026-05) is merged
into intervals. All migrated rows are `idle`. Do this before retiring the baremetal cron, and copy
any months written after the last sync.

## Changing email recipients

Edit the `RECIPIENTS` variable near the top of `emailer.sh`. The `TEST_RECIPIENT` line
controls where `emailer.sh test` sends.

## Re-running a report manually

```bash
uv run report.py --exclude-hosts-yaml masked_hosts.yaml --hours-back 24   # ad-hoc, see `just last-day`
bash emailer.sh test                                                      # exact production path, sends to iaross only
```

`emailer.sh test` sends only to `iaross@wisc.edu` — safe to run anytime without
spamming others. `report.py` (via `just last-day`/`last-hour`) has no automated
caller; it's for manual spot-checks.

## Testing the collectors locally

```bash
just smolvm-collectors            # scratch temp dir
just smolvm-collectors /tmp/gpu   # or a directory of your choice
```

Runs `collector.py` once and `get_job_pressure.py` twice per pool (CHTC and OSPool) against the live pools inside a
[smolvm](https://github.com/smol-machines/smolvm) microVM (repo mounted read-only at `/app`, output dir at
`/data`, `htcondor` pip-installed in the guest), then checks the resulting Parquet files from the host: all
non-empty, and the second poll of each job pressure stream extended existing intervals. Takes about 45 s.

## Common failure modes

**No email sent**
- Check the collector/emailer container's logs for a Python traceback
- Confirm SMTP is reachable: `nc -z smtp.wiscmail.wisc.edu 25`

**Empty report or wrong data**
- Confirm collector.py's CronJob is running and the latest gpu_state_YYYY-MM.parquet
  on the PVC is being updated
- Confirm the HTCondor collector is reachable from the cluster:
  `python -c "import htcondor; print(htcondor.Collector().query()[:1])"`

**Missing data file / no data for time range**
- Confirm collector.py's CronJob is running (check the cluster's CronJob/Job status)
- Check PVC free space

**`get_job_pressure.py` exits silently**
- The script uses HTCondor Python bindings (`htcondor2`, from the `htcondor` package), installed via
  `uv pip install htcondor` in `Dockerfile` -- not in `pyproject.toml` because it's
  not installable via plain `pip` outside that build step.

**`get_job_pressure.py` reports 0 jobs unexpectedly**
- Confirm schedd discovery works against the pool's collector (`cm.chtc.wisc.edu` for CHTC,
  `cm-1.ospool.osg-htc.org` for the OSPool): `python -c "import htcondor2 as h; c=h.Collector('cm.chtc.wisc.edu'); print(len(c.locateAll(h.DaemonTypes.Schedd)), 'schedds found')"`
- Only each pool's whitelisted schedds are queried (`POOLS` in the script; override with
  `--schedd <name>`, repeatable). A schedd that cannot be read is logged as
  `Warning: query failed for schedd ...` and skipped. A whitelisted schedd that is no longer
  advertised (e.g. a retired OSPool AP) is silently absent, so check the collector's schedd list
  when an AP's rows stop appearing.
- CHTC: other schedds were not included because the HEP/physics ones deny anonymous queries
  (`SECMAN:2010 ... DENIED`) and several submit hosts are unreachable, so polling them would only add
  timeouts. OSPool: only the OSPool-operated APs are whitelisted; ap2001/ap2002 also advertise to the
  OSPool collector but belong to the CHTC stream.

## Dependencies

- HTCondor Python bindings — installed via `uv pip install htcondor` in `Dockerfile`
  (not pinned in `pyproject.toml`; see above)
- SMTP access to `smtp.wiscmail.wisc.edu:25`
- A bucket on `s3.chtc.chtc.io` and the `gpu-data-bucket` SealedSecret, for the bucket copy (`boto3`)

To build and test the collector image locally:
```bash
docker build -f Dockerfile -t gpu-reporting .
```

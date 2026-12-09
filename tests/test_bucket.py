"""Tests for publishing collector Parquet files to S3 and reading them back (bucket.py, TASK-56).

S3 is an in-process moto mock, so nothing leaves the machine.
"""

import datetime
import os
import sys

import boto3
import polars as pl
import pytest
import typer
from moto import mock_aws
from typer.testing import CliRunner

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import collector  # noqa: E402
import usage_stats  # noqa: E402
from bucket import cache_dir, publish, sync  # noqa: E402
from get_job_pressure import POOLS, PoolName, month_path, record_jobs  # noqa: E402
from read_data import JOB_PRESSURE_SCHEMA, load_job_pressure, resolve_data_dir  # noqa: E402

BUCKET = "gpu-data"
T0 = 1_793_000_000  # 2026-10-26 UTC


@pytest.fixture
def s3(monkeypatch, tmp_path):
    """A mocked S3 with an empty BUCKET, publishing to it via $GPU_DATA_BUCKET."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("GPU_DATA_BUCKET", BUCKET)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    with mock_aws():
        client = boto3.client("s3")
        client.create_bucket(Bucket=BUCKET)
        yield client


def _object_bytes(client, key: str) -> bytes:
    return client.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def _keys(client) -> set[str]:
    return {o["Key"] for o in client.list_objects_v2(Bucket=BUCKET).get("Contents", [])}


def _gpu_state(timestamps: list[datetime.datetime]) -> pl.DataFrame:
    """Rows for two hosts per timestamp: one claimed priority GPU and one idle backfill GPU."""
    rows = []
    for i, ts in enumerate(timestamps):
        rows += [
            {
                "Name": "slot1@gpu1.chtc.wisc.edu",
                "AssignedGPUs": "GPU-aaaa",
                "AvailableGPUs": "",
                "State": "Claimed",
                "GPUs_DeviceName": "NVIDIA A100-SXM4-80GB",
                "GPUs_GlobalMemoryMb": 81920,
                "PrioritizedProjects": "ProjA",
                "GPUsAverageUsage": 0.5,
                "Machine": "gpu1.chtc.wisc.edu",
                "RemoteOwner": "alice@chtc.wisc.edu",
                "GlobalJobId": f"ap2001#{i}.0#1",
                "PreventJobsReason": None,
                "Disk": 1000,
                "timestamp": ts,
            },
            {
                "Name": "backfill1@gpu2.chtc.wisc.edu",
                "AssignedGPUs": "GPU-bbbb",
                "AvailableGPUs": "GPU-bbbb",
                "State": "Unclaimed",
                "GPUs_DeviceName": "NVIDIA L40S",
                "GPUs_GlobalMemoryMb": 46068,
                "PrioritizedProjects": "",
                "GPUsAverageUsage": 0.0,
                "Machine": "gpu2.chtc.wisc.edu",
                "RemoteOwner": None,
                "GlobalJobId": None,
                "PreventJobsReason": None,
                "Disk": 1000,
                "timestamp": ts,
            },
        ]
    return pl.DataFrame(rows)


def _job(gid: str, state: str = "idle") -> dict:
    return {
        "GlobalJobId": gid,
        "ScheddName": "ap2001.chtc.wisc.edu",
        "Owner": "alice",
        "RequestGPUs": 1.0,
        "RequestCPUs": 4.0,
        "RequestMemory": 8000.0,
        "GPUsMinMemory": None,
        "RequireGPUs": None,
        "QDate": T0 - 100,
        "ChtcProjects": "ProjA",
        "ProjectName": "ProjA",
        "JobState": state,
    }


class TestPublish:
    def test_uploads_under_file_name(self, s3, tmp_path):
        path = tmp_path / "gpu_state_2026-11.parquet"
        path.write_bytes(b"parquet bytes")

        assert publish(path)
        assert _object_bytes(s3, "gpu_state_2026-11.parquet") == b"parquet bytes"

    def test_replaces_previous_object(self, s3, tmp_path):
        path = tmp_path / "gpu_state_2026-11.parquet"
        path.write_bytes(b"first")
        publish(path)
        path.write_bytes(b"second, longer")

        assert publish(path)
        assert _object_bytes(s3, path.name) == b"second, longer"

    def test_skipped_without_bucket(self, s3, tmp_path, monkeypatch, capsys):
        monkeypatch.delenv("GPU_DATA_BUCKET")
        path = tmp_path / "gpu_state_2026-11.parquet"
        path.write_bytes(b"x")

        assert not publish(path)
        assert "GPU_DATA_BUCKET is not set" in capsys.readouterr().err
        assert _keys(s3) == set()

    def test_failure_is_logged_with_bucket_key_and_error(self, s3, tmp_path, capsys):
        path = tmp_path / "gpu_state_2026-11.parquet"
        path.write_bytes(b"x")

        assert not publish(path, bucket="no-such-bucket")
        err = capsys.readouterr().err
        assert "s3://no-such-bucket/gpu_state_2026-11.parquet" in err
        assert "NoSuchBucket" in err

    def test_unreachable_endpoint_is_logged_not_raised(self, tmp_path, monkeypatch, capsys):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
        monkeypatch.setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:9")  # discard port: refused
        monkeypatch.setenv("AWS_MAX_ATTEMPTS", "1")
        path = tmp_path / "gpu_state_2026-11.parquet"
        path.write_bytes(b"x")

        assert not publish(path, bucket=BUCKET)
        assert f"s3://{BUCKET}/gpu_state_2026-11.parquet failed" in capsys.readouterr().err
        assert path.read_bytes() == b"x"


class TestCollectorsPublish:
    def test_collector_publishes_month_file(self, s3, tmp_path, monkeypatch):
        monkeypatch.setattr(collector, "get_gpus", lambda: _gpu_state([datetime.datetime(2026, 11, 3, 12)]))
        monkeypatch.setattr(collector, "_current_month", lambda: "2026-11")

        collector.main(str(tmp_path))

        local = tmp_path / "gpu_state_2026-11.parquet"
        assert _object_bytes(s3, local.name) == local.read_bytes()

    def test_collector_upload_failure_keeps_run_and_pvc_copy(self, s3, tmp_path, monkeypatch, capsys):
        monkeypatch.setenv("GPU_DATA_BUCKET", "no-such-bucket")
        monkeypatch.setattr(collector, "get_gpus", lambda: _gpu_state([datetime.datetime(2026, 11, 3, 12)]))
        monkeypatch.setattr(collector, "_current_month", lambda: "2026-11")

        collector.main(str(tmp_path))

        assert pl.read_parquet(tmp_path / "gpu_state_2026-11.parquet").height == 2
        assert "s3://no-such-bucket/gpu_state_2026-11.parquet failed" in capsys.readouterr().err

    @pytest.mark.parametrize("pool", list(PoolName))
    def test_job_pressure_publishes_each_pool(self, s3, tmp_path, pool):
        path = month_path(str(tmp_path), POOLS[pool], T0)

        record_jobs([_job("ap2001#1.0#1")], path, T0, 5400)

        assert path.name.startswith(POOLS[pool].file_prefix + "_2026-10")
        assert _object_bytes(s3, path.name) == path.read_bytes()

    def test_job_pressure_upload_failure_keeps_pvc_copy(self, s3, tmp_path, monkeypatch):
        monkeypatch.setenv("GPU_DATA_BUCKET", "no-such-bucket")
        path = month_path(str(tmp_path), POOLS[PoolName.CHTC], T0)

        record_jobs([_job("ap2001#1.0#1")], path, T0, 5400)

        assert pl.read_parquet(path).height == 1


class TestSync:
    def test_downloads_only_missing_or_changed_files(self, s3, tmp_path):
        src, dest = tmp_path / "src", tmp_path / "dest"
        src.mkdir()
        dest.mkdir()
        (src / "gpu_state_2026-10.parquet").write_bytes(b"october")
        (src / "job_pressure_2026-10.parquet").write_bytes(b"jobs")
        for f in src.iterdir():
            publish(f)

        assert sorted(sync(BUCKET, dest)) == ["gpu_state_2026-10.parquet", "job_pressure_2026-10.parquet"]
        modified = s3.head_object(Bucket=BUCKET, Key="gpu_state_2026-10.parquet")["LastModified"]
        assert (dest / "gpu_state_2026-10.parquet").stat().st_mtime == modified.timestamp()
        assert sync(BUCKET, dest) == []

        (src / "job_pressure_2026-10.parquet").write_bytes(b"more jobs")
        publish(src / "job_pressure_2026-10.parquet")
        assert sync(BUCKET, dest) == ["job_pressure_2026-10.parquet"]
        assert (dest / "job_pressure_2026-10.parquet").read_bytes() == b"more jobs"
        assert sorted(p.name for p in dest.iterdir()) == ["gpu_state_2026-10.parquet", "job_pressure_2026-10.parquet"]

    def test_ignores_objects_publish_never_writes(self, s3, tmp_path):
        for key in ("notes.txt", "archive/gpu_state_2025-01.parquet", ".gpu_state_2026-10.parquet.tmp"):
            s3.put_object(Bucket=BUCKET, Key=key, Body=b"x")

        assert sync(BUCKET, tmp_path) == []
        assert list(tmp_path.iterdir()) == []

    def test_missing_bucket_raises(self, s3, tmp_path):
        with pytest.raises(Exception, match="NoSuchBucket"):
            sync("no-such-bucket", tmp_path)


class TestResolveDataDir:
    def test_local_path_unchanged(self, tmp_path):
        assert resolve_data_dir(str(tmp_path)) == str(tmp_path)

    @pytest.mark.parametrize("url", ["s3://", "s3://bucket/prefix"])
    def test_rejects_url_without_bare_bucket(self, url):
        with pytest.raises(ValueError, match="s3://<bucket>"):
            resolve_data_dir(url)

    def test_bucket_mirrored_into_cache(self, s3, tmp_path):
        path = tmp_path / "gpu_state_2026-10.parquet"
        path.write_bytes(b"october")
        publish(path)

        resolved = resolve_data_dir(f"s3://{BUCKET}/")

        assert resolved == str(cache_dir(BUCKET))
        assert (cache_dir(BUCKET) / path.name).read_bytes() == b"october"


@pytest.fixture
def published_data(s3, tmp_path):
    """Two months of gpu_state and CHTC job_pressure written locally and published."""
    data = tmp_path / "pvc"
    data.mkdir()
    for month, start in (("2026-10", datetime.datetime(2026, 10, 31, 20)), ("2026-11", datetime.datetime(2026, 11, 1))):
        stamps = [start + datetime.timedelta(minutes=5 * i) for i in range(24)]
        _gpu_state(stamps).write_parquet(data / f"gpu_state_{month}.parquet")
    for ts, gid in ((T0, "ap2001#1.0#1"), (T0 + 1800, "ap2001#2.0#1")):
        record_jobs([_job(gid)], month_path(str(data), POOLS[PoolName.CHTC], ts), ts, 5400)
    for f in data.glob("gpu_state_*.parquet"):
        publish(f)
    return data


class TestSameResultsFromBucket:
    def test_usage_stats_report_identical(self, published_data):
        app = typer.Typer()
        app.command()(usage_stats.main)
        args = ["--hours-back", "24", "--end-time", "2026-11-01 02:00:00", "--group-by-device"]
        args += ["--exclude-hosts-yaml", "masked_hosts.yaml"]
        runner = CliRunner()

        local = runner.invoke(app, [*args, "--data-dir", str(published_data)])
        remote = runner.invoke(app, [*args, "--data-dir", f"s3://{BUCKET}"])

        assert local.exit_code == 0, local.output
        assert remote.exit_code == 0, remote.output
        assert "A100" in local.stdout
        assert remote.stdout == local.stdout

    def test_job_pressure_identical(self, published_data):
        start, end = datetime.datetime(2026, 10, 1), datetime.datetime(2026, 11, 1)

        local = load_job_pressure(str(published_data), start, end)
        remote = load_job_pressure(resolve_data_dir(f"s3://{BUCKET}"), start, end)

        assert local.height == 2
        assert remote.sort("GlobalJobId").equals(local.sort("GlobalJobId"))
        assert remote.schema == pl.Schema(JOB_PRESSURE_SCHEMA)

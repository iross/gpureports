"""Tests for where the dashboard server reads its data and host lists from."""

import asyncio
import datetime
import importlib
import json
import sys
from pathlib import Path

import polars as pl
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

import dashboard.data  # noqa: E402
import dashboard.server  # noqa: E402
import read_data  # noqa: E402

TS = datetime.datetime(2026, 5, 15, 10, 0, 0)


def _write_gpu_state(directory, machines):
    n = len(machines)
    pl.DataFrame(
        {
            "Name": [f"slot1_1@{m}" for m in machines],
            "AssignedGPUs": [f"GPU-{i}" for i in range(n)],
            "State": ["Claimed"] * n,
            "PrioritizedProjects": [""] * n,
            "Machine": machines,
            "GPUs_DeviceName": ["NVIDIA H200"] * n,
            "RemoteOwner": ["alice"] * n,
            "PreventJobsReason": [None] * n,
            "timestamp": [TS] * n,
        }
    ).write_parquet(str(directory / "gpu_state_2026-05.parquet"))


@pytest.fixture
def load_server(monkeypatch):
    """Reload dashboard.server under the test's environment; restore it afterwards."""
    monkeypatch.setattr(read_data, "_CHTC_OWNED_HOSTS", None)

    def _load():
        return importlib.reload(dashboard.server)

    yield _load
    monkeypatch.undo()
    importlib.reload(dashboard.server)


def _heatmap_machines(server):
    start = (TS - datetime.timedelta(minutes=5)).isoformat()
    response = asyncio.run(server.heatmap(start=start, end=TS.isoformat(), bucket_minutes=15, hours=24))
    return [m["name"] for m in json.loads(response.body)["machines"]]


def test_reads_gpu_state_from_gpu_data_dir(tmp_path, monkeypatch, load_server):
    _write_gpu_state(tmp_path, ["gpu1.chtc.wisc.edu"])
    monkeypatch.setenv("GPU_DATA_DIR", str(tmp_path))

    server = load_server()

    assert server.DATA_DIR == str(tmp_path)
    assert _heatmap_machines(server) == ["gpu1.chtc.wisc.edu"]


def test_masks_hosts_from_app_masked_hosts_yaml_when_data_dir_has_none(tmp_path, monkeypatch, load_server):
    masked = next(iter(read_data.load_host_exclusions(None, str(dashboard.data.MASKED_HOSTS_FILE))))
    _write_gpu_state(tmp_path, ["gpu1.chtc.wisc.edu", f"{masked}.chtc.wisc.edu"])
    monkeypatch.setenv("GPU_DATA_DIR", str(tmp_path))

    server = load_server()

    assert _heatmap_machines(server) == ["gpu1.chtc.wisc.edu"]


def test_missing_gpu_data_dir_fails_at_startup(tmp_path, monkeypatch, load_server):
    monkeypatch.setenv("GPU_DATA_DIR", str(tmp_path / "absent"))

    with pytest.raises(RuntimeError, match="GPU_DATA_DIR"):
        load_server()


@pytest.mark.parametrize("attr", ["CHTC_OWNED_FILE", "MASKED_HOSTS_FILE"])
def test_missing_host_list_fails_at_startup(tmp_path, monkeypatch, load_server, attr):
    monkeypatch.setenv("GPU_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(dashboard.data, attr, tmp_path / "absent")

    with pytest.raises(RuntimeError, match="absent is missing"):
        load_server()

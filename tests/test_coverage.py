"""Tests for collection-coverage measurement and its report line."""

import datetime
import sys
from pathlib import Path
from types import SimpleNamespace

import polars as pl

sys.path.insert(0, str(Path(__file__).parent.parent))

from classify_slots import calculate_coverage  # noqa: E402
from reporting import coverage_is_low, format_coverage  # noqa: E402

T0 = datetime.datetime(2026, 11, 1)
MIN = datetime.timedelta(minutes=1)


def _frames(minutes: list[int]) -> SimpleNamespace:
    """Frames stub whose raw rows are snapshots at T0 + minutes, two GPUs per snapshot."""
    stamps = [T0 + m * MIN for m in minutes for _ in range(2)]
    return SimpleNamespace(raw=pl.LazyFrame({"timestamp": stamps}))


def _coverage(minutes: list[int], window_minutes: int) -> dict:
    return calculate_coverage(_frames(minutes), T0, T0 + window_minutes * MIN)


def test_steady_collection_is_full_coverage():
    cov = _coverage(list(range(0, 1440, 5)), 1440)

    assert cov["gaps"] == []
    assert cov["coverage_pct"] == 100.0
    assert format_coverage(cov) == "Coverage: 100.0% (no gaps > 15 min)"


def test_interior_gap_counts_time_beyond_normal_interval():
    minutes = [m for m in range(0, 1440, 5) if not 60 < m < 180]

    cov = _coverage(minutes, 1440)

    assert cov["gaps"] == [(T0 + 60 * MIN, T0 + 180 * MIN)]
    assert cov["missing"] == 115 * MIN
    assert round(cov["coverage_pct"], 2) == round(100 * (1 - 115 / 1440), 2)


def test_gap_at_or_below_threshold_is_ignored():
    minutes = [m for m in range(0, 120, 5) if m not in (35, 40)]

    assert _coverage(minutes, 115)["gaps"] == []


def test_missing_leading_and_trailing_data_counts_as_gaps():
    cov = _coverage(list(range(600, 840, 5)), 1440)

    assert [g[0] for g in cov["gaps"]] == [T0 + 835 * MIN, T0]
    assert coverage_is_low(cov)


def test_empty_window_is_zero_coverage():
    cov = _coverage([], 60)

    assert cov["coverage_pct"] < 10
    assert coverage_is_low(cov)


def test_format_names_longest_gap_and_count():
    minutes = [0, 5, 65, 70, 300]

    line = format_coverage(_coverage(minutes, 300))

    assert line.startswith("Coverage: ")
    assert "2 gaps > 15 min, longest 3.8 h from 2026-11-01 01:10 UTC" in line


def test_missing_coverage_is_not_low():
    assert not coverage_is_low(None)

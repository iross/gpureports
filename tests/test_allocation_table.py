"""Tests for scripts/allocation_table.py row arithmetic and rendering."""

import datetime
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from scripts.allocation_table import class_totals, render, table_rows, to_central  # noqa: E402


def test_to_central_converts_utc_across_dst():
    assert to_central(datetime.datetime(2026, 12, 9, 14, 10)) == "2026-12-09 08:10 CST"
    assert to_central(datetime.datetime(2026, 9, 10, 14, 15)) == "2026-09-10 09:15 CDT"


def _stats(claimed: float, available: float) -> dict:
    return {"avg_claimed": claimed, "avg_total_available": available}


DEVICE_STATS = {
    "Priority-ResearcherOwned": {"A100": _stats(4, 10), "L40S": _stats(6, 10)},
    "Priority-CHTCOwned": {"H200": _stats(2, 10)},
    "Shared": {"H200": _stats(9, 10)},
    "Backfill-ResearcherOwned": {"A100": _stats(5, 6)},
    "Backfill-CHTCOwned": {"H200": _stats(7, 8)},
}


def test_rows_count_backfill_on_primary_gpus_once():
    rows = {label: (busy, avail) for label, busy, avail in table_rows(class_totals(DEVICE_STATS))}

    assert rows["Prioritized, used by owners (primary)"] == (12, 30)
    assert rows["↳ Researcher-owned hardware"] == (10, 20)
    assert rows["Backfill (secondary) on prioritized GPUs"] == (12, 14)
    assert rows["Prioritized total (primary + backfill)"] == (24, 30)
    assert rows["All slots"] == (33, 40)


def test_missing_classes_render_as_na():
    rows = table_rows(class_totals({"Shared": {"H200": _stats(1, 2)}}))
    text = render(rows)

    assert "│ Open Capacity" in text and "50.0%" in text
    assert "n/a" in text


def test_render_lines_have_equal_width():
    lines = render(table_rows(class_totals(DEVICE_STATS))).splitlines()

    assert len({len(line) for line in lines}) == 1
    assert lines[0].startswith("┌") and lines[-1].startswith("└")

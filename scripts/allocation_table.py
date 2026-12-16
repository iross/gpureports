#!/usr/bin/env python3
"""
Allocation Table

Headline allocation by slot class (open capacity, prioritized primary, backfill)
over the last N days, drawn as a box table. Numbers match the REAL SLOTS summary
of usage_stats.py --group-by-device for the same window.
"""

import argparse
import datetime
import sys
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).parent.parent))

import classify_slots  # noqa: E402
from classify_slots import (  # noqa: E402
    calculate_allocation_usage_by_device_enhanced,
    calculate_coverage,
    prepare_frames,
)
from read_data import load_host_exclusions, resolve_data_dir, scan_time_filtered  # noqa: E402
from reporting import coverage_is_low, format_coverage  # noqa: E402

HEADERS = ("Slot class", "Allocated", "Avg GPUs busy / available")
PRIMARY = ("Priority-ResearcherOwned", "Priority-CHTCOwned")
SECONDARY = ("Backfill-ResearcherOwned", "Backfill-CHTCOwned")
CENTRAL = ZoneInfo("America/Chicago")


def to_central(ts: datetime.datetime) -> str:
    """Format a collector timestamp (naive UTC, from the collector container's clock) in US Central time."""
    return ts.replace(tzinfo=datetime.UTC).astimezone(CENTRAL).strftime("%Y-%m-%d %H:%M %Z")


def class_totals(device_stats: dict) -> dict[str, tuple[float, float]]:
    """Sum average claimed and available GPUs across device types for each slot class."""
    totals = {}
    for class_name, devices in device_stats.items():
        claimed = sum(s["avg_claimed"] for s in devices.values())
        available = sum(s["avg_total_available"] for s in devices.values())
        totals[class_name] = (claimed, available)
    return totals


def table_rows(totals: dict[str, tuple[float, float]]) -> list[tuple[str, float, float]]:
    """Build (label, busy, available) rows; backfill shares GPUs with primary, so totals count them once."""

    def total(classes: tuple[str, ...]) -> tuple[float, float]:
        pairs = [totals.get(c, (0.0, 0.0)) for c in classes]
        return sum(p[0] for p in pairs), sum(p[1] for p in pairs)

    oc_busy, oc_avail = totals.get("Shared", (0.0, 0.0))
    pri_busy, pri_avail = total(PRIMARY)
    bf_busy, bf_avail = total(SECONDARY)
    owned = totals.get("Priority-ResearcherOwned", (0.0, 0.0))
    reserved = totals.get("Priority-CHTCOwned", (0.0, 0.0))
    return [
        ("Open Capacity", oc_busy, oc_avail),
        ("Prioritized, used by owners (primary)", pri_busy, pri_avail),
        ("↳ Researcher-owned hardware", *owned),
        ("↳ Researcher-reserved capacity", *reserved),
        ("Backfill (secondary) on prioritized GPUs", bf_busy, bf_avail),
        ("Prioritized total (primary + backfill)", pri_busy + bf_busy, pri_avail),
        ("All slots", pri_busy + bf_busy + oc_busy, pri_avail + oc_avail),
    ]


def render(rows: list[tuple[str, float, float]]) -> str:
    """Draw rows as a box-drawing table with a rule between every row."""
    cells = [HEADERS] + [
        (label, f"{busy / avail * 100:.1f}%" if avail else "n/a", f"{busy:.1f} / {avail:.1f}")
        for label, busy, avail in rows
    ]
    widths = [max(len(row[i]) for row in cells) for i in range(len(HEADERS))]

    def rule(left: str, mid: str, right: str) -> str:
        return left + mid.join("─" * (w + 2) for w in widths) + right

    def line(row: tuple[str, ...], center: bool = False) -> str:
        parts = [(c.center(w) if center else c.ljust(w)) for c, w in zip(row, widths, strict=True)]
        return "│ " + " │ ".join(parts) + " │"

    out = [rule("┌", "┬", "┐"), line(cells[0], center=True)]
    for row in cells[1:]:
        out += [rule("├", "┼", "┤"), line(row)]
    out.append(rule("└", "┴", "┘"))
    return "\n".join(out)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.strip().splitlines()[0])
    parser.add_argument("--days", type=float, default=90, help="Days back from the latest data (default: 90)")
    parser.add_argument("--data-dir", default=".", help="Directory (or s3://bucket) with gpu_state_*.parquet")
    parser.add_argument("--exclude-hosts-yaml", default="masked_hosts.yaml", help="Host exclusions YAML")
    args = parser.parse_args()
    if args.days <= 0:
        parser.error("--days must be positive")

    classify_slots.HOST_EXCLUSIONS = load_host_exclusions(None, args.exclude_hosts_yaml)
    data_dir = resolve_data_dir(args.data_dir)
    frames = prepare_frames(scan_time_filtered(data_dir, args.days * 24))
    if frames.original_count == 0:
        sys.exit(f"No gpu_state data in the last {args.days:g} days under {args.data_dir}")

    device_stats = calculate_allocation_usage_by_device_enhanced(frames, include_all_devices=False)
    print(render(table_rows(class_totals(device_stats))))
    print(f"Data period: {to_central(frames.start_time)} to {to_central(frames.end_time)}")
    window_start = frames.end_time - datetime.timedelta(days=args.days)
    coverage = calculate_coverage(frames, window_start, frames.end_time)
    line = format_coverage(coverage, fmt_time=to_central)
    print(f"WARNING: incomplete data. {line}" if coverage_is_low(coverage) else line)


if __name__ == "__main__":
    main()

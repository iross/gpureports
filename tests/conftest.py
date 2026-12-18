"""Shared fixtures."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

import classify_slots  # noqa: E402


@pytest.fixture(autouse=True)
def _restore_host_exclusions(monkeypatch):
    """Restore the HOST_EXCLUSIONS global after each test.

    The dashboard and the reports set it from masked_hosts.yaml; left set, it filters the
    data of later tests.
    """
    monkeypatch.setattr(classify_slots, "HOST_EXCLUSIONS", classify_slots.HOST_EXCLUSIONS)

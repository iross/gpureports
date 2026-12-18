"""The dashboard image workflow must run when any file the image is built from changes."""

from pathlib import Path

import yaml

ROOT = Path(__file__).parent.parent
WORKFLOW = ROOT / ".github" / "workflows" / "build-dashboard.yml"


def _copied_sources() -> set[str]:
    """Build-context paths that Dockerfile.dashboard COPYs, as workflow path patterns."""
    sources = set()
    for line in (ROOT / "Dockerfile.dashboard").read_text().splitlines():
        words = line.split()
        if not words or words[0] != "COPY" or any(w.startswith("--from=") for w in words):
            continue
        for src in words[1:-1]:
            sources.add(src.rstrip("/") + "/**" if src.endswith("/") else src)
    return sources


def _trigger_paths() -> dict[str, list[str]]:
    workflow = yaml.safe_load(WORKFLOW.read_text())
    triggers = workflow.get("on", workflow.get(True))  # PyYAML reads the bare key `on` as True
    return {event: triggers[event]["paths"] for event in ("push", "pull_request")}


def test_dashboard_copy_sources_are_trigger_paths():
    sources = _copied_sources()
    assert "dashboard/**" in sources  # the parse found the COPY lines

    for event, paths in _trigger_paths().items():
        missing = sources - set(paths)
        assert not missing, f"build-dashboard.yml {event} paths lack {sorted(missing)}; add them"


def test_push_and_pull_request_paths_match():
    paths = _trigger_paths()
    assert paths["push"] == paths["pull_request"]

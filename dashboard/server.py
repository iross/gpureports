"""FastAPI server for the GPU state dashboard."""

import datetime
import hashlib
import os
from pathlib import Path

from fastapi import FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from dashboard.data import (
    APP_DIR,
    CHTC_OWNED_FILE,
    MASKED_HOSTS_FILE,
    get_counts_data,
    get_heatmap_data,
    get_opencap_users_data,
)
from read_data import load_chtc_owned_hosts

DASHBOARD_DIR = Path(__file__).resolve().parent


def _data_dir() -> str:
    """Return the directory holding gpu_state_*.parquet: $GPU_DATA_DIR, else the app directory.

    Raises:
        RuntimeError: The directory does not exist.
    """
    data_dir = os.environ.get("GPU_DATA_DIR", str(APP_DIR))
    if not Path(data_dir).is_dir():
        raise RuntimeError(
            f"GPU_DATA_DIR={data_dir!r} is not a directory; set it to the folder holding gpu_state_*.parquet"
        )
    return data_dir


def _load_host_lists() -> None:
    """Fail at startup if a host list is missing, instead of misclassifying hosts silently.

    load_chtc_owned_hosts() caches its result, so loading it here by absolute path also
    serves classify_slots' later calls, which pass its default path relative to the cwd.

    Raises:
        RuntimeError: chtc_owned or masked_hosts.yaml is missing.
    """
    for path in (CHTC_OWNED_FILE, MASKED_HOSTS_FILE):
        if not path.is_file():
            raise RuntimeError(f"{path} is missing; the dashboard needs it to classify hosts")
    load_chtc_owned_hosts(str(CHTC_OWNED_FILE))


DATA_DIR = _data_dir()
_load_host_lists()

app = FastAPI(title="GPU State Dashboard")

# Mount static files and templates
app.mount("/static", StaticFiles(directory=str(DASHBOARD_DIR / "static")), name="static")
templates = Jinja2Templates(directory=str(DASHBOARD_DIR / "templates"))

# Simple in-memory cache
_cache: dict[str, tuple[float, dict]] = {}
CACHE_TTL = 300  # 5 minutes


def _cache_key(prefix: str, start: str | None, end: str | None, bucket: int, hours: int = 24) -> str:
    raw = f"{prefix}|{start}|{end}|{bucket}|{hours if start is None else ''}"
    return hashlib.md5(raw.encode()).hexdigest()


def _parse_params(
    start: str | None, end: str | None, bucket_minutes: int
) -> tuple[datetime.datetime | None, datetime.datetime | None, int]:
    start_dt = datetime.datetime.fromisoformat(start) if start else None
    end_dt = datetime.datetime.fromisoformat(end) if end else None
    return start_dt, end_dt, bucket_minutes


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/api/heatmap")
async def heatmap(
    start: str | None = Query(None, description="ISO datetime start, e.g. 2026-01-15T00:00"),
    end: str | None = Query(None, description="ISO datetime end, e.g. 2026-01-16T00:00"),
    bucket_minutes: int = Query(15, description="Time bucket size in minutes"),
    hours: int = Query(24, description="Hours of history when start is omitted"),
):
    key = _cache_key("heatmap", start, end, bucket_minutes, hours)
    now = datetime.datetime.now().timestamp()
    if key in _cache:
        cached_time, cached_data = _cache[key]
        if now - cached_time < CACHE_TTL:
            return JSONResponse(content=cached_data)

    start_dt, end_dt, bucket_minutes = _parse_params(start, end, bucket_minutes)
    data = get_heatmap_data(start=start_dt, end=end_dt, bucket_minutes=bucket_minutes, base_dir=DATA_DIR, hours=hours)
    _cache[key] = (now, data)
    return JSONResponse(content=data)


@app.get("/api/counts")
async def counts(
    start: str | None = Query(None, description="ISO datetime start, e.g. 2026-01-15T00:00"),
    end: str | None = Query(None, description="ISO datetime end, e.g. 2026-01-16T00:00"),
    bucket_minutes: int = Query(15, description="Time bucket size in minutes"),
    hours: int = Query(24, description="Hours of history when start is omitted"),
):
    key = _cache_key("counts", start, end, bucket_minutes, hours)
    now = datetime.datetime.now().timestamp()
    if key in _cache:
        cached_time, cached_data = _cache[key]
        if now - cached_time < CACHE_TTL:
            return JSONResponse(content=cached_data)

    start_dt, end_dt, bucket_minutes = _parse_params(start, end, bucket_minutes)
    data = get_counts_data(start=start_dt, end=end_dt, bucket_minutes=bucket_minutes, base_dir=DATA_DIR, hours=hours)
    _cache[key] = (now, data)
    return JSONResponse(content=data)


@app.get("/api/opencap_users")
async def opencap_users(
    start: str | None = Query(None, description="ISO datetime start, e.g. 2026-01-15T00:00"),
    end: str | None = Query(None, description="ISO datetime end, e.g. 2026-01-16T00:00"),
    bucket_minutes: int = Query(15, description="Time bucket size in minutes"),
    hours: int = Query(24, description="Hours of history when start is omitted"),
):
    key = _cache_key("opencap_users", start, end, bucket_minutes, hours)
    now = datetime.datetime.now().timestamp()
    if key in _cache:
        cached_time, cached_data = _cache[key]
        if now - cached_time < CACHE_TTL:
            return JSONResponse(content=cached_data)

    start_dt, end_dt, bucket_minutes = _parse_params(start, end, bucket_minutes)
    data = get_opencap_users_data(
        start=start_dt, end=end_dt, bucket_minutes=bucket_minutes, base_dir=DATA_DIR, hours=hours
    )
    _cache[key] = (now, data)
    return JSONResponse(content=data)

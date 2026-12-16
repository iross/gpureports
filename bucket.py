#!/usr/bin/env python3
"""Publish the collectors' Parquet files to an S3-compatible bucket and mirror them back locally.

The PVC stays the collectors' working store. After each write, collector.py and
get_job_pressure.py call publish(), which uploads the month's file to the bucket root under
the same file name. S3 makes an object (including a multipart upload) visible only once the
upload completes, so a GET during an upload returns the previous complete file or the new
one, never a partial one.

Configuration comes from the environment. In k8s the endpoint and bucket are plain env values
in the CronJob manifests and the keys come from the gpu-data-bucket SealedSecret (OPERATIONS.md):

    GPU_DATA_BUCKET        bucket name; publishing is skipped when unset
    AWS_ENDPOINT_URL       S3 endpoint URL (https://s3.chtc.chtc.io); omit for AWS itself
    AWS_ACCESS_KEY_ID      credentials (or any other source boto3 reads)
    AWS_SECRET_ACCESS_KEY

CLI:

    python bucket.py upload /data/*.parquet         # one-time backfill from the PVC
    python bucket.py pull <bucket> [dest_dir]       # copy changed files into dest_dir
"""

import os
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Annotated

import typer

BUCKET_ENV = "GPU_DATA_BUCKET"


def _client():
    import boto3
    from botocore.config import Config

    # Path-style requests (endpoint/bucket/key) work on Ceph RGW and other S3-compatible
    # stores that lack wildcard DNS for virtual-hosted bucket names, as well as on AWS.
    # By default boto3 >= 1.36 sends uploads as aws-chunked bodies with trailing checksums;
    # CHTC's RGW rejects those with MissingContentLength, so checksums are sent only when an
    # operation requires them.
    config = Config(
        s3={"addressing_style": "path"},
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
    )
    return boto3.client("s3", config=config)


def publish(path: Path, bucket: str | None = None) -> bool:
    """Upload path to the bucket under its file name; return whether it was uploaded.

    Never raises: a failed upload is logged to stderr with the bucket, key and error, so
    the collection run that wrote path still succeeds and the local copy is untouched.

    Args:
        path: Parquet file to upload.
        bucket: Bucket name; defaults to $GPU_DATA_BUCKET.
    """
    bucket = bucket or os.environ.get(BUCKET_ENV)
    if not bucket:
        print(f"{BUCKET_ENV} is not set; not publishing {path.name}", file=sys.stderr)
        return False
    key = path.name
    try:
        _client().upload_file(str(path), bucket, key)
    except Exception as e:  # any upload failure must not fail the collection run (TASK-56 AC #3)
        print(f"Warning: upload of {path} to s3://{bucket}/{key} failed: {e!r}", file=sys.stderr)
        return False
    print(f"Published {path.name} to s3://{bucket}/{key}")
    return True


def _parquet_objects(client, bucket: str) -> Iterator[dict]:
    """Yield the bucket-root Parquet objects publish() writes, skipping anything else."""
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Delimiter="/"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet") and not key.startswith("."):
                yield obj


def _is_current(local: Path, obj: dict) -> bool:
    if not local.exists():
        return False
    stat = local.stat()
    return stat.st_size == obj["Size"] and int(stat.st_mtime) == int(obj["LastModified"].timestamp())


def sync(bucket: str, dest: Path) -> list[str]:
    """Download the bucket's Parquet files that are missing or changed in dest.

    A local file is current when its size and mtime match the object's size and
    LastModified (downloads set the mtime). Each download goes to a dot-prefixed temp file
    that is renamed into place, so readers globbing dest never see a partial file.

    Args:
        bucket: Bucket name.
        dest: Existing local directory to mirror into.

    Returns:
        Names of the files downloaded.
    """
    client = _client()
    fetched = []
    for obj in _parquet_objects(client, bucket):
        local = dest / obj["Key"]
        if _is_current(local, obj):
            continue
        tmp = dest / f".{obj['Key']}.tmp"
        client.download_file(bucket, obj["Key"], str(tmp))
        modified = obj["LastModified"].timestamp()
        os.utime(tmp, (modified, modified))
        os.replace(tmp, local)
        fetched.append(obj["Key"])
    return fetched


def cache_dir(bucket: str) -> Path:
    """Local directory that read_data.resolve_data_dir() mirrors bucket into."""
    base = os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache"
    return Path(base) / "gpu_health_monitoring" / bucket


app = typer.Typer(help=__doc__.split("\n\n")[0], no_args_is_help=True)


@app.command()
def upload(
    files: Annotated[list[Path], typer.Argument(help="Parquet files to upload", exists=True, dir_okay=False)],
    bucket: Annotated[str | None, typer.Option(help=f"Bucket name; defaults to ${BUCKET_ENV}")] = None,
) -> None:
    """Upload files to the bucket under their file names (e.g. the one-time backfill)."""
    if not (bucket or os.environ.get(BUCKET_ENV)):
        raise typer.BadParameter(f"pass --bucket or set {BUCKET_ENV}", param_hint="--bucket")
    failed = [f.name for f in files if not publish(f, bucket)]
    if failed:
        typer.echo(f"{len(failed)} of {len(files)} uploads failed: {', '.join(failed)}", err=True)
        raise typer.Exit(1)
    typer.echo(f"Uploaded {len(files)} file(s)")


@app.command()
def pull(
    bucket: Annotated[str, typer.Argument(help="Bucket name")],
    dest: Annotated[Path, typer.Argument(help="Directory to copy into", exists=True, file_okay=False)] = Path("."),
) -> None:
    """Copy the bucket's Parquet files that are missing or changed into dest."""
    fetched = sync(bucket, dest)
    typer.echo(f"Downloaded {len(fetched)} file(s) into {dest}" + (f": {', '.join(fetched)}" if fetched else ""))


if __name__ == "__main__":
    app()

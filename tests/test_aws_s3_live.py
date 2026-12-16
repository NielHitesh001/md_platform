"""Opt-in AWS integration probe; uses a unique object and never deletes data."""

from __future__ import annotations

import hashlib
import os
import shlex
import subprocess
import uuid
from pathlib import Path

import boto3
import pytest
from botocore.config import Config

pytestmark = pytest.mark.integration


@pytest.mark.skipif(
    not os.getenv("MARKETDATA_AWS_TEST_BUCKET"),
    reason="MARKETDATA_AWS_TEST_BUCKET not set; AWS S3 verification is opt-in",
)
@pytest.mark.skipif(
    not (os.getenv("AWS_ACCESS_KEY_ID") and os.getenv("AWS_SECRET_ACCESS_KEY")),
    reason="static AWS credentials are required by the C++ SigV4 transport",
)
def test_aws_cpp_sigv4_put_head_and_readback(tmp_path: Path) -> None:
    """Exercise the application's signed C++ PUT/HEAD against real AWS S3."""
    bucket = os.environ["MARKETDATA_AWS_TEST_BUCKET"]
    region = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
    key = f"codex-integration/{uuid.uuid4().hex}/probe.bin"
    payload = b"market-data-curl-s3-verified-payload-v1"
    digest = hashlib.sha256(payload).hexdigest()

    root = Path(__file__).resolve().parents[1]
    binary = tmp_path / "test_curl_s3_transport"
    compiler = os.environ.get("CXX", "c++")
    cflags = shlex.split(
        subprocess.run(
            ["curl-config", "--cflags"], check=True, text=True, capture_output=True
        ).stdout
    )
    libraries = shlex.split(
        subprocess.run(["curl-config", "--libs"], check=True, text=True, capture_output=True).stdout
    )
    subprocess.run(
        [
            compiler,
            "-std=c++20",
            "-Wall",
            "-Wextra",
            "-Werror",
            "-Wshadow",
            "-Wconversion",
            "-Wpedantic",
            f"-I{root / 'cpp/include'}",
            *cflags,
            str(root / "cpp/tests/curl_s3_transport_probe.cpp"),
            *libraries,
            "-o",
            str(binary),
        ],
        check=True,
    )

    result = subprocess.run(
        [str(binary), f"https://s3.{region}.amazonaws.com", bucket, key, region],
        check=False,
        capture_output=True,
        text=True,
        env=os.environ.copy(),
    )
    assert result.returncode == 0, result.stderr
    assert "PUT and HEAD verification passed" in result.stdout

    client = boto3.client(
        "s3",
        region_name=region,
        config=Config(
            connect_timeout=5,
            read_timeout=15,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )
    head = client.head_object(Bucket=bucket, Key=key)
    assert head["ContentLength"] == len(payload)
    stored = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert hashlib.sha256(stored).hexdigest() == digest

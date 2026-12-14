"""Opt-in AWS integration probe; uses a unique object and never deletes data."""

from __future__ import annotations

import hashlib
import os
import uuid

import boto3
import pytest
from botocore.config import Config

pytestmark = pytest.mark.integration


@pytest.mark.skipif(
    not os.getenv("MARKETDATA_AWS_TEST_BUCKET"),
    reason="MARKETDATA_AWS_TEST_BUCKET not set; AWS S3 verification is opt-in",
)
def test_aws_s3_put_head_get_integrity() -> None:
    """Verify auth and object persistence in a user-designated dedicated test bucket."""
    bucket = os.environ["MARKETDATA_AWS_TEST_BUCKET"]
    region = os.getenv("AWS_REGION", "us-east-1")
    key = f"codex-integration/{uuid.uuid4().hex}/probe.bin"
    payload = b"market-data-engine-aws-s3-integrity-probe-v1"
    digest = hashlib.sha256(payload).hexdigest()
    client = boto3.client(
        "s3",
        region_name=region,
        config=Config(
            connect_timeout=5,
            read_timeout=15,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )
    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=payload,
        Metadata={"sha256": digest},
    )
    head = client.head_object(Bucket=bucket, Key=key)
    assert head["ContentLength"] == len(payload)
    assert head["Metadata"]["sha256"] == digest
    stored = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert hashlib.sha256(stored).hexdigest() == digest

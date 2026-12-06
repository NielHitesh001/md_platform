"""Shared HTTP helper with exponential backoff retry on HTTP 429."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import Any

import httpx


def get_with_retry(
    client: httpx.Client,
    url: str,
    *,
    params: Mapping[str, Any] | None = None,
    headers: Mapping[str, str] | None = None,
    max_retries: int = 5,
    backoff_base_seconds: float = 0.5,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> httpx.Response:
    """Perform an HTTP GET, retrying on 429 rate limits with exponential backoff."""
    for attempt in range(max_retries + 1):
        response = client.get(url, params=params, headers=headers)
        if response.status_code != 429:
            response.raise_for_status()
            return response

        if attempt == max_retries:
            response.raise_for_status()

        retry_after = response.headers.get("Retry-After")
        if retry_after is not None and retry_after.isdigit():
            delay = float(retry_after)
        else:
            delay = backoff_base_seconds * (2**attempt)
        sleep_fn(delay)

    raise RuntimeError("Unreachable retry loop exit")

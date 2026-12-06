"""Shared HTTP helper with exponential backoff retry on HTTP 429."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import urlsplit

import httpx

MAX_BACKOFF_SECONDS = 30.0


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
    """GET with bounded retries for rate limits and transient transport/server errors.

    Error messages intentionally omit request URLs and underlying exception text because
    providers such as FRED require API keys in query parameters.
    """
    for attempt in range(max_retries + 1):
        try:
            response = client.get(url, params=params, headers=headers)
        except httpx.TransportError as exc:
            if attempt == max_retries:
                raise RuntimeError(
                    f"HTTP transport failed ({type(exc).__name__}) for {urlsplit(url).path}"
                ) from None
            sleep_fn(min(backoff_base_seconds * (2**attempt), MAX_BACKOFF_SECONDS))
            continue
        if response.status_code != 429:
            if response.status_code < 500 and response.status_code != 408:
                try:
                    response.raise_for_status()
                except httpx.HTTPStatusError:
                    raise RuntimeError(
                        f"HTTP request failed (status={response.status_code}) "
                        f"for {urlsplit(url).path}"
                    ) from None
                return response
            if attempt == max_retries:
                raise RuntimeError(
                    f"HTTP request failed (status={response.status_code}) "
                    f"for {urlsplit(url).path}"
                )

        if attempt == max_retries:
            raise RuntimeError(
                f"HTTP request failed (status={response.status_code}) "
                f"for {urlsplit(url).path}"
            )

        retry_after = response.headers.get("Retry-After")
        if response.status_code == 429 and retry_after is not None and retry_after.isdigit():
            delay = min(float(retry_after), MAX_BACKOFF_SECONDS)
        else:
            delay = min(backoff_base_seconds * (2**attempt), MAX_BACKOFF_SECONDS)
        sleep_fn(delay)

    raise RuntimeError("Unreachable retry loop exit")

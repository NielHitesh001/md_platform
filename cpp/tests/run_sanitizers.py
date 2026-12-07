#!/usr/bin/env python3
"""Compile and run every C++ suite with one selected compiler sanitizer."""

from __future__ import annotations

import argparse
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path


def free_port(sock_type: int) -> int:
    with socket.socket(socket.AF_INET, sock_type) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def read_url(url: str) -> str:
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            return response.read().decode("utf-8")
    except urllib.error.HTTPError as response:
        return response.read().decode("utf-8")


def run_thread_sanitized_runtime(binary: Path, root: Path) -> None:
    metrics_port = free_port(socket.SOCK_STREAM)
    feed_port = free_port(socket.SOCK_DGRAM)
    proc = subprocess.Popen(
        [
            str(binary),
            "--config",
            str(root / "cpp" / "config" / "venue_equities.conf"),
            "--metrics-port",
            str(metrics_port),
            "--feed-bind",
            "127.0.0.1",
            "--feed-port",
            str(feed_port),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        health_url = f"http://127.0.0.1:{metrics_port}/healthz"
        deadline = time.monotonic() + 15
        while True:
            try:
                read_url(health_url)
                break
            except (OSError, urllib.error.URLError):
                if proc.poll() is not None:
                    raise RuntimeError("TSan runtime exited before HTTP startup") from None
                if time.monotonic() >= deadline:
                    raise TimeoutError("TSan runtime HTTP endpoint did not start") from None
                time.sleep(0.05)

        metrics_url = f"http://127.0.0.1:{metrics_port}/metrics"
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            for index in range(150):
                seq = 1000 + index + (1 if index >= 75 else 0)
                itch = bytearray(38)
                itch[0:2] = (36).to_bytes(2, "big")
                itch[2] = ord("A")
                itch[3:5] = (77).to_bytes(2, "big")
                itch[7:13] = seq.to_bytes(6, "big")
                itch[13:21] = (10_000 + seq).to_bytes(8, "big")
                itch[21] = ord("B")
                itch[22:26] = (100).to_bytes(4, "big")
                itch[34:38] = (1_500_000).to_bytes(4, "big")
                mold = (
                    b"NASDAQTEST"
                    + seq.to_bytes(8, "big")
                    + (1).to_bytes(2, "big")
                    + itch
                )
                sender.sendto(mold, ("127.0.0.1", feed_port))
                if index % 10 == 9:
                    ready = read_url(f"http://127.0.0.1:{metrics_port}/readyz")
                    if '"ready":true' not in ready:
                        raise RuntimeError(f"Runtime readiness failed during UDP traffic: {ready}")
                    read_url(metrics_url)
                time.sleep(0.0002)

        expected = re.compile(r"md_platform_ingest_packets_received_total\{[^}]+\} 150(?:\.0+)?$")
        deadline = time.monotonic() + 5
        while True:
            metrics = read_url(metrics_url)
            if any(expected.search(line) for line in metrics.splitlines()):
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("TSan runtime did not ingest the full UDP batch")
            time.sleep(0.05)
        if not any("md_platform_archive_events_consumed_total" in line and not line.endswith(" 0")
                   for line in metrics.splitlines()):
            raise RuntimeError("Runtime did not consume archive events")
        if not any(
            line.startswith("md_platform_archive_push_failures_total")
            and line.endswith(" 0")
            for line in metrics.splitlines()
        ):
            raise RuntimeError("Runtime reported archive ring push failures")
        ready = read_url(f"http://127.0.0.1:{metrics_port}/readyz")
        if '"ready":true' not in ready:
            raise RuntimeError("Runtime was not ready after UDP traffic and a sequence gap")

        proc.send_signal(signal.SIGTERM)
        output, _ = proc.communicate(timeout=15)
        if "WARNING: ThreadSanitizer" in output:
            raise RuntimeError("ThreadSanitizer reported a runtime race")
        if proc.returncode != 0 or "events unflushed" not in output:
            raise RuntimeError(
                "Runtime did not report clean shutdown with unflushed archival events"
            )
        if "tcp_exchange_replay=not-live" not in output:
            raise RuntimeError(
                "Runtime startup did not disclose that TCP exchange replay is not live"
            )
        print("[PASS thread] runtime UDP + concurrent HTTP metrics + explicit archival failure")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run C++ tests with a sanitizer.")
    parser.add_argument("sanitizer", choices=("address", "undefined", "thread"))
    parser.add_argument("--cxx", default=os.environ.get("CXX", "c++"))
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[2]
    include = root / "cpp" / "include"
    tests = sorted((root / "cpp" / "tests").glob("test_*.cpp"))
    runtime = root / "cpp" / "src" / "md_runtime_main.cpp"
    flags = [
        "-std=c++20",
        "-O1",
        "-g",
        "-Wall",
        "-Wextra",
        "-Werror",
        "-Wshadow",
        "-Wconversion",
        "-Wpedantic",
        "-fno-omit-frame-pointer",
        f"-fsanitize={args.sanitizer}",
    ]

    with tempfile.TemporaryDirectory(prefix=f"md_{args.sanitizer}_") as tmp:
        out_dir = Path(tmp)
        for source in [*tests, runtime]:
            binary = out_dir / source.stem
            compile_flags = list(flags)
            if source.name == "test_hotpath_allocations.cpp" and sys.platform == "linux":
                compile_flags.extend(
                    [
                        "-DMD_ALLOCATOR_WRAPPED",
                        "-Wl,--wrap=malloc",
                        "-Wl,--wrap=calloc",
                        "-Wl,--wrap=realloc",
                        "-Wl,--wrap=free",
                    ]
                )
            compile_cmd = [args.cxx, *compile_flags, f"-I{include}", str(source), "-o", str(binary)]
            subprocess.run(compile_cmd, check=True)
            if source == runtime:
                continue
            subprocess.run([str(binary)], check=True)
            print(f"[PASS {args.sanitizer}] {source.name}", flush=True)
        if args.sanitizer == "thread":
            run_thread_sanitized_runtime(out_dir / runtime.stem, root)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except subprocess.CalledProcessError as exc:
        print(f"ERROR: command failed with exit {exc.returncode}: {exc.cmd}", file=sys.stderr)
        raise SystemExit(exc.returncode) from None

#!/usr/bin/env python3
"""Exercise the shipped runtime over UDP + HTTP and verify archived sequences."""

from __future__ import annotations

import argparse
import re
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

FIRST_SEQ = 1000
MESSAGE_COUNT = 4200
DROP_SEQ = FIRST_SEQ + 1001
REORDER_START = FIRST_SEQ + 2800


def free_port(sock_type: int) -> int:
    with socket.socket(socket.AF_INET, sock_type) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def read_url(url: str) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=1.0) as response:
            return response.status, response.read().decode("utf-8")
    except urllib.error.HTTPError as response:
        return response.code, response.read().decode("utf-8")


def make_packet(seq: int) -> bytes:
    itch = bytearray(38)
    itch[0:2] = (36).to_bytes(2, "big")
    itch[2] = ord("A")
    itch[3:5] = (77).to_bytes(2, "big")
    itch[7:13] = seq.to_bytes(6, "big")
    itch[13:21] = seq.to_bytes(8, "big")
    itch[21] = ord("B")
    itch[22:26] = (100).to_bytes(4, "big")
    itch[34:38] = (1_500_000).to_bytes(4, "big")
    return b"NASDAQTEST" + seq.to_bytes(8, "big") + (1).to_bytes(2, "big") + itch


def expected_sequences() -> list[int]:
    seqs = [seq for seq in range(FIRST_SEQ, FIRST_SEQ + MESSAGE_COUNT) if seq != DROP_SEQ]
    index = seqs.index(REORDER_START)
    seqs[index : index + 3] = [REORDER_START, REORDER_START + 2, REORDER_START + 1]
    return seqs


def metric(text: str, name: str) -> int | None:
    pattern = re.compile(rf"^{re.escape(name)}(?:\{{[^}}]*\}})?\s+([0-9]+)(?:\.0+)?$", re.M)
    found = pattern.search(text)
    return int(found.group(1)) if found else None


def wait_metrics(url: str, packet_count: int, timeout: float = 20.0) -> str:
    deadline = time.monotonic() + timeout
    latest = ""
    while time.monotonic() < deadline:
        status, latest = read_url(url)
        received = metric(latest, "md_platform_ingest_packets_received_total")
        if status == 200 and received == packet_count:
            return latest
        time.sleep(0.025)
    raise AssertionError(
        f"runtime did not ingest/archive all messages in time; packets="
        f"{metric(latest, 'md_platform_ingest_packets_received_total')}, "
        f"archive_events={metric(latest, 'md_platform_archive_events_consumed_total')}"
        f", archive_fill={metric(latest, 'md_platform_max_archive_ring_fill_ratio')}"
    )


def wait_archive_events(url: str, packet_count: int, timeout: float = 20.0) -> str:
    deadline = time.monotonic() + timeout
    latest = ""
    while time.monotonic() < deadline:
        status, latest = read_url(url)
        consumed = metric(latest, "md_platform_archive_events_consumed_total")
        if status == 200 and consumed == packet_count + 1:
            return latest
        time.sleep(0.025)
    failures = metric(latest, "md_platform_archive_push_failures_total")
    consumed = metric(latest, "md_platform_archive_events_consumed_total")
    raise AssertionError(
        f"archive drain incomplete: consumed={consumed}, "
        f"push_failures={failures}, "
        f"archive_fill={metric(latest, 'md_platform_max_archive_ring_fill_ratio')}, "
        f"metrics={latest}"
    )


def run_replay_profiles(binary: Path) -> None:
    def packet_for(seq: int) -> bytes:
        itch = bytearray(38)
        itch[0:2] = (36).to_bytes(2, "big")
        itch[2] = ord("A")
        itch[3:5] = (77).to_bytes(2, "big")
        itch[7:13] = seq.to_bytes(6, "big")
        itch[13:21] = (12345).to_bytes(8, "big")
        itch[21] = ord("B")
        itch[22:26] = (100).to_bytes(4, "big")
        itch[34:38] = (1_500_000).to_bytes(4, "big")
        return b"NASDAQTEST" + seq.to_bytes(8, "big") + (1).to_bytes(2, "big") + itch

    packet = packet_for(FIRST_SEQ)
    with tempfile.TemporaryDirectory(prefix="md_replay_") as temp_dir:
        capture = Path(temp_dir) / "valid.mdrec"
        capture.write_bytes(
            b"MDREC1\r\n" + struct.pack(">QI", 1_000_000_000, len(packet)) + packet
        )
        command = [
            str(binary), "--metrics-port", "0", "--replay-file", str(capture),
            "--replay-speed", "1000000", "--test-archive-sink", "--oneshot",
        ]
        result = subprocess.run(command, capture_output=True, text=True, timeout=10)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "format=MDREC1 packets=1 envelopes=1" in result.stdout
        assert "parse_errors=0" in result.stdout
        assert "archival_flushed=true" in result.stdout

        corrupt = Path(temp_dir) / "truncated.mdrec"
        corrupt.write_bytes(b"MDREC1\r\n" + struct.pack(">Q", 1_000_000_000) + b"\x00\x00")
        rejected = subprocess.run(
            [str(binary), "--metrics-port", "0", "--replay-file", str(corrupt), "--oneshot"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert rejected.returncode == 2, rejected.stdout + rejected.stderr
        assert "Malformed or invalid replay capture" in rejected.stderr

        unordered = Path(temp_dir) / "unordered.mdrec"
        unordered.write_bytes(
            b"MDREC1\r\n"
            + struct.pack(">QI", 2_000_000_000, len(packet))
            + packet
            + struct.pack(">QI", 1_000_000_000, len(packet))
            + packet
        )
        time_order = subprocess.run(
            [str(binary), "--metrics-port", "0", "--replay-file", str(unordered), "--oneshot"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert time_order.returncode == 2
        assert "timestamps are not monotonic" in time_order.stderr

        paused_capture = Path(temp_dir) / "pause-resume.mdrec"
        second_packet = packet_for(FIRST_SEQ + 1)
        paused_capture.write_bytes(
            b"MDREC1\r\n"
            + struct.pack(">QI", 1_000_000_000, len(packet))
            + packet
            + struct.pack(">QI", 2_000_000_000, len(second_packet))
            + second_packet
        )
        paused = subprocess.Popen(
            [
                str(binary), "--metrics-port", "0", "--replay-file", str(paused_capture),
                "--test-archive-sink",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            time.sleep(0.2)
            paused.send_signal(signal.SIGUSR1)
            time.sleep(1.1)
            assert paused.poll() is None, "replay exited instead of remaining paused"
            paused.send_signal(signal.SIGUSR1)
            time.sleep(0.2)
            paused.send_signal(signal.SIGTERM)
            output, _ = paused.communicate(timeout=10)
            assert paused.returncode == 0, output
            assert "format=MDREC1 packets=2 envelopes=2" in output
            assert "archival_flushed=true" in output
        finally:
            if paused.poll() is None:
                paused.kill()
                paused.communicate()
    print(
        "[PASS runtime-replay] timestamped archive, pause/resume, "
        "timestamp validation, and corrupt-record rejection"
    )


def run_profile(binary: Path, root: Path, paced: bool, sanitizer: str, archive_sink: bool) -> None:
    metrics_port = free_port(socket.SOCK_STREAM)
    feed_port = free_port(socket.SOCK_DGRAM)
    command = [
        str(binary), "--config", str(root / "cpp/config/venue_equities.conf"),
        "--metrics-port", str(metrics_port), "--feed-bind", "127.0.0.1",
        "--feed-port", str(feed_port), "--feed-rcvbuf", "8388608",
        "--force-exit-timeout-ms", "15000",
    ]
    if archive_sink:
        command.append("--test-archive-sink")
    proc = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        env={**__import__("os").environ, "TSAN_OPTIONS": "halt_on_error=1"},
    )
    ready_errors: list[str] = []
    monitor_done = threading.Event()
    monitor_started = threading.Event()

    def monitor_ready() -> None:
        url = f"http://127.0.0.1:{metrics_port}/readyz"
        deadline = time.monotonic() + 15
        while not monitor_done.is_set():
            try:
                status, body = read_url(url)
                if status != 200 or '"ready":true' not in body:
                    ready_errors.append(f"HTTP {status}: {body[:160]}")
                    return
                monitor_started.set()
            except (OSError, urllib.error.URLError) as exc:
                if time.monotonic() >= deadline:
                    ready_errors.append(f"readiness probe timed out: {exc}")
                    return
            time.sleep(0.01)

    thread = threading.Thread(target=monitor_ready, name="readyz-monitor", daemon=True)
    thread.start()
    try:
        health_url = f"http://127.0.0.1:{metrics_port}/healthz"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise AssertionError(f"runtime exited during startup: {proc.stdout.read()}")
            try:
                status, _ = read_url(health_url)
                if status == 200 and monitor_started.wait(0.05):
                    break
            except (OSError, urllib.error.URLError):
                pass
            time.sleep(0.025)
        else:
            raise AssertionError("runtime HTTP health endpoint did not become ready")

        seqs = expected_sequences()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            sender.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8 * 1024 * 1024)
            # The burst profile exercises out-of-order delivery. In the
            # paced profile, preserve wire order so the runtime's stale-event
            # policy does not turn a timing test into an ordering assertion.
            send_seqs = sorted(seqs) if paced else seqs
            for index, seq in enumerate(send_seqs, start=1):
                sender.sendto(make_packet(seq), ("127.0.0.1", feed_port))
                # Keep the burst reproducible on hosted runners whose UDP
                # receive buffers are capped below the requested size. The
                # paced profile remains slower. Yield between bounded bursts
                # so scheduler delays cannot overflow the loopback receive
                # queue; each burst still exercises UDP ordering and loss.
                if index % 64 == 0:
                    time.sleep(0.005)
                elif paced:
                    time.sleep(0.0001)

        metrics_url = f"http://127.0.0.1:{metrics_port}/metrics"
        wait_metrics(metrics_url, len(seqs))
        latest = wait_archive_events(metrics_url, len(seqs))
        assert not ready_errors, f"/readyz failed during traffic: {ready_errors}"
        assert metric(latest, "md_platform_archive_push_failures_total") == 0, latest
        assert metric(latest, "md_platform_ingest_heartbeat_tail_gaps_total") == 0, latest

        # Allow the archive agent's one-second partial-segment timer to flush before SIGTERM.
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            status, latest = read_url(f"http://127.0.0.1:{metrics_port}/metrics")
            if status == 200 and metric(latest, "md_platform_archive_segments_flushed_total"):
                break
            time.sleep(0.05)
        assert metric(latest, "md_platform_archive_push_failures_total") == 0

        proc.send_signal(signal.SIGTERM)
        output, _ = proc.communicate(timeout=20)
        assert proc.returncode == 0, f"runtime exit={proc.returncode}:\n{output}"
        assert "archival_flushed=true" in output, output
        assert "events unflushed" not in output, output

        if not archive_sink:
            raise AssertionError(
                "baseline runtime has no selectable archive sink; expected the archive "
                "drain assertion to fail on the unavailable S3 transport"
            )
        summary = re.search(
            r"\[TEST_ARCHIVE\] events=(\d+) equity_events=(\d+) "
            r"equity_seq_sum=(\d+) equity_seq_xor=(\d+) gap_notices=(\d+)",
            output,
        )
        assert summary, f"missing in-memory archive summary:\n{output}"
        event_total, equity_total, seq_sum, seq_xor, gap_total = map(int, summary.groups())
        assert event_total == len(seqs) + 1, output
        assert equity_total == len(seqs), output
        assert seq_sum == sum(seqs), output
        expected_xor = 0
        for seq in seqs:
            expected_xor ^= seq
        assert seq_xor == expected_xor, output
        assert gap_total == 1, output
        label = "paced" if paced else "unpaced"
        print(
            f"[PASS runtime-e2e {sanitizer} {label}] packets={len(seqs)} "
            f"archived={event_total} gap_notices={gap_total} exit=0"
        )
    finally:
        monitor_done.set()
        thread.join(timeout=1)
        if proc.poll() is None:
            proc.kill()
            proc.communicate()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--sanitizer", default="none")
    parser.add_argument("--no-test-archive-sink", action="store_true",
                        help="Run against an older baseline runtime lacking the test sink")
    parser.add_argument("--profile", choices=("both", "paced", "unpaced"), default="both")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    profiles = (False, True) if args.profile == "both" else (args.profile == "paced",)
    for paced in profiles:
        run_profile(args.binary.resolve(), root, paced, args.sanitizer,
                    not args.no_test_archive_sink)
    run_replay_profiles(args.binary.resolve())
    return 0


if __name__ == "__main__":
    sys.exit(main())

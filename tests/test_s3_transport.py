from __future__ import annotations

import os
import shlex
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

import boto3
import pytest
from botocore.config import Config
from moto.server import ThreadedMotoServer


@pytest.fixture(scope="session")
def s3_transport_binary(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = Path(__file__).resolve().parents[1]
    output = tmp_path_factory.mktemp("curl-s3") / "test_curl_s3_transport"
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
            str(output),
        ],
        check=True,
    )
    return output


@pytest.fixture(scope="session")
def runtime_binary(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = Path(__file__).resolve().parents[1]
    output = tmp_path_factory.mktemp("curl-s3-runtime") / "md_runtime"
    compiler = os.environ.get("CXX", "c++")
    libraries = shlex.split(
        subprocess.run(["curl-config", "--libs"], check=True, text=True, capture_output=True).stdout
    )
    subprocess.run(
        [
            compiler,
            "-std=c++20",
            "-O2",
            "-Wall",
            "-Wextra",
            "-Werror",
            "-Wshadow",
            "-Wconversion",
            "-Wpedantic",
            f"-I{root / 'cpp/include'}",
            str(root / "cpp/src/md_runtime_main.cpp"),
            *libraries,
            "-o",
            str(output),
        ],
        check=True,
    )
    return output


def _free_port(sock_type: int) -> int:
    with socket.socket(socket.AF_INET, sock_type) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _make_feed_packet(sequence: int) -> bytes:
    itch = bytearray(38)
    itch[0:2] = (36).to_bytes(2, "big")
    itch[2] = ord("A")
    itch[3:5] = (77).to_bytes(2, "big")
    itch[7:13] = (34_201_000_000_000).to_bytes(6, "big")
    itch[13:21] = sequence.to_bytes(8, "big")
    itch[21] = ord("B")
    itch[22:26] = (100).to_bytes(4, "big")
    itch[34:38] = (1_500_000).to_bytes(4, "big")
    return b"NASDAQTEST" + sequence.to_bytes(8, "big") + (1).to_bytes(2, "big") + itch


def _make_execution_feed_packet(sequence: int) -> bytes:
    body = bytearray(31)
    body[0] = ord("E")
    body[1:3] = (77).to_bytes(2, "big")
    body[5:11] = (34_202_000_000_000).to_bytes(6, "big")
    body[11:19] = sequence.to_bytes(8, "big")
    body[19:23] = (10).to_bytes(4, "big")
    body[23:31] = (123456).to_bytes(8, "big")
    return (
        b"NASDAQTEST"
        + (sequence + 1).to_bytes(8, "big")
        + (1).to_bytes(2, "big")
        + (31).to_bytes(2, "big")
        + body
    )


def _make_replace_feed_packet(sequence: int, old_order: int, new_order: int) -> bytes:
    body = bytearray(35)
    body[0] = ord("U")
    body[1:3] = (77).to_bytes(2, "big")
    body[5:11] = (34_201_500_000_000).to_bytes(6, "big")
    body[11:19] = old_order.to_bytes(8, "big")
    body[19:27] = new_order.to_bytes(8, "big")
    body[27:31] = (10).to_bytes(4, "big")
    body[31:35] = (1_510_000).to_bytes(4, "big")
    return (
        b"NASDAQTEST"
        + sequence.to_bytes(8, "big")
        + (1).to_bytes(2, "big")
        + (35).to_bytes(2, "big")
        + body
    )


def _read_metrics(port: int) -> str:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=1) as response:
        return response.read().decode("utf-8")


def test_sigv4_put_is_readable_and_verified_from_local_s3_server(
    s3_transport_binary: Path,
) -> None:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name="us-east-1",
            aws_access_key_id="integration-test-access",
            aws_secret_access_key="integration-test-secret",
            aws_session_token="integration-test-session",
            config=Config(s3={"addressing_style": "path"}),
        )
        bucket = "marketdata-integration"
        key = "segments/replay test/segment-0001.mdseg"
        client.create_bucket(Bucket=bucket)
        result = subprocess.run(
            [str(s3_transport_binary), endpoint, bucket, key],
            capture_output=True,
            text=True,
            env={
                **os.environ,
                "AWS_ACCESS_KEY_ID": "integration-test-access",
                "AWS_SECRET_ACCESS_KEY": "integration-test-secret",
                "AWS_SESSION_TOKEN": "integration-test-session",
            },
        )
        assert result.returncode == 0, result.stderr
        assert "HEAD verification passed" in result.stdout
        stored = client.get_object(Bucket=bucket, Key=key)["Body"].read()
        assert stored == b"market-data-curl-s3-verified-payload-v1"
    finally:
        server.stop()


def test_unreachable_s3_endpoint_is_reported_as_transient(
    s3_transport_binary: Path,
) -> None:
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    result = subprocess.run(
        [
            str(s3_transport_binary),
            f"http://127.0.0.1:{port}",
            "marketdata-integration",
            "failure-probe.mdseg",
        ],
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "AWS_ACCESS_KEY_ID": "integration-test-access",
            "AWS_SECRET_ACCESS_KEY": "integration-test-secret",
        },
    )
    assert result.returncode == 2
    assert "S3 PUT failed" in result.stderr


def test_runtime_archives_a_live_feed_segment_to_s3(
    runtime_binary: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    process: subprocess.Popen[str] | None = None
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        bucket = "marketdata-runtime-test"
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name="us-east-1",
            aws_access_key_id="runtime-test-access",
            aws_secret_access_key="runtime-test-secret",
            aws_session_token="runtime-test-session",
            config=Config(s3={"addressing_style": "path"}),
        )
        client.create_bucket(Bucket=bucket)

        root = Path(__file__).resolve().parents[1]
        config = (root / "cpp/config/venue_equities.conf").read_text(encoding="utf-8")
        config = config.replace("s3_bucket = md-prod-archive", f"s3_bucket = {bucket}")
        config = config.replace("s3_prefix = segments/v1", "s3_prefix = runtime-test")
        config = config.replace("s3_enabled = false", "s3_enabled = true")
        config += f"\ns3_endpoint_url = {endpoint}\n"
        config_path = tmp_path / "runtime-s3.conf"
        config_path.write_text(config, encoding="utf-8")
        metrics_port = _free_port(socket.SOCK_STREAM)
        feed_port = _free_port(socket.SOCK_DGRAM)
        process = subprocess.Popen(
            [
                str(runtime_binary),
                "--config",
                str(config_path),
                "--metrics-port",
                str(metrics_port),
                "--feed-port",
                str(feed_port),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env={
                **os.environ,
                "AWS_ACCESS_KEY_ID": "runtime-test-access",
                "AWS_SECRET_ACCESS_KEY": "runtime-test-secret",
                "AWS_SESSION_TOKEN": "runtime-test-session",
            },
        )

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if process.poll() is not None:
                output, _ = process.communicate()
                raise AssertionError(f"runtime exited at startup: {output}")
            try:
                _read_metrics(metrics_port)
                break
            except (OSError, urllib.error.URLError):
                time.sleep(0.05)
        else:
            raise AssertionError("runtime metrics endpoint did not start")

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            sender.sendto(_make_feed_packet(1000), ("127.0.0.1", feed_port))
            sender.sendto(_make_replace_feed_packet(1001, 1000, 1001), ("127.0.0.1", feed_port))
            sender.sendto(_make_execution_feed_packet(1001), ("127.0.0.1", feed_port))

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            metrics = _read_metrics(metrics_port)
            if 'md_platform_archive_segments_flushed_total{venue_id="1"} 1' in metrics:
                break
            time.sleep(0.05)
        else:
            raise AssertionError(f"runtime did not flush its first archive segment:\n{metrics}")

        process.send_signal(signal.SIGTERM)
        output, _ = process.communicate(timeout=10)
        assert process.returncode == 0, output
        assert "archival_flushed=true" in output, output
        archived = client.list_objects_v2(Bucket=bucket, Prefix="runtime-test/")
        objects = archived.get("Contents", [])
        assert len(objects) == 1, archived
        obj = client.get_object(Bucket=bucket, Key=objects[0]["Key"])
        body = obj["Body"].read()
        assert len(body) == 400
        assert body[:8] == b"MDSEG1\r\n"
        assert body[8:12] == bytes((1, 1, 128, 0))
        assert body[12:16] == b"\x03\x00\x00\x00"

        from marketdata.adapters.cpp_segment_adapter import CppSegmentAdapter
        from marketdata.cli import main as marketdata_main
        from marketdata.ingest import ingest_result
        from marketdata.store import MarketDataStore

        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "runtime-test-access")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "runtime-test-secret")
        monkeypatch.setenv("AWS_SESSION_TOKEN", "runtime-test-session")
        database = tmp_path / "lifecycle.duckdb"
        parquet_dir = tmp_path / "parquet"
        export_dir = tmp_path / "exports"
        # Simulate interruption after event persistence but before aggregation,
        # exports, and the recovery checkpoint are committed.
        with MarketDataStore(database) as store:
            store.init_schema()
            partial = CppSegmentAdapter().fetch(client, bucket, objects[0]["Key"])
            ingest_result(
                store,
                partial,
                parquet_dir=parquet_dir,
                partition=Path(objects[0]["Key"]).name,
            )
        process_args = [
            "--db",
            str(database),
            "--parquet-dir",
            str(parquet_dir),
            "process-s3-segment",
            "--bucket",
            bucket,
            "--key",
            objects[0]["Key"],
            "--endpoint-url",
            endpoint,
            "--session-date",
            "2024-01-03",
            "--export-dir",
            str(export_dir),
        ]
        assert marketdata_main(process_args) == 0
        # Restart/replay is safe: the same segment is recognized by its digest checkpoint.
        assert marketdata_main(
            [
                "--db",
                str(database),
                "--parquet-dir",
                str(parquet_dir),
                "recover-s3-prefix",
                "--bucket",
                bucket,
                "--prefix",
                "runtime-test/",
                "--endpoint-url",
                endpoint,
                "--export-dir",
                str(export_dir),
            ]
        ) == 0
        with MarketDataStore(database) as store:
            store.init_schema()
            event_rows = store.query_pl(
                "SELECT message_type, instrument_id, ingest_ts_ns, payload_hex "
                "FROM marketdata_events ORDER BY event_index"
            )
            bars = store.query_pl(
                "SELECT open, high, low, close, volume, trade_count, vwap, is_partial "
                "FROM prices_daily_aggregated"
            )
            checkpoint = store.get_recovery_checkpoint(objects[0]["Key"])
        assert event_rows.height == 3
        assert event_rows["message_type"].to_list() == [1, 4, 1]
        assert len(bytes.fromhex(event_rows["payload_hex"][1])) == 40
        # The receive timestamp is a wall-clock epoch value. Replay aggregation
        # uses the explicit capture session date supplied to the CLI.
        assert all(int(value) > 1_000_000_000_000_000_000 for value in event_rows["ingest_ts_ns"])
        assert bars.height == 1
        bar = bars.row(0, named=True)
        assert bar["open"] == bar["high"] == bar["low"] == bar["close"] == 151.0
        assert bar["volume"] == 10
        assert bar["trade_count"] == 1
        assert bar["vwap"] == 151.0
        assert checkpoint is not None
        assert checkpoint["events_processed"] == 3
        cache = parquet_dir / "cpp_s3" / "marketdata_events"
        assert (cache / "segment_000000000001.mdseg.parquet").is_file()
        assert (
            parquet_dir
            / "cpp_execution"
            / "prices_daily_aggregated"
            / "historical-backfill.parquet"
        ).is_file()
        assert len(list(export_dir.glob("*.csv"))) == 1
        assert len(list(export_dir.glob("*.jsonl"))) == 1
        assert len(list(export_dir.glob("*.parquet"))) == 1
        processed = client.list_objects_v2(Bucket=bucket, Prefix="processed/")
        assert len(processed.get("Contents", [])) == 3, processed
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.communicate()
        server.stop()

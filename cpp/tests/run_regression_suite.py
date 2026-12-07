#!/usr/bin/env python3
"""Latency & Correctness Regression Suite for the C++20 Market Data Platform.

Compiles and runs all C++20 test suites + runtime binary under -std=c++20 -O3 -Wall -Wextra -Werror,
captures performance baseline numbers, and compares them against regression_baselines.json.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

BASELINE_RE = re.compile(
    r"^\[Baseline (?P<name>[^\]]+)\]\s+sent=(?P<sent>\d+)\s+"
    r"throughput=(?P<tps>\d+)\s+msgs/sec\s+\((?P<ns>[0-9.]+)\s+ns/msg\)$"
)
SOAK_RE = re.compile(
    r"^Load/Soak passed:\s+sent=(?P<sent>\d+)\s+m2m=\d+\s+"
    r"elapsed=[0-9.]+s\s+throughput=(?P<tps>\d+)\s+msgs/sec$"
)


def compile_and_run(
    cxx: str,
    flags: list[str],
    include_dir: Path,
    source: Path,
    out_bin: Path,
    run_binary: bool = True,
) -> str:
    cmd = [cxx, *flags, f"-I{include_dir}", str(source), "-o", str(out_bin)]
    comp = subprocess.run(cmd, capture_output=True, text=True)
    if comp.returncode != 0:
        raise RuntimeError(
            f"Compile failed for {source.name}:\n{comp.stderr or comp.stdout}"
        )
    if not run_binary:
        return ""
    run = subprocess.run([str(out_bin)], capture_output=True, text=True)
    if run.returncode != 0:
        raise RuntimeError(
            f"Test failed for {source.name} (exit {run.returncode}):\n"
            f"{run.stdout}\n{run.stderr}"
        )
    return run.stdout


def parse_metrics(outputs: list[str]) -> dict[str, dict[str, float | int]]:
    metrics: dict[str, dict[str, float | int]] = {}
    for out in outputs:
        for line in out.splitlines():
            line = line.strip()
            m = BASELINE_RE.match(line)
            if m:
                metrics[m.group("name")] = {
                    "sent": int(m.group("sent")),
                    "throughput_msgs_per_sec": int(m.group("tps")),
                    "ns_per_msg": float(m.group("ns")),
                }
                continue
            s = SOAK_RE.match(line)
            if s:
                tps = int(s.group("tps"))
                metrics["Load/Soak"] = {
                    "sent": int(s.group("sent")),
                    "throughput_msgs_per_sec": tps,
                    "ns_per_msg": round(1e9 / tps, 4) if tps > 0 else 0.0,
                }
    return metrics


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run C++20 latency & correctness regression suite."
    )
    parser.add_argument("--cxx", default=os.environ.get("CXX", "c++"), help="C++ compiler")
    parser.add_argument(
        "--baselines",
        type=Path,
        default=Path(__file__).resolve().parent / "regression_baselines.json",
        help="Path to reference baselines JSON",
    )
    parser.add_argument(
        "--tolerance-pct",
        type=float,
        default=None,
        help="Override max allowed latency regression %%",
    )
    parser.add_argument(
        "--update-baselines",
        action="store_true",
        help="Update regression_baselines.json with newly measured values",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[2]
    include_dir = repo_root / "cpp" / "include"
    tests_dir = repo_root / "cpp" / "tests"
    runtime_src = repo_root / "cpp" / "src" / "md_runtime_main.cpp"

    baselines_data = json.loads(args.baselines.read_text(encoding="utf-8"))
    flags: list[str] = baselines_data["compiler_flags"]
    max_reg_pct = (
        args.tolerance_pct
        if args.tolerance_pct is not None
        else float(baselines_data["default_max_regression_pct"])
    )
    ref_benchmarks: dict[str, dict[str, float | int]] = baselines_data["benchmarks"]

    test_files = sorted(tests_dir.glob("test_*.cpp"))
    if not test_files:
        print("ERROR: No test_*.cpp files found", file=sys.stderr)
        return 1

    all_outputs: list[str] = []
    with tempfile.TemporaryDirectory(prefix="md_reg_") as tmpdir:
        tmp_path = Path(tmpdir)
        for idx, test_src in enumerate(test_files, start=1):
            out_bin = tmp_path / test_src.stem
            test_flags = list(flags)
            if test_src.name == "test_hotpath_allocations.cpp" and sys.platform == "linux":
                test_flags.extend(
                    [
                        "-DMD_ALLOCATOR_WRAPPED",
                        "-Wl,--wrap=malloc",
                        "-Wl,--wrap=calloc",
                        "-Wl,--wrap=realloc",
                        "-Wl,--wrap=free",
                    ]
                )
            out = compile_and_run(
                args.cxx, test_flags, include_dir, test_src, out_bin, run_binary=True
            )
            all_outputs.append(out)
            print(f"[PASS {idx:02d}/{len(test_files):02d}] {test_src.name}")

        runtime_bin = tmp_path / "md_runtime"
        compile_and_run(args.cxx, flags, include_dir, runtime_src, runtime_bin, run_binary=False)
        print("[PASS RUNTIME] md_runtime_main.cpp compiled cleanly")
        subprocess.run(
            [sys.executable, str(tests_dir / "test_runtime_e2e.py"), "--binary", str(runtime_bin)],
            check=True,
        )

    measured = parse_metrics(all_outputs)
    if args.update_baselines:
        baselines_data["benchmarks"] = measured
        args.baselines.write_text(json.dumps(baselines_data, indent=2) + "\n", encoding="utf-8")
        print(f"Updated baselines in {args.baselines}")
        return 0

    print("\n=== Performance Regression Comparison ===")
    print(f"Allowed latency regression: +{max_reg_pct:.1f}%")
    print(
        f"{'Benchmark':<18} {'Ref ns/msg':>11} {'Cur ns/msg':>11} "
        f"{'Delta %':>9} {'Cur msgs/s':>13} {'Status':>8}"
    )
    print("-" * 76)

    failed = False
    for name, ref in ref_benchmarks.items():
        if name not in measured:
            print(f"{name:<18} {'MISSING':>11}")
            failed = True
            continue
        cur = measured[name]
        ref_ns = float(ref["ns_per_msg"])
        cur_ns = float(cur["ns_per_msg"])
        cur_tps = int(cur["throughput_msgs_per_sec"])
        delta_pct = ((cur_ns - ref_ns) / ref_ns) * 100.0 if ref_ns > 0 else 0.0
        ok = delta_pct <= max_reg_pct
        if not ok:
            failed = True
        status = "OK" if ok else "REGRESS"
        print(
            f"{name:<18} {ref_ns:11.4f} {cur_ns:11.4f} "
            f"{delta_pct:+8.2f}% {cur_tps:13,d} {status:>8}"
        )

    if failed:
        print("\nERROR: Latency/correctness regression detected!", file=sys.stderr)
        return 1

    print("\nAll correctness suites and latency baselines passed!")
    return 0


if __name__ == "__main__":
    sys.exit(main())

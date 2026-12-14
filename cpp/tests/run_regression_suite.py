#!/usr/bin/env python3
"""Latency & Correctness Regression Suite for the C++20 Market Data Platform.

Compiles and runs all C++20 test suites + runtime binary under -std=c++20 -O3 -Wall -Wextra -Werror,
captures performance baseline numbers, and compares them against regression_baselines.json.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import random
import re
import shlex
import statistics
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
    link_flags: list[str] | None = None,
) -> str:
    cmd = [cxx, *flags, f"-I{include_dir}", str(source), *(link_flags or []), "-o", str(out_bin)]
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


def percentile(values: list[float], pct: float) -> float:
    ordered = sorted(values)
    position = (len(ordered) - 1) * pct
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def median_confidence_interval(
    values: list[float], *, iterations: int = 4000
) -> tuple[float, float]:
    """Deterministic percentile-bootstrap interval for the median."""
    rng = random.Random(0x4D445031 + len(values))
    medians = [statistics.median(rng.choices(values, k=len(values))) for _ in range(iterations)]
    return percentile(medians, 0.025), percentile(medians, 0.975)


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
    parser.add_argument(
        "--warmup-runs", type=int, default=1, help="Unmeasured runs per benchmark"
    )
    parser.add_argument(
        "--benchmark-runs", type=int, default=7, help="Measured process runs per benchmark"
    )
    parser.add_argument(
        "--skip-performance-gate",
        action="store_true",
        help="Report benchmark deltas without failing for host-dependent timing variance",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=Path("build/benchmark-results.json"),
        help="Write samples, statistics, and host metadata to this JSON file",
    )
    args = parser.parse_args()
    if args.warmup_runs < 0 or args.benchmark_runs < 3:
        parser.error("--warmup-runs must be >= 0 and --benchmark-runs must be >= 3")

    repo_root = Path(__file__).resolve().parents[2]
    include_dir = repo_root / "cpp" / "include"
    tests_dir = repo_root / "cpp" / "tests"
    runtime_src = repo_root / "cpp" / "src" / "md_runtime_main.cpp"

    baselines_data = json.loads(args.baselines.read_text(encoding="utf-8"))
    flags: list[str] = baselines_data["compiler_flags"]
    curl_config = subprocess.run(["curl-config", "--libs"], capture_output=True, text=True)
    if curl_config.returncode != 0:
        raise RuntimeError("libcurl development files are required (curl-config --libs failed)")
    curl_link_flags = shlex.split(curl_config.stdout)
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

        benchmark_binaries: dict[str, Path] = {}
        for source_name, benchmark_name in (
            ("test_perf_baselines.cpp", "configured"),
            ("test_load_soak.cpp", "load_soak"),
        ):
            benchmark_bin = tmp_path / f"repeated_{benchmark_name}"
            compile_and_run(
                args.cxx,
                flags,
                include_dir,
                tests_dir / source_name,
                benchmark_bin,
                run_binary=False,
            )
            benchmark_binaries[benchmark_name] = benchmark_bin

        # One configured benchmark executable emits three workload records.
        # The load/soak executable is measured separately for its own distribution.
        for _ in range(args.warmup_runs):
            for binary in benchmark_binaries.values():
                subprocess.run([str(binary)], check=True, capture_output=True, text=True)
        benchmark_samples: dict[str, list[dict[str, float | int]]] = {}
        for _ in range(args.benchmark_runs):
            configured_output = subprocess.run(
                [str(benchmark_binaries["configured"])],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
            for benchmark, values in parse_metrics([configured_output]).items():
                benchmark_samples.setdefault(benchmark, []).append(values)
            soak_output = subprocess.run(
                [str(benchmark_binaries["load_soak"])],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
            soak_values = parse_metrics([soak_output]).get("Load/Soak")
            if soak_values is None:
                raise RuntimeError("Load/soak benchmark did not emit a throughput record")
            benchmark_samples.setdefault("Load/Soak", []).append(soak_values)

        compile_and_run(
            args.cxx,
            flags,
            include_dir,
            runtime_src,
            runtime_bin,
            run_binary=False,
            link_flags=curl_link_flags,
        )
        print("[PASS RUNTIME] md_runtime_main.cpp compiled cleanly")
        subprocess.run(
            [sys.executable, str(tests_dir / "test_runtime_e2e.py"), "--binary", str(runtime_bin)],
            check=True,
        )

    measured: dict[str, dict[str, float | int]] = {}
    summary: dict[str, dict[str, float | int | list[float]]] = {}
    for name, values in benchmark_samples.items():
        ns_samples = [float(sample["ns_per_msg"]) for sample in values]
        median = statistics.median(ns_samples)
        ci_low, ci_high = median_confidence_interval(ns_samples)
        summary[name] = {
            "runs": len(values),
            "median_ns_per_msg": median,
            "p10_ns_per_msg": percentile(ns_samples, 0.10),
            "p90_ns_per_msg": percentile(ns_samples, 0.90),
            "median_ci95_low_ns_per_msg": ci_low,
            "median_ci95_high_ns_per_msg": ci_high,
            "samples_ns_per_msg": ns_samples,
        }
        median_throughput = int(round(1e9 / median)) if median > 0 else 0
        measured[name] = {
            "sent": int(statistics.median(int(sample["sent"]) for sample in values)),
            "throughput_msgs_per_sec": median_throughput,
            "ns_per_msg": median,
        }

    compiler_version = subprocess.run(
        [args.cxx, "--version"], capture_output=True, text=True, check=False
    )
    revision = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    dirty_state = subprocess.run(
        ["git", "status", "--porcelain"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    report = {
        "host": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "processor": platform.processor(),
            "cpu_count": os.cpu_count(),
            "python": sys.version.split()[0],
            "compiler": compiler_version.stdout.splitlines()[0]
            if compiler_version.stdout
            else args.cxx,
            "compiler_flags": flags,
            "git_revision": revision.stdout.strip() if revision.returncode == 0 else "unknown",
            "working_tree_dirty": (
                bool(dirty_state.stdout.strip()) if dirty_state.returncode == 0 else None
            ),
        },
        "method": {
            "warmup_runs": args.warmup_runs,
            "measured_process_runs": args.benchmark_runs,
            "gate_statistic": "median ns/msg",
            "confidence_interval": "deterministic percentile bootstrap, 95%",
        },
        "benchmarks": summary,
    }
    args.json_out.parent.mkdir(parents=True, exist_ok=True)
    args.json_out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Benchmark report: {args.json_out}")
    if args.update_baselines:
        baselines_data["benchmarks"] = measured
        args.baselines.write_text(json.dumps(baselines_data, indent=2) + "\n", encoding="utf-8")
        print(f"Updated baselines in {args.baselines}")
        return 0

    print("\n=== Performance Regression Comparison ===")
    print(f"Allowed latency regression: +{max_reg_pct:.1f}%")
    print(
        f"{'Benchmark':<18} {'Ref ns/msg':>11} {'Median':>11} {'P10–P90':>19} "
        f"{'95% median CI':>22} {'Delta %':>9} {'Status':>8}"
    )
    print("-" * 105)

    failed = False
    for name, ref in ref_benchmarks.items():
        if name not in measured:
            print(f"{name:<18} {'MISSING':>11}")
            failed = True
            continue
        cur = measured[name]
        ref_ns = float(ref["ns_per_msg"])
        cur_ns = float(cur["ns_per_msg"])
        stats = summary[name]
        delta_pct = ((cur_ns - ref_ns) / ref_ns) * 100.0 if ref_ns > 0 else 0.0
        ok = args.skip_performance_gate or delta_pct <= max_reg_pct
        if not ok:
            failed = True
        status = "INFO" if args.skip_performance_gate else ("OK" if ok else "REGRESS")
        print(
            f"{name:<18} {ref_ns:11.4f} {cur_ns:11.4f} "
            f"{stats['p10_ns_per_msg']:.2f}–{stats['p90_ns_per_msg']:.2f} "
            f"[{stats['median_ci95_low_ns_per_msg']:.2f}, "
            f"{stats['median_ci95_high_ns_per_msg']:.2f}] "
            f"{delta_pct:+8.2f}% {status:>8}"
        )

    if failed and not args.skip_performance_gate:
        print("\nERROR: Latency/correctness regression detected!", file=sys.stderr)
        return 1

    print("\nAll correctness suites and latency baselines passed!")
    return 0


if __name__ == "__main__":
    sys.exit(main())

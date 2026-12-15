#!/usr/bin/env python3
"""Compile and run every C++ suite with one selected compiler sanitizer."""

from __future__ import annotations

import argparse
import os
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path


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
    curl_config = subprocess.run(["curl-config", "--libs"], capture_output=True, text=True)
    if curl_config.returncode != 0:
        raise RuntimeError("libcurl development files are required (curl-config --libs failed)")
    curl_link_flags = shlex.split(curl_config.stdout)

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
            if source == runtime:
                compile_cmd = [
                    args.cxx,
                    *compile_flags,
                    f"-I{include}",
                    str(source),
                    *curl_link_flags,
                    "-o",
                    str(binary),
                ]
            subprocess.run(compile_cmd, check=True)
            if source == runtime:
                subprocess.run(
                    [
                        sys.executable,
                        str(root / "cpp" / "tests" / "test_runtime_e2e.py"),
                        "--binary",
                        str(binary),
                        "--sanitizer",
                        args.sanitizer,
                    ],
                    check=True,
                )
                continue
            subprocess.run([str(binary)], check=True)
            print(f"[PASS {args.sanitizer}] {source.name}", flush=True)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except subprocess.CalledProcessError as exc:
        print(f"ERROR: command failed with exit {exc.returncode}: {exc.cmd}", file=sys.stderr)
        raise SystemExit(exc.returncode) from None

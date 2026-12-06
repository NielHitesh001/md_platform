#!/usr/bin/env python3
"""Reproducible release packager for the C++20 Market Data Platform.

Reads version metadata from cpp/include/platform_version.hpp, compiles md_runtime
under -std=c++20 -O3 -Wall -Wextra -Werror, stages headers/docs/binary/MANIFEST.json,
and produces a deterministic .tar.gz release artifact.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

FLAGS = ["-std=c++20", "-O3", "-Wall", "-Wextra", "-Werror"]


def parse_version_header(header_path: Path) -> tuple[str, str, int]:
    text = header_path.read_text(encoding="utf-8")
    lib_m = re.search(r'kLibraryVersion\s*=\s*"([^"]+)"', text)
    con_m = re.search(r'kContractVersion\s*=\s*"([^"]+)"', text)
    wire_m = re.search(r"kCanonicalWireVersion\s*=\s*(\d+)", text)
    if not (lib_m and con_m and wire_m):
        raise RuntimeError(f"Failed to parse version constants from {header_path}")
    return lib_m.group(1), con_m.group(1), int(wire_m.group(1))


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description="Package a versioned C++20 Market Data Platform release.")
    parser.add_argument("--cxx", default=os.environ.get("CXX", "c++"), help="C++ compiler")
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "build" / "release",
        help="Output directory for staged release and tarball",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[2]
    include_dir = repo_root / "cpp" / "include"
    docs_dir = repo_root / "cpp" / "docs"
    runtime_src = repo_root / "cpp" / "src" / "md_runtime_main.cpp"

    lib_ver, contract_ver, wire_ver = parse_version_header(include_dir / "platform_version.hpp")
    pkg_name = f"md_platform-{lib_ver}-contract-v{contract_ver}"
    stage_dir = args.out_dir / pkg_name
    if stage_dir.exists():
        shutil.rmtree(stage_dir)
    (stage_dir / "include").mkdir(parents=True, exist_ok=True)
    (stage_dir / "docs").mkdir(parents=True, exist_ok=True)
    (stage_dir / "bin").mkdir(parents=True, exist_ok=True)

    # 1. Stage headers and documentation
    for hdr in sorted(include_dir.glob("*.hpp")):
        shutil.copy2(hdr, stage_dir / "include" / hdr.name)
    for doc in sorted(docs_dir.glob("*.md")):
        shutil.copy2(doc, stage_dir / "docs" / doc.name)

    # 2. Build md_runtime and verify --version output
    runtime_bin = stage_dir / "bin" / "md_runtime"
    comp = subprocess.run(
        [args.cxx, *FLAGS, f"-I{include_dir}", str(runtime_src), "-o", str(runtime_bin)],
        capture_output=True,
        text=True,
    )
    if comp.returncode != 0:
        print(f"ERROR: Runtime build failed:\n{comp.stderr or comp.stdout}", file=sys.stderr)
        return 1

    ver_run = subprocess.run([str(runtime_bin), "--version"], capture_output=True, text=True)
    if ver_run.returncode != 0 or lib_ver not in ver_run.stdout:
        print(f"ERROR: Version check failed: {ver_run.stdout} {ver_run.stderr}", file=sys.stderr)
        return 1

    # 3. Generate MANIFEST.json with SHA-256 checksums
    files_manifest: dict[str, str] = {}
    for file_path in sorted(stage_dir.rglob("*")):
        if file_path.is_file():
            rel = file_path.relative_to(stage_dir).as_posix()
            files_manifest[rel] = sha256_file(file_path)

    manifest = {
        "package": pkg_name,
        "library_version": lib_ver,
        "contract_version": contract_ver,
        "canonical_wire_version": wire_ver,
        "compiler_flags": FLAGS,
        "runtime_version_output": ver_run.stdout.strip(),
        "files": files_manifest,
    }
    (stage_dir / "MANIFEST.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )

    # 4. Create .tar.gz archive
    tar_path = args.out_dir / f"{pkg_name}.tar.gz"
    with tarfile.open(tar_path, "w:gz") as tar:
        tar.add(stage_dir, arcname=pkg_name)

    print(f"Packaged release: {tar_path}")
    print(f"Runtime version : {ver_run.stdout.strip()}")
    print(f"Files staged    : {len(files_manifest) + 1} (including MANIFEST.json)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

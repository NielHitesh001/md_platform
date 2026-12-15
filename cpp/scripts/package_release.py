#!/usr/bin/env python3
"""Reproducible release packager for the C++20 Market Data Platform.

Reads version metadata from cpp/include/platform_version.hpp, compiles md_runtime
under -std=c++20 -O3 -Wall -Wextra -Werror, stages headers/docs/config/binary/
INSTALL.md/VERSION/MANIFEST/MANIFEST.json, and produces a .tar.gz release artifact.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

FLAGS = [
    "-std=c++20",
    "-O3",
    "-Wall",
    "-Wextra",
    "-Werror",
    "-Wshadow",
    "-Wconversion",
    "-Wpedantic",
]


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


def write_install_readme(path: Path, pkg_name: str, lib_ver: str, contract_ver: str) -> None:
    path.write_text(
        f"""# {pkg_name} Installation & Quick Start

## 1. Extract and Verify Checksums

```bash
tar -xzf {pkg_name}.tar.gz
cd {pkg_name} || exit
shasum -a 256 -c MANIFEST   # macOS / BSD
# sha256sum -c MANIFEST     # Linux
```

## 2. Verify Binary Version

```bash
./bin/md_runtime --version
# Expected: md_runtime {lib_ver} (contract v{contract_ver}, wire v1)
```

## 3. Run with Sample Production Config

```bash
./bin/md_runtime --config config/venue_equities.conf
```

In a second terminal, verify health and metrics:
```bash
curl -fsS http://127.0.0.1:9100/healthz
curl -fsS http://127.0.0.1:9100/readyz
curl -fsS http://127.0.0.1:9100/metrics | head -n 20
```

Stop cleanly with `SIGTERM` (`pkill -TERM -x md_runtime`). See `docs/DEPLOYMENT_RUNTIME.md`
for the full operational runbook.
""",
        encoding="utf-8",
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Package a versioned C++20 Market Data Platform release."
    )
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
    config_dir = repo_root / "cpp" / "config"
    tests_dir = repo_root / "cpp" / "tests"
    runtime_src = repo_root / "cpp" / "src" / "md_runtime_main.cpp"

    lib_ver, contract_ver, wire_ver = parse_version_header(include_dir / "platform_version.hpp")
    curl_config = subprocess.run(["curl-config", "--libs"], capture_output=True, text=True)
    if curl_config.returncode != 0:
        print(
            "ERROR: libcurl development files are required "
            "(curl-config --libs failed)",
            file=sys.stderr,
        )
        return 1
    curl_link_flags = shlex.split(curl_config.stdout)
    pkg_name = f"md_platform-{lib_ver}-contract-v{contract_ver}"
    stage_dir = args.out_dir / pkg_name
    if stage_dir.exists():
        shutil.rmtree(stage_dir)
    (stage_dir / "include").mkdir(parents=True, exist_ok=True)
    (stage_dir / "docs").mkdir(parents=True, exist_ok=True)
    (stage_dir / "config").mkdir(parents=True, exist_ok=True)
    (stage_dir / "tests").mkdir(parents=True, exist_ok=True)
    (stage_dir / "bin").mkdir(parents=True, exist_ok=True)

    # 1. Stage headers, documentation, sample config, VERSION, and INSTALL.md
    for hdr in sorted(include_dir.glob("*.hpp")):
        shutil.copy2(hdr, stage_dir / "include" / hdr.name)
    for doc in sorted(docs_dir.glob("*.md")):
        shutil.copy2(doc, stage_dir / "docs" / doc.name)
    changelog = repo_root / "CHANGELOG.md"
    if changelog.exists():
        shutil.copy2(changelog, stage_dir / "docs" / "CHANGELOG.md")
    if config_dir.exists():
        for cfg_file in sorted(config_dir.glob("*.conf")):
            shutil.copy2(cfg_file, stage_dir / "config" / cfg_file.name)
    shutil.copy2(
        tests_dir / "regression_baselines.json",
        stage_dir / "tests" / "regression_baselines.json",
    )

    (stage_dir / "VERSION").write_text(
        f"package={pkg_name}\n"
        f"library_version={lib_ver}\n"
        f"contract_version={contract_ver}\n"
        f"canonical_wire_version={wire_ver}\n"
        f"compiler_flags={' '.join(FLAGS)}\n",
        encoding="utf-8",
    )
    write_install_readme(stage_dir / "INSTALL.md", pkg_name, lib_ver, contract_ver)

    # 2. Build md_runtime in Release mode and verify --version output
    runtime_bin = stage_dir / "bin" / "md_runtime"
    comp = subprocess.run(
        [
            args.cxx,
            *FLAGS,
            f"-I{include_dir}",
            str(runtime_src),
            *curl_link_flags,
            "-o",
            str(runtime_bin),
        ],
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

    # 3. Generate MANIFEST (sha256sum-compatible) and MANIFEST.json
    files_manifest: dict[str, str] = {}
    for file_path in sorted(stage_dir.rglob("*")):
        if file_path.is_file():
            rel = file_path.relative_to(stage_dir).as_posix()
            files_manifest[rel] = sha256_file(file_path)

    manifest_lines = [f"{digest}  {rel}" for rel, digest in files_manifest.items()]
    (stage_dir / "MANIFEST").write_text("\n".join(manifest_lines) + "\n", encoding="utf-8")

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

    # 4. Create deterministic .tar.gz archive (sorted entries, normalized mtime/uid/gid)
    tar_path = args.out_dir / f"{pkg_name}.tar.gz"

    def _reset_tarinfo(ti: tarfile.TarInfo) -> tarfile.TarInfo:
        ti.uid = 0
        ti.gid = 0
        ti.uname = "root"
        ti.gname = "root"
        ti.mtime = 0
        return ti

    with (
        tar_path.open("wb") as raw_archive,
        gzip.GzipFile(filename="", mode="wb", fileobj=raw_archive, mtime=0) as compressed,
        tarfile.open(fileobj=compressed, mode="w") as tar,
    ):
        for item in sorted(stage_dir.rglob("*")):
            arcname = f"{pkg_name}/{item.relative_to(stage_dir).as_posix()}"
            tar.add(item, arcname=arcname, recursive=False, filter=_reset_tarinfo)

    print(f"Packaged release: {tar_path}")
    print(f"Runtime version : {ver_run.stdout.strip()}")
    print(f"Files staged    : {len(files_manifest) + 2} (including MANIFEST & MANIFEST.json)")
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Run ShellCheck on fenced Bash examples in repository Markdown files."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BLOCK = re.compile(r"^[ \t]*```bash[ \t]*\n(.*?)^[ \t]*```[ \t]*$", re.MULTILINE | re.DOTALL)
SKIP_DIRS = {".git", ".venv", "build", "node_modules"}


def main() -> int:
    checked = 0
    failed = False
    for path in sorted(ROOT.rglob("*.md")):
        if any(part in SKIP_DIRS for part in path.relative_to(ROOT).parts):
            continue
        content = path.read_text(encoding="utf-8")
        for block_number, match in enumerate(BLOCK.finditer(content), start=1):
            checked += 1
            lines = match.group(1).splitlines()
            script = "\n".join(line[3:] if line.startswith("   ") else line for line in lines)
            result = subprocess.run(
                ["shellcheck", "--shell=bash", "-"],
                input=script,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
            )
            if result.returncode:
                failed = True
                print(f"{path.relative_to(ROOT)} Bash block {block_number}:\n{result.stdout}")
    if failed:
        return 1
    print(f"ShellCheck passed for {checked} fenced Bash blocks")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

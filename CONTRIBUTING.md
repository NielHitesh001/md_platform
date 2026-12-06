# Contributing

## Requirements

- C++20 compiler (Clang or GCC)
- Python 3.12 and uv

## Build and verification

From the repository root:

```bash
mkdir -p build
c++ -std=c++20 -O3 -Wall -Wextra -Werror -Wshadow -Wconversion -Wpedantic -Icpp/include cpp/src/md_runtime_main.cpp -o build/md_runtime
python3 cpp/tests/run_regression_suite.py
uv sync --python 3.12 --extra dev
uv run pytest -v
uv run ruff check .
```

Sanitizer runs require a compiler and operating system that support the selected sanitizer:

```bash
python3 cpp/tests/run_sanitizers.py address
python3 cpp/tests/run_sanitizers.py undefined
python3 cpp/tests/run_sanitizers.py thread
```

Please add regression coverage for behavior changes, keep the public v1.0 contract and wire v1 stable, and document any necessary contract change in `cpp/docs/INTERFACE_CONTRACTS.md` with an ADR.

# Current Runtime Drill Procedure

This procedure qualifies the checked-out build only. It does not turn the historical report into current evidence.

1. Build with the strict flags shown in `README.md`, then run `--version` and `--oneshot --metrics`.
2. Start the runtime with `cpp/config/venue_equities.conf`, an available UDP port, and an available HTTP port. Confirm the startup banner reports that TCP exchange replay is not live and that archival transport is unavailable.
3. Send valid MoldUDP64/ITCH data over UDP, query `/healthz`, `/readyz`, and `/metrics`, and send SIGTERM.
4. If any archival event was queued, expect shutdown exit code 5 and `archival_flushed=false`; the bundled transport rejects uploads. Do not report archival success.
5. Record the exact commit, host, compiler, commands, exit codes, and output. Keep secrets and machine-specific paths out of committed logs.

Run the automated runtime integration in `python3 cpp/tests/run_sanitizers.py thread`; it drives UDP/HTTP, requests shutdown, and asserts the current archival failure result.

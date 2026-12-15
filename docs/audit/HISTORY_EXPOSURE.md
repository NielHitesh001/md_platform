# Git History Exposure

## Finding

The required history scan of the root `logs/` path returned no commits and no local-path matches. Scanning the nested `docs/audit/logs/` path identified commit `a906779` (`docs: correct runtime claims and record audit`).

The nested-log patch search matched a workstation path twice in `docs/audit/logs/final/python_pytest.log` (the pytest platform line and rootdir line). Commit `a906779` added that path and also included a temporary audit checkout path in baseline logs. This exposed local filesystem layout and a username-like folder component, not an API key or credential. Commit `03118f6` scrubs the tracked log contents. A second history scan found local temporary path references in commit `cb85ee9` (historical drill directory) and a generic capture-file example in `bd3382d` (runbook). Both current files now use relative paths.

Additional `git log --all --oneline -S...` searches for the audit checkout, drill directory, and sample capture references identified `a906779`, `cb85ee9`, and `bd3382d`, respectively. The literal local path strings are intentionally omitted here so the report does not repeat them.

The current version of that tracked log replaces the workstation prefix with the repository-relative `.` path. `.gitignore` now ignores `logs/` directories (in addition to the existing `build/` rule) so new root or nested log directories are ignored. Existing tracked audit logs remain tracked.

## History Status and Maintainer Decision

No commit history has been rewritten.

## Decision (2026-12-15)

Leave the shared history unchanged. The finding is limited to workstation path and username context; the current tracked files are scrubbed, and the original history scan found no credentials. The username is already public through the repository owner identity. Because the repository is public, rewriting cannot retract copies already fetched, while a coordinated rewrite would invalidate existing clones and references. Revisit this decision if a credential or more sensitive personal information is found, or if a policy requires removing all historical path references.

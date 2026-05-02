# Changelog

All notable changes to `mcp-ssh-live` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Planned

- PyPI publication (`pipx install mcp-ssh-live`).
- GitHub Actions CI: pytest matrix on Python 3.10/3.11/3.12/3.13 + dockerized sshd integration job.
- Dockerized sshd fixture for pytest (replacing the current `docker_sshd` stub in `tests/conftest.py`).
- Zed native extension wrapper in a separate repo (`zed-ssh-live-extension`).

---

## [0.1.0] — 2026-04-18

First publicly usable release. All 14 MCP tools are wired up and acceptance-tested end-to-end against a live Ubuntu 24.04 sshd.

### Added

#### Phase 1 — Skeleton + `ssh_exec`

- `mcp-ssh-live` CLI entrypoint (typer-based, single-command shape so flags sit directly on the binary without a `serve` subcommand).
- `SSHConnection` wrapper around `paramiko.SSHClient` with persistent transport, `known_hosts` enforcement by default, optional `--insecure-auto-add` for TOFU.
- `ConnectionPool` keyed by host alias; lazy connect on first use.
- `ssh_exec(command, host?, timeout_ms?, cwd?, env?)` — synchronous one-shot with wall-clock timeout that escalates SIGTERM → 5 s grace → SIGKILL via the PID-capture trick (paramiko's `channel.send_signal` is unreliable on OpenSSH).
- PID-capture wrapper `build_pid_wrapper` — `bash -c 'echo PID=$$ && exec bash -c "<cmd>"'` — two-level bash wrapping so compound shell constructs (`&&`, `;`, `|`, subshells, heredocs) survive the outer `exec`.
- Structured-error response shape: connection / config / timeout failures fold into `{ok: false, error: {kind, message}}` instead of raising through FastMCP.
- `pyproject.toml` (hatchling), `LICENSE` (MIT), unit tests under `tests/`.
- Manual stdio smoke script (`tests/manual_stdio_smoke.py`) that drives the server via NDJSON JSON-RPC like a real MCP client.

#### Phase 2 — Jobs + streaming tail

- `utils/ringbuf.py` — `RingBuffer` + `RingBufferView` with monotonic `LineCounter` shared across a job's stdout/stderr, condvar-backed `wait_for_lines`, `is_truncated_since` for buffer-eviction reporting.
- `job.py` — `Job` / `JobLine` / `JobSnapshot` / `JobStatus`, three daemon reader threads per job (stdout, stderr, exit-watcher), UTF-8 decode with `errors="replace"`, partial-line flushing on EOF, CRLF normalization for pty-allocated channels, 1 MiB force-flush cap on unbounded lines.
- `job_manager.py` — `JobManager` singleton with RLock-protected registry, `allocate_id` → `register_new` two-phase protocol to avoid "exit before indexing" race, `max_jobs_per_host` capacity enforcement, finished-job reaper thread.
- `ssh_spawn(command, host?, pty?, label?, cwd?, env?)` — returns `job_id` in <100 ms after `exec_command` handoff.
- `ssh_tail(job_id, since_line_no, wait_ms, max_lines, stream)` — blocking snapshot with `stream="stdout" | "stderr" | "both"`. Merged-stream path pulls each buffer independently and sorts by `line_no` so interleaved output appears in true temporal order.
- `ssh_list_jobs(host?, include_finished?)` — metadata only (no output lines, to keep payload bounded).
- `ssh_remove_job(job_id, force?)` — idempotent; running jobs require `force=true`.

#### Phase 3 — Signals + stdin

- `ssh_signal(job_id, signal, wait_ms?, use_channel?, use_pid_fallback?)` — two-path delivery: paramiko `channel.send_signal` first (usually ignored by OpenSSH sshd), then `kill -<SIG> <pid>` fallback on a fresh exec channel on the same transport. Response exposes `sent_via_channel` / `sent_via_pid` so operators can see which path worked.
- Signal-name normalization: `TERM` / `SIGTERM` / `KILL` / `15` / `9` / etc. all accepted, case-insensitive, with or without `SIG` prefix. Full whitelist: TERM, KILL, INT, HUP, QUIT, USR1, USR2, STOP, CONT, ABRT, PIPE, ALRM.
- `ssh_send_stdin(job_id, data, newline?, close_stdin?)` — UTF-8 encode, optional `\n` append, optional `shutdown_write()` to signal EOF. Payload cap 64 KiB per call. Payload contents **never logged** — only the byte count.
- `Job.mark_killed(signal_name)` — records the kill intent and appends a synthetic stderr marker so `ssh_tail` pollers see a clear exit reason.

#### Phase 4 — SFTP + multi-host

- `tools/sftp_tool.py` — `ssh_upload(local_path, remote_path, host?, mode?, max_bytes?)` and `ssh_download(remote_path, local_path, host?, max_bytes?)`.
- Upload: atomic `.partial` + `posix_rename` so a failed transfer never leaves a half-written file at the target path. Auto-`mkdir -p` of remote parent directories. scp-style: when `remote_path` is an existing directory, the local filename is appended. Optional `mode` applied via SFTP `chmod` after transfer.
- Download: atomic `.partial` + `os.replace`. Remote size pre-flight check via `sftp.stat`; cap also enforced streaming-side so a lying server can't overrun the local disk.
- Incremental sha256 on both sides; default max 100 MiB per call, hard ceiling 1 GiB.
- 64 KiB chunks with `set_pipelined(True)` — significantly faster on high-latency links, minimal memory overhead.
- `SSHConnection.open_sftp()` helper with consistent error surface (`SSHConnectError` instead of bare `paramiko.SSHException`).
- `tools/hosts_tool.py` — `ssh_list_hosts()` enumerates every configured target with alias / host / port / user / auth type (`password_env` / `key` / `agent`) / `connected` / `active_jobs` / `is_default`. **Never returns passwords** — only env-var *names* and key file *paths*.

#### Phase 5 — Robustness

- `SSHConnection.connect_with_retries(retries?, delay_sec?)` — configurable retries on `SSHConnectError`, fixed delay between attempts (no exponential backoff — optimizes for "server just rebooted"). Non-SSH errors propagate immediately. Called from `_ensure_client` so every tool path gets auto-reconnect for free.
- `ConnectionPool` forwards `reconnect_retries` / `reconnect_delay_sec` from `AppConfig.limits` into each lazily-constructed `SSHConnection`.
- `JobManager.close_all` — graceful shutdown path that sends SIGTERM to every live remote pid on the shared transport, waits up to 5 s for each to exit, then SIGKILLs stragglers, all before tearing down local state. `JobManager.attach_pool` wires the manager to the `ConnectionPool` at `build_server` time so the kill exec channel can be opened without a circular import.
- Opt-in disk log mirror via `--log-dir PATH`: each `ssh_spawn`-created job writes its stdout / stderr to `<log_dir>/<job_id>.log` in the `<iso_ts UTC> <stream> <text>\n` line format, in addition to the in-memory ring buffer. Degrades silently to in-memory-only on a broken log dir (permissions / not-a-dir / disk full) with a single WARNING — never kills a job.
- `Job._log_lock` guards writes so concurrent stdout / stderr reader threads produce whole lines, not mangled interleavings.
- 15 new unit tests for Phase 5 behaviour (retry accounting, mirror shape, concurrent-write invariants, graceful degradation on broken log dir, idempotent close).

#### Tooling / docs

- `.zed/settings.json.example` template — per-project Zed context-server registration with every tool pre-approved in `always_allowed_tools`.
- `docs/CONFIG.md` — complete CLI flag + TOML config reference.
- `docs/USAGE.md` — real-world examples per tool + the canonical polling loop.
- `docs/TROUBLESHOOTING.md` — common failure modes with fixes.
- `docs/DEVELOPMENT.md` — the original dev-facing quickstart.

### Testing

- **68 unit tests** under `tests/test_exec.py` + `tests/test_phase5.py`, all green on Python 3.13.
- **Three manual smoke scripts** against a real Ubuntu 24.04 sshd:
  - `tests/manual_stdio_smoke.py` — NDJSON MCP client handshake + tools/list + optional round-trip `ssh_exec`.
  - `tests/manual_streaming_smoke.py` — 5 scenarios (counter / stderr-interleave / TERM signal / list / stdin) + optional `--log-dir` verification.
  - `tests/manual_sftp_smoke.py` — 8 scenarios (small text / 1 MiB binary / chmod / mkdir-p / dir-target / too-large rejection / not-found / list-hosts secret-leak check).
- All smoke scripts run ASCII-only output to survive Windows cp1251 consoles.

### Fixed

- **Bash wrapper parameter expansion bug** discovered during Phase 3 stdin testing: the outer `bash -c` was performing `$var` / `` `cmd` `` expansion on the inner `bash -c "<cmd>"` string before the inner shell saw it, turning `read a; echo $a` into `read a; echo ` (empty). Fix: escape `$` → `\$` and `` ` `` → `` \` `` in addition to `\` and `"` before embedding the user command in the inner double-quoted string. Added two regression tests (`test_dollar_in_command_is_escaped`, `test_backtick_in_command_is_escaped`).

### Known limitations

- `ssh_signal` targets the captured PID (the inner bash that runs the user command). Background children of that bash are not in the same process group unless the user explicitly wraps with `setsid` — native process-group killing is not currently exposed.
- `ssh_tail(stream="both")` wake-up uses slice-based alternation between the stdout and stderr condvars (up to 100 ms extra wake-up latency). A shared condvar would be tighter but requires `RingBuffer` refactor — deferred to v0.2 if demand materializes.
- FastMCP 3.x's `serverInfo.version` in the `initialize` response reports the FastMCP version, not the `mcp-ssh-live` package version. Cosmetic; the correct version is in `--version` output and `__version__`.
- Windows remote targets are untested. Every scenario runs against Linux / macOS sshd. Windows server support is a v1.x stretch goal.

### Dependencies

- `fastmcp>=2.0` (3.2.4 current at release).
- `paramiko>=3.4` (4.0.0 current at release).
- `typer>=0.12` (0.24.1 current at release).
- Python 3.10+; tested on 3.13.

### Contributors

- Initial design, implementation, and testing: built as infrastructure for the TronVanity ECDSA-signature-analysis project.

---

## Versioning notes

- **Pre-1.0 (`0.x`)**: MCP tool signatures are **unstable**. Breaking changes may land in any minor release (`0.1` → `0.2`). Patch releases (`0.1.0` → `0.1.1`) are bug-fixes only.
- **Post-1.0**: standard SemVer. Tool signatures, CLI flags, and TOML keys are stable; breaking changes require a major version bump.

The tool-contract docstrings in `src/mcp_ssh_live/tools/*.py` are the source of truth for each tool's shape. When a signature changes, `SPEC.md` is updated first, then the implementation, then this changelog.

---

[Unreleased]: https://github.com/pmboxbiz/mcp-ssh-live/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/pmboxbiz/mcp-ssh-live/releases/tag/v0.1.0
# mcp-ssh-live — TODO

> Live tracker of implementation progress. Check off items as they land.
> For the "why" and "how" of each item, see `SPEC.md`.
> For dev session onboarding, see `PROMPT.md`.

---

## Phase 0 — Spec & planning ✅

- [x] Write `SPEC.md` (full technical specification)
- [x] Write `README.md` (project overview + dev quickstart)
- [x] Write `PROMPT.md` (new dev session bootstrap prompt)
- [x] Write `TODO.md` (this file)

---

## Open questions — resolve before Phase 1

- [ ] Confirm `job_id` format: 6-char uuid4 prefix (default in spec)
- [ ] Confirm `fastmcp>=0.9,<1.0` is the right pin
- [ ] Confirm threading (not asyncio) for v1
- [ ] Confirm finished-job disk logs are off-by-default (opt-in via `--log-dir`)
- [ ] Confirm Zed extension lives in a separate repo (not in this tree)
- [ ] Confirm license = MIT
- [ ] Pick the canonical GitHub org/user and repo name
- [ ] Reserve PyPI name `mcp-ssh-live`

---

## Phase 1 — Skeleton + `ssh_exec` MVP  (est. 1 h)

**Goal:** installable package, stdio MCP handshake works, one round-trip tool.

### Scaffolding

- [ ] Create `pyproject.toml` (hatchling, deps: fastmcp, paramiko, typer)
- [ ] Create `src/mcp_ssh_live/__init__.py`
- [ ] Create `src/mcp_ssh_live/__main__.py` — CLI entry, starts FastMCP
- [ ] Create `src/mcp_ssh_live/server.py` — FastMCP app, tool registry
- [ ] Create `src/mcp_ssh_live/config.py` — CLI args + TOML loading
- [ ] Create `src/mcp_ssh_live/connection.py` — `SSHConnection` class
- [ ] Create `tests/conftest.py` — docker-sshd fixture stub
- [ ] `pipx install -e .` works locally
- [ ] `python -m mcp_ssh_live --help` prints usage

### CLI / config

- [ ] Single-host `--host/--port/--user/--password-env/--key` flags
- [ ] Multi-host `--host alias=addr` repeatable flag
- [ ] `--config /path/to/config.toml` optional
- [ ] Env var precedence: CLI > env > TOML > defaults

### `SSHConnection`

- [ ] `.connect()` — paramiko SSHClient, key or password auth
- [ ] `.exec(cmd, timeout_ms, cwd, env)` — returns `(stdout, stderr, rc, duration_ms)`
- [ ] Timeout → SIGTERM → 5s grace → SIGKILL
- [ ] `known_hosts` enforcement (default) + `--insecure-auto-add` flag

### `ssh_exec` tool

- [ ] FastMCP `@tool` decorator, full JSON schema per `SPEC.md` §"1. `ssh_exec`"
- [ ] Truncation flag when output > `max_inline_chars`
- [ ] Error handling: connection failure → structured error response
- [ ] Logging to stderr (not stdout — would corrupt MCP stream)

### Acceptance

- [ ] Manual: register in Claude Desktop config, send `ssh_exec("hostname")`, see output in chat
- [ ] Automated: `pytest tests/test_exec.py` green

---

## Phase 2 — Jobs + streaming tail  (est. 2 h)

**Goal:** LLM can watch long-running commands live.

### Data model

- [ ] `src/mcp_ssh_live/job.py` — `Job`, `JobLine` dataclasses
- [ ] `src/mcp_ssh_live/utils/ringbuf.py` — line-numbered deque wrapper
- [ ] Line numbering monotonic per job (never reused even after eviction)
- [ ] `Job.append_line(stream, text)` — thread-safe, notifies condvar
- [ ] `Job.lines_since(line_no, stream='both', max_lines)` — snapshot reader

### JobManager

- [ ] `src/mcp_ssh_live/job_manager.py` — singleton, RLock-protected dict
- [ ] `.create(host, cmd, label, pty, cwd, env)` → `Job`
- [ ] `.get(job_id)` → `Job` or raise
- [ ] `.list(host_filter, include_finished)` → list
- [ ] `.remove(job_id, force)` — cleanup channel, stop threads
- [ ] Finished-job reaper thread — removes after `reap_finished_after_sec`

### Reader threads

- [ ] stdout reader: `channel.recv()` loop, UTF-8 decode errors='replace'
- [ ] stderr reader: `channel.recv_stderr()` loop, same
- [ ] Partial-line buffering (don't emit a line until `\n` seen, except on EOF)
- [ ] Exit detection: `channel.exit_status_ready()` → store `exit_status`,
      set `done_event`, flush any remaining partial line
- [ ] Thread names include job_id for debugging

### Tools

- [ ] `ssh_spawn` — returns `job_id` in <100ms after exec succeeds
- [ ] `ssh_tail` — optional `wait_ms` blocking on condvar
- [ ] `ssh_list_jobs` — per `SPEC.md` §"6. `ssh_list_jobs`"
- [ ] `ssh_remove_job` — per spec, refuses running jobs unless `force=True`

### Edge cases

- [ ] `ssh_tail` with `since_line_no` older than ring buffer → `buffer_truncated=True`
- [ ] Job finished before `tail` called → returns all lines + `still_running=False`
- [ ] Empty buffer + `wait_ms=0` → returns empty list immediately
- [ ] Concurrent `tail` from multiple callers on same job — each independent

### Acceptance

- [ ] Manual: spawn `python -u -c "import time; [print(i) or time.sleep(1) for i in range(30)]"`,
      poll tail 3× with `wait_ms=5000`, see lines arrive 5-at-a-time
- [ ] `pytest tests/test_spawn_tail.py` green
- [ ] Line ordering preserved across 1000-line burst
- [ ] No deadlock when 10 concurrent jobs each tailed by 2 pollers

---

## Phase 3 — Signals + stdin  (est. 1 h)

**Goal:** kill runaway jobs, feed sudo passwords.

### PID capture

- [ ] `src/mcp_ssh_live/utils/signals.py` — wrapper builder
- [ ] `ssh_spawn` wraps `cmd` as `exec bash -c "echo PID=$$; exec <cmd>"`
- [ ] Reader thread parses first stdout line, sets `job.pid`
- [ ] First line stripped from user-visible buffer (it's bookkeeping)
- [ ] Fallback if user passes `--no-pid-capture` flag

### `ssh_signal`

- [ ] Try `channel.send_signal(sig)` first (works on modern OpenSSH with config)
- [ ] Fallback: new short exec `kill -SIGNAL <pid>` on same connection
- [ ] Handle signal name → number mapping (`TERM`, `KILL`, `INT`, `HUP`, `QUIT`, `USR1`, `USR2`)
- [ ] Return `exit_status` if job died quickly (wait up to 500ms), else `null`

### `ssh_send_stdin`

- [ ] Write to `channel.send()` (or via `channel.makefile_stdin` helper)
- [ ] `newline=True` appends `\n`
- [ ] Error if channel closed

### PTY mode

- [ ] `ssh_spawn(pty=True)` → `channel.get_pty()` before `exec_command`
- [ ] Document in README: needed for `sudo`, `passwd`, most REPLs, line-buffered output

### Acceptance

- [ ] Manual: spawn `sleep 300`, `ssh_signal("KILL")`, verify exit_status in {-9, 137}
- [ ] Manual: spawn `sudo -S -p '' whoami`, `ssh_send_stdin("wrongpass")`, see auth fail line
- [ ] `pytest tests/test_signal.py` green
- [ ] `pytest tests/test_stdin.py` green

---

## Phase 4 — SFTP + multi-host  (est. 1 h)

**Goal:** upload/download files; manage jobs across several servers.

### SFTP

- [ ] `ssh_upload(local, remote, mode)` — paramiko SFTPClient
- [ ] `ssh_download(remote, local, max_bytes)` — enforce size limit
- [ ] sha256 both ways for integrity reporting
- [ ] Auto mkdir -p for parent directory on upload
- [ ] Preserve mtime optionally

### ConnectionPool

- [ ] `src/mcp_ssh_live/connection.py` — `ConnectionPool` class
- [ ] Lazy connect: first use of a host triggers connection
- [ ] Cached `(host, user, port)` → `SSHConnection`
- [ ] `.close_host(host)` + `.close_all()`
- [ ] All tools accept optional `host` param; resolves alias → full config

### Config

- [ ] TOML parsing via stdlib `tomllib` (3.11+) with `tomli` fallback for 3.10
- [ ] `~/.config/mcp-ssh-live/config.toml` default search path
- [ ] `--config /path` override
- [ ] Validation: warn on missing/unreadable keys, weak perms (0644+)

### `ssh_list_hosts`

- [ ] Per `SPEC.md` §"9. `ssh_list_hosts`"
- [ ] `connected` = has live transport
- [ ] `active_jobs` count from JobManager

### Acceptance

- [ ] Manual: upload `/tmp/test.bin` (1 MB random), read it back via `ssh_download`, compare sha256
- [ ] Manual: 2-host config, spawn job on each, `ssh_list_jobs` shows both
- [ ] `pytest tests/test_sftp.py` green
- [ ] `pytest tests/test_multihost.py` green

---

## Phase 5 — Robustness & reconnect  (est. 1 h)

**Goal:** survive network hiccups, graceful shutdown, buffer discipline.

### Reconnect

- [ ] Detect transport failure in reader threads (EOFError, socket.error)
- [ ] Mark affected jobs: `exit_status=-1`, stderr line `[mcp-ssh-live: connection lost]`, `done_event.set()`
- [ ] Next `ssh_exec`/`ssh_spawn` for that host → transparent reconnect
- [ ] Configurable retry: `--reconnect-retries 3 --reconnect-delay 2`
- [ ] Don't retry indefinitely — return structured error after N tries

### Graceful shutdown

- [ ] SIGTERM handler on the MCP server process
- [ ] SIGTERM all running jobs → 5s grace → SIGKILL
- [ ] Close all SFTP + SSH transports cleanly
- [ ] Flush any buffered log-to-disk

### Resource caps

- [ ] `max_jobs_per_host` — `ssh_spawn` returns error `too_many_jobs`
- [ ] `max_inline_chars` for `ssh_exec` — truncation flag in response
- [ ] Buffer eviction already in Phase 2, verify `buffer_truncated` flag actually fires

### Logging

- [ ] Optional `--log-dir` mirrors each job's stdout/stderr to `<dir>/<job_id>.log`
- [ ] Rotate: keep last N logs (configurable, default 100)
- [ ] Log format: `<ts_iso> <stream> <text>\n`
- [ ] Server's own logs to stderr (never stdout)

### Acceptance

- [ ] Manual: `iptables -A INPUT -p tcp --dport 22 -j DROP` on remote →
      running jobs marked crashed within 30s → remove rule → new jobs work
- [ ] Manual: `kill -TERM <mcp-ssh-live-pid>` with 3 running jobs → all jobs die cleanly on remote
- [ ] `pytest tests/test_reconnect.py` green
- [ ] `pytest tests/test_shutdown.py` green
- [ ] Full suite: `pytest -v` green on 3.10, 3.11, 3.12

---

## Phase 6 — Polish & publish  (est. 1 h)

**Goal:** something a stranger can install and use in 5 minutes.

### Docs

- [ ] Rewrite `README.md` for end users (install / configure / use)
- [ ] Move dev-oriented content to `docs/DEVELOPMENT.md`
- [ ] `docs/USAGE.md` with real examples for each tool
- [ ] `docs/TROUBLESHOOTING.md`:
  - Line buffering (→ `pty=True` or `PYTHONUNBUFFERED=1` or `stdbuf`)
  - OpenSSH not honoring `send_signal` (→ we use PID fallback, ensure wrapper on)
  - `known_hosts` errors
  - SFTP permission errors
- [ ] `docs/CONFIG.md` — full TOML reference
- [ ] `CHANGELOG.md` starting at v0.1.0
- [ ] Badges on README: PyPI version, Python versions, CI status

### MCP-client examples

- [ ] Claude Desktop config snippet (macOS + Windows paths)
- [ ] Cursor config snippet
- [ ] Zed `settings.json` snippet
- [ ] Claude Code `claude mcp add` command

### CI

- [ ] GitHub Actions: `pytest` on 3.10/3.11/3.12
- [ ] Docker integration test job (spins up `linuxserver/openssh-server`)
- [ ] `ruff check` + `black --check` lint job
- [ ] Release job: tag push → build → publish to PyPI

### Publish

- [ ] Tag `v0.1.0`, push release
- [ ] `hatch build && hatch publish`
- [ ] Smoke test: `pipx install mcp-ssh-live` on a clean VM
- [ ] Announce in:
  - [ ] Zed Discord `#extensions` channel
  - [ ] `punkpeye/awesome-mcp-servers` PR
  - [ ] r/LocalLLaMA if/when relevant
  - [ ] Relevant HN post (optional)

### Acceptance

- [ ] Fresh VM: `pipx install mcp-ssh-live` → add to Claude Desktop config →
      restart Claude → spawn + tail a `seq 20` loop → works
- [ ] Public `github.com/<org>/mcp-ssh-live` repo has green CI badge
- [ ] PyPI page renders readme correctly
- [ ] Someone other than the author has successfully used it

---

## Post-v1 — stretch goals (no time estimate)

### Zed native extension

- [ ] Create separate repo `zed-ssh-live-extension` (Rust + WASM wrapper)
- [ ] Follow `zed-extensions/postgres-context-server` template
- [ ] `extension.toml` with `[context_servers.ssh-live]`
- [ ] `context_server_command` returns `pipx run mcp-ssh-live ...`
- [ ] Handle `settings.json` host config from Zed
- [ ] PR to `zed-industries/extensions`

### v2 ideas

- [ ] `asyncssh` backend — single event loop instead of N threads
- [ ] `tmux new-session -d` auto-wrap so jobs survive MCP server restart
- [ ] Session recording & replay (`asciinema`-style)
- [ ] Bastion / ProxyJump support
- [ ] Web UI for humans — `mcp-ssh-live --web 7681` dashboard of live jobs
- [ ] Kerberos / GSSAPI auth
- [ ] Agent forwarding for chained ssh
- [ ] Connection multiplexing over a single `paramiko.Transport` when host matches
      (already the case per-host, but consider pooling when many transient execs)
- [ ] Port forwarding tools (`ssh_tunnel_open`/`close`)

### v2+ research

- [ ] Can we expose a "job stream" as an MCP *resource* that the client
      subscribes to, instead of polling `ssh_tail`?  (Spec currently doesn't
      support server-initiated streaming — watch for protocol changes.)
- [ ] Integration with Zed's ACP agents so an agent built on top of us can
      delegate long-running remote work natively

---

## Deferred / explicit non-goals

- ❌ Full interactive TTY emulation for humans (use `ssh`/`tmux` instead)
- ❌ File system sync / rsync replacement
- ❌ GUI
- ❌ Windows remote targets in v1 (support later if demand)
- ❌ Embedded HTTP transport for MCP (stdio only for v1)

---

## Changelog of this TODO

- 2026-04-18 — Initial tracker created alongside `SPEC.md` / `README.md` / `PROMPT.md`.
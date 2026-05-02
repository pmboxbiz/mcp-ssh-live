# Development Guide

How to work on `mcp-ssh-live` as a contributor or maintainer.

---

## Project status

**v0.1.0 — all 5 implementation phases complete.** Phase 6 (CI + PyPI publish) is in progress.

| Phase | Feature | Status |
|---|---|---|
| 1 | Skeleton + `ssh_exec` | ✅ done |
| 2 | Jobs + streaming tail | ✅ done |
| 3 | Signals + stdin | ✅ done |
| 4 | SFTP + multi-host | ✅ done |
| 5 | Auto-reconnect + graceful shutdown + disk log mirror | ✅ done |
| 6 | Docs + CI + PyPI publish | 🔄 in progress |

See `BUILD.md` for the full task list and what's left in Phase 6.

---

## Setup

Requires **Python 3.10+**.

```bash
git clone https://github.com/pmboxbiz/mcp-ssh-live
cd mcp-ssh-live

python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate

pip install -e ".[dev]"

# Verify
mcp-ssh-live --version
pytest tests/ -q               # 68 tests, ~3 s, no network required
```

---

## Running tests

```bash
# Fast unit tests — no SSH, no network
pytest tests/test_exec.py tests/test_phase5.py -v

# Lint
ruff check src/ tests/
black --check src/ tests/

# Full suite (same as CI)
pytest tests/ -q
```

### Live acceptance tests

The manual smoke scripts require a real SSH server. Export credentials first:

```bash
export MCP_SMOKE_HOST=your.server.ip
export MCP_SMOKE_USER=root
export MCP_SMOKE_PASSWORD='your-password'   # or use MCP_SMOKE_KEY=/path/to/key
```

Then:

```bash
# MCP stdio handshake + ssh_exec
python tests/manual_stdio_smoke.py --exec "hostname && uptime"

# Streaming: counter / stderr / signal / stdin
python tests/manual_streaming_smoke.py

# SFTP round-trip
python tests/manual_sftp_smoke.py
```

All three should exit 0 and print `PASS` for every step.

---

## Architecture

```
src/mcp_ssh_live/
├── __main__.py        Typer CLI — parses flags, calls build_server(), run_stdio()
├── server.py          FastMCP app wiring — registers all tools, builds ServerState
├── config.py          HostConfig, AppConfig, CLI/TOML parsing, CliOverrides
├── connection.py      SSHConnection (connect_with_retries), ConnectionPool
├── job.py             Job, reader threads, ring buffer integration, disk mirror
├── job_manager.py     JobManager, reaper thread, graceful shutdown
├── utils/
│   └── ringbuf.py     RingBuffer + shared LineCounter, condvar-backed wait
└── tools/
    ├── connect_tool.py     ssh_connect, ssh_disconnect
    ├── exec_tool.py        ssh_exec
    ├── spawn_tool.py       ssh_spawn
    ├── tail_tool.py        ssh_tail
    ├── jobs_tool.py        ssh_list_jobs, ssh_remove_job
    ├── signal_tool.py      ssh_signal
    ├── stdin_tool.py       ssh_send_stdin
    ├── sftp_tool.py        ssh_upload, ssh_download
    ├── persistent_tool.py  ssh_run_persistent, ssh_persistent_status
    └── hosts_tool.py       ssh_list_hosts
```

### Key design decisions

**Credential-free mode** — the server starts with no pre-configured hosts.
The agent calls `ssh_connect(host, user, password)` at runtime. This means
no credentials ever go into config files on the MCP client side.

**PID capture wrapper** — `ssh_exec` and `ssh_spawn` wrap the user command in:
```
bash -c 'echo PID=$$ && exec bash -c "<escaped_cmd>"'
```
The outer bash prints its PID and execs into the user command (same PID).
This gives `ssh_signal` the remote PID for `kill -SIG <pid>` fallback,
because `channel.send_signal` is ignored by most OpenSSH servers.

**Two-level bash** — needed so compound commands (`&&`, `|`, `$(...)`)
survive the outer `exec`. `exec bash -c "inner"` handles them; `exec inner`
does not.

**Shared LineCounter** — stdout and stderr of a job share one monotonic
`LineCounter`. This means `ssh_tail(stream="both")` can merge them in
correct temporal order using just `line_no` comparison.

**Two-phase job registration** — `allocate_id()` → `register_new()` prevents
the race where a very fast job exits before the manager has indexed it,
causing `ssh_tail` to return `JobNotFound` on a job that did run.

**stdout is MCP JSON-RPC only** — all logging goes to `stderr`. Any
`print()` to stdout corrupts the MCP protocol stream.

---

## Adding a new tool

1. Create `src/mcp_ssh_live/tools/my_tool.py` with a `register(mcp, pool, cfg)` function.
2. Decorate with `@mcp.tool(name="ssh_my_tool", description="...")`.
3. Import and call `my_tool.register(...)` in `server.py`.
4. Add the tool name to `always_allowed_tools` in `.zed/settings.json.example`.
5. Document in `SPEC.md` (tool contract) and `README.md` (Tools table).
6. Write unit tests in `tests/test_exec.py` or a new test file.

---

## Related projects

All of these are request/response only — no streaming:

| Project | Stars | Language |
|---|---|---|
| [`tufantunc/ssh-mcp`](https://github.com/tufantunc/ssh-mcp) | 392 | TS |
| [`classfang/ssh-mcp-server`](https://github.com/classfang/ssh-mcp-server) | 332 | TS |
| [`bvisible/mcp-ssh-manager`](https://github.com/bvisible/mcp-ssh-manager) | 159 | JS |
| [`AiondaDotCom/mcp-ssh`](https://github.com/AiondaDotCom/mcp-ssh) | 63 | JS |

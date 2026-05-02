# BUILD.md — codebase state & build guide for a new agent

Read this file first before touching any code. It tells you exactly where
the project is, how to set it up locally, how to run tests, and what is
left to do.

---

## What this project is

`mcp-ssh-live` is a Python MCP (Model Context Protocol) server that gives
LLM agents (Claude, Cursor, Zed) **interactive streaming SSH** — the thing
all other SSH-MCP tools are missing. An agent can spawn a long-running
remote command and watch its output arrive line-by-line in chat instead of
waiting hours for a blocking ssh_exec to return.

The server speaks JSON-RPC over stdio and exposes 10 tools:

| Tool | Phase |
|---|---|
| ssh_exec | 1 |
| ssh_spawn | 2 |
| ssh_tail | 2 |
| ssh_list_jobs | 2 |
| ssh_remove_job | 2 |
| ssh_signal | 3 |
| ssh_send_stdin | 3 |
| ssh_upload | 4 |
| ssh_download | 4 |
| ssh_list_hosts | 4 |

Full tool contracts: SPEC.md. User docs: README.md. Config reference:
docs/CONFIG.md. Examples: docs/USAGE.md. Failure modes: docs/TROUBLESHOOTING.md.

---

## Current status

**Phase 6 — in progress** (docs + CI + PyPI publish)

| Phase | Feature | Status |
|---|---|---|
| 1 | Skeleton + ssh_exec | DONE |
| 2 | Jobs + streaming tail | DONE |
| 3 | Signals + stdin | DONE |
| 4 | SFTP + multi-host | DONE |
| 5 | Auto-reconnect + graceful shutdown + disk log mirror | DONE |
| 6 | Docs + CI + PyPI | IN PROGRESS |

What is done in Phase 6:
- README.md rewritten for end-users
- docs/CONFIG.md (full CLI + TOML reference)
- docs/USAGE.md (per-tool examples + canonical polling loop)
- docs/TROUBLESHOOTING.md (16 failure modes with fixes)
- CHANGELOG.md (0.1.0 release history)
- .github/workflows/ci.yml (lint + pytest matrix 3.10-3.13 + Windows)
- ruff clean (0 errors), black not yet checked
- 68 unit tests all green

What is NOT done yet in Phase 6:
- black --check (may have formatting violations after ruff auto-fix)
- PyPI publish workflow (.github/workflows/release.yml)
- docker_sshd fixture for pytest (currently a stub that skips)
- pyproject.toml version bump to 0.1.0 (still 0.0.1)
- git tag v0.1.0
- Zed extension in a separate repo (out of scope for this repo)

---

## Directory layout

```
mcp-ssh-live/
├── BUILD.md                          <- YOU ARE HERE
├── README.md                         <- user-facing docs
├── SPEC.md                           <- full technical spec (all tool contracts)
├── CHANGELOG.md                      <- release history
├── LICENSE                           <- MIT
├── pyproject.toml                    <- hatchling build, deps, ruff/black/pytest config
├── .env                              <- LOCAL DEV CREDS (gitignored, contains real SSH password)
├── .env.example                      <- template without secrets
├── .gitignore
├── .zed/
│   ├── settings.json                 <- LOCAL Zed MCP registration (gitignored, has real password)
│   └── settings.json.example         <- public template
├── .github/
│   └── workflows/
│       └── ci.yml                    <- GitHub Actions: lint + test matrix
├── docs/
│   ├── CONFIG.md
│   ├── USAGE.md
│   ├── TROUBLESHOOTING.md
│   └── DEVELOPMENT.md                <- old dev-facing quickstart
├── src/
│   └── mcp_ssh_live/
│       ├── __init__.py               <- __version__ = "0.0.1"
│       ├── __main__.py               <- typer CLI entry point
│       ├── server.py                 <- FastMCP app + ServerState + tool wiring
│       ├── config.py                 <- HostConfig, AppConfig, CLI/TOML, CliOverrides
│       ├── connection.py             <- SSHConnection (connect_with_retries), ConnectionPool
│       ├── job.py                    <- Job, JobLine, JobSnapshot, reader threads, disk mirror
│       ├── job_manager.py            <- JobManager, reaper, graceful shutdown
│       ├── utils/
│       │   ├── __init__.py
│       │   └── ringbuf.py            <- RingBuffer, LineCounter, RingBufferView, merge_sorted
│       └── tools/
│           ├── __init__.py
│           ├── exec_tool.py          <- ssh_exec
│           ├── spawn_tool.py         <- ssh_spawn
│           ├── tail_tool.py          <- ssh_tail
│           ├── jobs_tool.py          <- ssh_list_jobs + ssh_remove_job
│           ├── signal_tool.py        <- ssh_signal
│           ├── stdin_tool.py         <- ssh_send_stdin
│           ├── sftp_tool.py          <- ssh_upload + ssh_download
│           └── hosts_tool.py         <- ssh_list_hosts
└── tests/
    ├── conftest.py                   <- fixtures: app_config_single_host, mcp_server,
    │                                    fake_ssh_exec, docker_sshd (stub, skips)
    ├── test_exec.py                  <- 53 unit tests (Phase 1-3 + regression tests)
    ├── test_phase5.py                <- 15 unit tests (connect_with_retries + disk mirror)
    ├── manual_stdio_smoke.py         <- MCP stdio JSON-RPC handshake + ssh_exec live test
    ├── manual_streaming_smoke.py     <- spawn/tail/signal/stdin live tests on real sshd
    └── manual_sftp_smoke.py          <- SFTP round-trip live tests on real sshd
```

---

## Dev server credentials

The project is developed against a live remote box. Credentials are in
`.env` (gitignored). For any new agent session:

| Field | Value |
|---|---|
| Host | YOUR_SERVER_IP |
| User | root |
| Password | in .env as SSH_PASSWORD and MCP_SMOKE_PASSWORD |
| Hostname | your-server-hostname |

DO NOT hardcode the password in any file that is not gitignored.
The .env file quotes the password with single quotes because it contains
$, #, @ characters that bash would otherwise interpret.

---

## How to set up the dev environment

Requires Python 3.10+. Use `python --version` to check what's available on your machine.

```bash
cd your/project/path/mcp-ssh-live

# Create venv (already exists as .venv/)
python -m venv .venv

# Activate (bash / Git Bash on Windows)
source .venv/Scripts/activate

# Install editable with dev extras
pip install -e ".[dev]"

# Verify
mcp-ssh-live --version
# -> mcp-ssh-live 0.0.1

python -m pytest tests/ -q
# -> 68 passed
```

The venv is already created and populated at `.venv/`. If tests pass
straight away, skip the setup steps.

---

## How to run the server manually

```bash
# Credential-free mode (recommended) — agent calls ssh_connect at runtime
mcp-ssh-live
```

Or with pre-configured host (useful for manual smoke testing):

```bash
export SSH_PASSWORD='your-password'
mcp-ssh-live \
  --host YOUR_SERVER_IP:22 \
  --user root \
  --password-env SSH_PASSWORD \
  --alias myserver \
  --insecure-auto-add \
  --log-level INFO
```

The server speaks MCP JSON-RPC over stdio. It does not open a browser or
print a banner to stdout — all logs go to stderr. Ctrl-C to stop.

---

## How to run tests

### Unit tests (no network, fast)

```bash
python -m pytest tests/test_exec.py tests/test_phase5.py -v
# 68 tests, ~3 seconds, no SSH required
```

### Full test run (same as CI)

```bash
python -m pytest tests/ -v --tb=short
# Collects test_exec.py + test_phase5.py only
# manual_*.py files are NOT collected by pytest (they have __main__ guards)
```

### Lint

```bash
ruff check src/ tests/
# Should print: All checks passed!

black --check src/ tests/
# 0 reformatted = clean
```

### Live acceptance tests (requires real SSH)

Load credentials first:

```bash
set -a && source .env && set +a
```

Then:

```bash
# MCP stdio handshake + ssh_exec
python tests/manual_stdio_smoke.py --exec "hostname && uptime"

# Streaming: counter / stderr / signal / list / stdin
python tests/manual_streaming_smoke.py

# With Phase 5 disk mirror
python tests/manual_streaming_smoke.py \
  --step counter --counter-count 6 --counter-interval 0.3 \
  --log-dir .cache/phase5-logs

# SFTP round-trip (8 scenarios)
python tests/manual_sftp_smoke.py

# Single SFTP step
python tests/manual_sftp_smoke.py --step binary --binary-size 65536
```

---

## How to build and package

### Editable install (dev)

```bash
pip install -e ".[dev]"
```

This is what you use during development. The console script
`mcp-ssh-live` points at the live source tree, so code changes take
effect immediately without reinstalling.

### Build a wheel (distributable)

```bash
pip install --upgrade build
python -m build
# Produces:
#   dist/mcp_ssh_live-0.0.1-py3-none-any.whl
#   dist/mcp_ssh_live-0.0.1.tar.gz
```

### Install from the wheel

```bash
pip install dist/mcp_ssh_live-0.0.1-py3-none-any.whl
mcp-ssh-live --version
```

### Publish to PyPI (Phase 6, not done yet)

```bash
pip install --upgrade twine
twine upload dist/*
# Requires PyPI token in ~/.pypirc or TWINE_TOKEN env var
# PyPI name "mcp-ssh-live" is confirmed free (404 on pypi.org/pypi/mcp-ssh-live/json)
```

The release CI workflow (.github/workflows/release.yml) does not exist yet.
It should be triggered on git tag v*.*.* and run:
  python -m build && twine upload dist/*

---

## How Zed integration works

The file `.zed/settings.json` registers the server as a Zed "context
server". Zed reads it when the `mcp-ssh-live` folder is opened as a
project. The server is launched as a subprocess over stdio.

The server starts **without any SSH credentials** — `args` is empty.
The agent receives host/user/password from the user in chat and calls
`ssh_connect` at runtime. This means `.zed/settings.json` contains no
secrets and is safe to inspect (though it's still gitignored by default).

Key fields:
- `command`: path to `python.exe` or the `mcp-ssh-live` console script
- `args`: empty `[]` — no pre-configured hosts
- `env.FASTMCP_DISABLE_VERSION_CHECK`: set to "1" to skip FastMCP's
  pypi.org version check on startup (prevents 60s timeout on Zed handshake)
- `agent.always_allowed_tools`: all tools pre-approved so `ssh_tail`
  polling doesn't require a confirm dialog every 5 seconds

To apply changes to `.zed/settings.json`: restart Zed or use the command
palette to reload extensions.

---

## Key design decisions (read before changing anything)

### PID capture wrapper

Every ssh_spawn (and ssh_exec with timeout) wraps the user's command in:

    bash -c 'echo PID=$$ && exec bash -c "<escaped_cmd>"'

The outer bash prints its PID then execs the inner bash (same PID).
The inner bash runs the user's command. This gives us the remote PID
for ssh_signal's kill -SIG <pid> fallback, because OpenSSH sshd
ignores paramiko's channel.send_signal.

CRITICAL: the user's command is escaped as follows before embedding
in the inner double-quoted bash -c string:
  \ -> \\   (must be first)
  " -> \"
  $ -> \$   (prevents outer bash from expanding user's variables)
  ` -> \`   (prevents outer bash from running user's backtick substitutions)

This was a hard-to-find bug discovered during Phase 3 stdin testing.
Tests in test_exec.py::TestPidWrapper cover all four cases. Do not
remove these escapes.

### Two-level bash (why exec bash -c and not exec <cmd> directly)

`exec <cmd>` in bash only works for simple commands. For compound
commands like `hostname && whoami`, bash parses `&&` in the outer
shell context and drops everything after `exec hostname` succeeds.

The fix: `exec bash -c "<inner_cmd>"` — the inner bash handles the
compound expression. Tests in TestPidWrapper::test_compound_commands_survive
cover this.

### stdout is reserved for MCP JSON-RPC

All internal logging must go to stderr. Any print() or log write to
stdout corrupts the MCP protocol stream. The configure_logging()
function in config.py explicitly pins logging to sys.stderr.

### Ring buffer + shared LineCounter

Each Job has a stdout RingBuffer and a stderr RingBuffer that share one
LineCounter. This means stdout line 7 and stderr line 8 have contiguous
monotonic line_nos, so ssh_tail(stream="both") can merge them in correct
temporal order using just line_no comparison. Do not give each buffer
its own counter.

### Two-phase Job registration

In job_manager.py:
  1. allocate_id() — reserves the id in the registry as a None sentinel
  2. construct Job(job_id=that_id, ...)
  3. register_new(job) — replaces the sentinel with the real Job

This prevents the race where a very fast command exits (fires done_event)
before the manager has indexed the Job, causing ssh_tail to return
JobNotFound on a job that technically ran to completion.

### IOError is OSError in Python 3

They are aliases since PEP 3151. Using both in separate except clauses
triggers ruff B025 and the second clause can never fire. Use only OSError.

---

## Dependencies

```
fastmcp>=2.0         (installed: 3.2.4)
paramiko>=3.4        (installed: 4.0.0)
typer>=0.12          (installed: 0.24.1)
```

Dev extras (in [dev] in pyproject.toml):
```
pytest>=8.0
pytest-asyncio>=0.23
ruff>=0.5
black>=24.0
```

Python 3.10+ required. Tested on 3.13.2 (Windows) and expected to work
on 3.10-3.13 per the CI matrix.

---

## What to do next (Phase 6 remaining tasks)

In order of priority:

1. **black --check** — run `black --check src/ tests/` and fix any
   formatting violations. After ruff auto-fix some lines may be
   reformatted in a way black disagrees with.

2. **Version bump** — change `__version__` in src/mcp_ssh_live/__init__.py
   from "0.0.1" to "0.1.0". Update pyproject.toml version field too.

3. **PyPI release workflow** — create .github/workflows/release.yml
   triggered on tag v*.*.* that runs:
     python -m build
     twine upload dist/*
   It needs a PYPI_TOKEN secret in the GitHub repo settings.

4. **docker_sshd pytest fixture** — fill out the stub in
   tests/conftest.py::docker_sshd using testcontainers with
   linuxserver/openssh-server. This would replace the manual_*.py
   scripts with real pytest integration tests runnable in CI.
   Currently all manual smoke scripts skip when docker is not available
   via the MCP_SSH_LIVE_SKIP_DOCKER=1 env var.

5. **git tag and release** — once the above are done:
     git tag v0.1.0
     git push origin v0.1.0
   The release workflow fires and publishes to PyPI.

---

## How to verify nothing is broken after your changes

Quick sanity check (30 seconds):

```bash
ruff check src/ tests/ && echo "ruff OK"
python -m pytest tests/ -q
mcp-ssh-live --version
```

Full acceptance on real SSH (2 minutes):

```bash
set -a && source .env && set +a
python tests/manual_stdio_smoke.py --exec "hostname"
python tests/manual_streaming_smoke.py --counter-count 5 --counter-interval 0.3
python tests/manual_sftp_smoke.py --step small-text --step list-hosts
```

All three should exit with code 0 and print PASS for every step.
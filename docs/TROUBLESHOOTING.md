# Troubleshooting

Common failure modes for `mcp-ssh-live` and how to fix them. Organized by symptom, not by subsystem — start here when something isn't working, then drill into the linked detail sections.

---

## Table of contents

- [MCP server won't start / Zed shows red indicator](#mcp-server-wont-start--zed-shows-red-indicator)
- [`initialize` times out after 60 seconds](#initialize-times-out-after-60-seconds)
- [Stream buffering — `ssh_spawn` shows no output until job ends](#stream-buffering--ssh_spawn-shows-no-output-until-job-ends)
- [`ssh_signal` returns `sent=true` but the job keeps running](#ssh_signal-returns-senttrue-but-the-job-keeps-running)
- [Host key verification failed](#host-key-verification-failed)
- [`ssh_exec` output gets truncated](#ssh_exec-output-gets-truncated)
- [`ssh_tail` returns `buffer_truncated=true`](#ssh_tail-returns-buffer_truncatedtrue)
- [`sudo` via `ssh_send_stdin` doesn't work](#sudo-via-ssh_send_stdin-doesnt-work)
- [`ssh_upload` / `ssh_download` fails with "too large"](#ssh_upload--ssh_download-fails-with-too-large)
- [`ssh_upload` leaves a `.partial` file on the remote](#ssh_upload-leaves-a-partial-file-on-the-remote)
- [Compound commands (`&&`, `$var`) behave unexpectedly](#compound-commands---var-behave-unexpectedly)
- [Reader threads crash / Job marked as "crashed"](#reader-threads-crash--job-marked-as-crashed)
- [Multiple hosts — `host` argument not resolving](#multiple-hosts--host-argument-not-resolving)
- [Password contains `$` / `#` / `@` / special characters](#password-contains-----special-characters)
- [Logs are noisy / missing / in the wrong place](#logs-are-noisy--missing--in-the-wrong-place)
- [Windows-specific issues](#windows-specific-issues)
- [How to get a good bug report](#how-to-get-a-good-bug-report)

---

## MCP server won't start / Zed shows red indicator

Open the Zed log file at:

- **macOS / Linux**: `~/.local/share/zed/logs/Zed.log`
- **Windows**: `%LOCALAPPDATA%\Zed\logs\Zed.log`

Grep for `ssh-live` or `context_server_store`. The three most common failure modes:

### 1. Binary not found

```
ssh-live context server failed to start: No such file or directory
```

Fix: use an **absolute path** in `command`. Relative paths (`.venv/Scripts/mcp-ssh-live.exe`) don't resolve from Zed's launch cwd:

```json
{
  "context_servers": {
    "ssh-live": {
      "command": "D:/full/path/to/.venv/Scripts/mcp-ssh-live.exe",
      "args": [...]
    }
  }
}
```

For a global install via `pipx install mcp-ssh-live`, the binary is on PATH and just `"command": "mcp-ssh-live"` works.

### 2. Invalid CLI flags

```
ssh-live context server failed to start: Context server request timeout
```

(Or the process exits immediately.) Usually means the CLI args are malformed — the server prints the error to stderr and exits before completing the MCP handshake, which Zed reports as a timeout.

Reproduce from a shell to see the real error:

```bash
/full/path/to/.venv/Scripts/mcp-ssh-live.exe --host 1.2.3.4:22 --user root ... < /dev/null
```

Common mistakes:
- `--port 22` — not a valid flag. Port goes inline as `--host 1.2.3.4:22`.
- `--password SECRET` — not valid. Use `--password-env VAR_NAME` with the name, not the password.

See [`CONFIG.md`](./CONFIG.md) for the full flag list.

### 3. JSON syntax error in `.zed/settings.json`

Zed silently falls back to the last-good config and never loads the new server. Paste the file into a JSON linter to check, or `Ctrl+Shift+P` → "zed: open log" and look for a parse error near startup.

The file is JSONC (comments allowed with `//`), but trailing commas only work if you're running a Zed build that enables JSON5. If in doubt, strip them.

---

## `initialize` times out after 60 seconds

Log line:

```
cancelled csp request task for "initialize" id 0 which took over 60s
ssh-live context server failed to start: Context server request timeout
```

Cause: FastMCP 3.x does an HTTPS request to `pypi.org` on startup to check for a newer version. On slow DNS, strict firewalls, or air-gapped networks, this stalls past Zed's 60 s handshake timeout.

Fix: set `FASTMCP_DISABLE_VERSION_CHECK=1` in the server's `env`:

```json
{
  "context_servers": {
    "ssh-live": {
      "command": "mcp-ssh-live",
      "args": [...],
      "env": {
        "SSH_PASSWORD": "...",
        "FASTMCP_DISABLE_VERSION_CHECK": "1"
      }
    }
  }
}
```

Restart Zed. Cold start should drop from ~60 s to under 1 s.

---

## Stream buffering — `ssh_spawn` shows no output until job ends

Symptom: a long-running job (`python parser.py`, `go run main.go`, a Node app) produces no `ssh_tail` output for minutes, then everything arrives at once when the process exits.

Cause: most runtimes **block-buffer stdout when stdin is not a TTY**. The output is fine — sitting in a 4–64 KiB buffer on the remote side, waiting for a flush that never comes until process exit.

Three fixes, pick one:

### Option 1 — `pty=True` (most universal)

```json
ssh_spawn({"command": "python parser.py", "pty": true})
```

Allocates a remote pseudo-TTY. Most programs detect a TTY and switch to line-buffered. Side effect: stderr gets merged into stdout at the kernel level (with `pty=True`, `ssh_tail(stream="stderr")` returns nothing).

### Option 2 — unbuffered flag (Python)

```json
ssh_spawn({"command": "python -u parser.py"})
```

`-u` forces unbuffered stdin/stdout/stderr. No kernel-merging side effect. Specific to Python; other runtimes have their own (`node --unbuffered` doesn't exist; see Option 3 for Node).

### Option 3 — env var (Python) or `stdbuf` (anything)

```json
ssh_spawn({
  "command": "python parser.py",
  "env": {"PYTHONUNBUFFERED": "1"}
})
```

Or, for any program:

```json
ssh_spawn({"command": "stdbuf -oL your-program --args"})
```

`stdbuf -oL` (comes with coreutils, present on any Linux) forces line-buffered stdout on any child process. Also available: `unbuffer` (from the `expect` package) which wraps the process in a pty from userspace.

### How to diagnose

A quick test:

```json
ssh_spawn({
  "command": "for i in 1 2 3; do echo tick $i; sleep 1; done"
})
```

Bash's `echo` line-flushes always, so you should see ticks arriving one per second. If you also see no output from this, the problem is elsewhere (likely the `wait_ms` is shorter than the loop iteration — try `ssh_tail(wait_ms=5000)`).

---

## `ssh_signal` returns `sent=true` but the job keeps running

Response looks like this:

```json
{"ok": true, "sent": true, "sent_via_channel": false, "sent_via_pid": true,
 "still_running": true, ...}
```

Possible causes:

### 1. The job is masking / ignoring the signal

Some processes catch SIGTERM and run cleanup handlers before exiting. Try:

```json
ssh_signal({"job_id": "...", "signal": "KILL"})
```

SIGKILL can't be caught, masked, or ignored. The process dies immediately. Use sparingly — no cleanup runs, open files can be left in inconsistent state.

### 2. The signal landed on the wrapper, not the inner process

`mcp-ssh-live` wraps commands in `bash -c 'echo PID=$$ && exec bash -c "<cmd>"'` and captures the outer bash's PID. The `exec` replaces the outer bash with the inner bash, so the captured PID is the inner bash. If the inner bash forks children (a pipeline, `&`-backgrounded work, `subprocess` from Python, etc.), those children are NOT in the captured PID — they're in a separate process.

Symptom: the `ssh_signal(TERM)` kills the shell but leaves orphans running on the remote.

Workaround: make the job respond to TERM on its own (trap it in bash, catch SIGTERM in Python's `signal` module) and forward to children. For pipelines, consider using `setsid` at spawn time:

```json
ssh_spawn({"command": "setsid bash -c 'cmd1 | cmd2 | cmd3'"})
```

Then `kill -TERM -<pid>` (kill process group, note the negative pid) reaches everything. Native process-group killing isn't currently exposed by `ssh_signal` — file an issue if you need it.

### 3. The job actually did exit; the response is stale

Check `ssh_list_jobs({"job_id_filter": ...})` or `ssh_tail` with `wait_ms=0`. If `still_running=false` there, the job really did stop — the `ssh_signal` response was just the pre-wait snapshot. Pass `wait_ms` to `ssh_signal` itself to wait for the done_event:

```json
ssh_signal({"job_id": "...", "signal": "TERM", "wait_ms": 5000})
```

---

## Host key verification failed

Symptom, either at server startup or at first tool call:

```
[mcp-ssh-live: connection failed] Server 'xxx' not found in known_hosts
```

The server respects `~/.ssh/known_hosts` by default and refuses unknown keys.

### Option 1 — trust the host manually (recommended)

SSH into the host once from a normal terminal:

```bash
ssh root@1.2.3.4
```

Accept the fingerprint. The key is written to `~/.ssh/known_hosts`. `mcp-ssh-live` now trusts it.

### Option 2 — use `--insecure-auto-add` (dev only)

```bash
mcp-ssh-live --host 1.2.3.4 --insecure-auto-add ...
```

Accepts the host key on first connect (TOFU). **Vulnerable to MITM on that first connection.** Fine for an ephemeral dev box; never for production.

### Option 3 — custom known_hosts file

```bash
mcp-ssh-live --host 1.2.3.4 --known-hosts /path/to/known_hosts ...
```

Useful when running as a service user with a different home directory than the one where the trusted known_hosts lives.

### Host key changed

```
[mcp-ssh-live: connection failed] Host key for '1.2.3.4' does not match known_hosts
```

The remote's SSH key changed since you last connected. Possible causes: server rebuild, VM re-imaged, actual MITM attack. Don't blindly auto-add — verify by asking the server admin for the current fingerprint, then:

```bash
ssh-keygen -R 1.2.3.4    # remove the old entry
ssh root@1.2.3.4         # accept the new one, verify fingerprint matches
```

---

## `ssh_exec` output gets truncated

```json
ssh_exec({"command": "journalctl --no-pager"})
→ {"stdout": "...", "truncated": true, ...}
```

The `max_inline_chars` cap (default 64 KiB) trimmed the payload to keep the MCP response size reasonable.

### Fix: use `ssh_spawn` + `ssh_tail` for large output

```json
ssh_spawn({"command": "journalctl --no-pager", "label": "journalctl-dump"})
```

Then poll `ssh_tail` — the ring buffer holds up to 10 000 lines (configurable) and streams incrementally without size caps on individual lines.

### Fix: raise the cap in TOML

```toml
[limits]
max_inline_chars = 1048576   # 1 MiB
```

Or pipe to a file and `ssh_download` it:

```json
ssh_exec({"command": "journalctl --no-pager > /tmp/journal.txt"})
ssh_download({"remote_path": "/tmp/journal.txt", "local_path": "/tmp/journal.txt"})
```

---

## `ssh_tail` returns `buffer_truncated=true`

Your cursor fell off the back of the ring buffer. Means the job produced more than `limits.ring_buffer_lines` (default 10 000) lines between consecutive `ssh_tail` calls — the oldest lines were evicted before you read them.

### Options

1. **Accept the gap.** For log tails this is often fine; you have the most recent output.
2. **Bump the polling frequency.** Shorter `wait_ms` means the buffer can't drift as far ahead of your cursor.
3. **Raise `ring_buffer_lines`:**
   ```toml
   [limits]
   ring_buffer_lines = 100000   # 10x default
   ```
   Memory cost is roughly `N × average_line_length × 2 streams` per job. 100 K lines of 200-byte logs = ~40 MiB per job, usually fine.
4. **Enable the disk mirror:**
   ```bash
   mcp-ssh-live --log-dir ~/.cache/mcp-ssh-live/logs ...
   ```
   Every job's full output is written to `<log_dir>/<job_id>.log` regardless of ring buffer state. Read the file directly when you need the complete record:
   ```json
   ssh_exec({"command": "cat /local/logs/<job_id>.log"})
   ```
   (Or via `ssh_download` if the log dir is on a different machine than where the MCP server runs.)

---

## `sudo` via `ssh_send_stdin` doesn't work

Symptom: the job hangs forever or exits with "sudo: no password was provided".

### Checklist

1. **`pty=True` at spawn.** Sudo refuses piped stdin on most distros:
   ```json
   ssh_spawn({"command": "sudo -S -p '' systemctl restart nginx", "pty": true})
   ```

2. **`sudo -S` flag.** Tells sudo to read the password from stdin.

3. **`-p ''`** (empty prompt). Otherwise sudo writes "[sudo] password for user:" to stdout, which mixes into your `ssh_tail` output and confuses any prompt-detection logic.

4. **Send the password with a trailing newline.** `ssh_send_stdin` adds `\n` by default; don't override with `newline: false`.

### Debugging

If sudo still rejects the password:

```json
// Spawn with pty=true
ssh_spawn({"command": "sudo -S -p '' whoami", "pty": true})
→ job_id "x"

// Feed password
ssh_send_stdin({"job_id": "x", "data": "your-password"})

// Inspect what sudo actually saw
ssh_tail({"job_id": "x", "wait_ms": 3000, "stream": "both"})
```

If stdout shows just `root`, sudo accepted the password. If stderr shows `sudo: 1 incorrect password attempt`, the password itself is wrong (or has a special character issue — see the [special characters](#password-contains-----special-characters) section).

### Alternative: passwordless sudo

If the remote user has `NOPASSWD` in sudoers for the specific command, skip `ssh_send_stdin` entirely:

```json
ssh_spawn({"command": "sudo -n systemctl restart nginx"})
```

`-n` makes sudo fail fast if a password would be needed, which is a clearer error mode than hanging.

---

## `ssh_upload` / `ssh_download` fails with "too large"

```json
{"ok": false, "error": {"kind": "remote_io",
 "message": "local file is 250.0 MiB > max_bytes 100.0 MiB; raise max_bytes to override"}}
```

Default cap is 100 MiB (per call, direction-agnostic). Hard ceiling is 1 GiB.

### Per-call override

```json
ssh_upload({
  "local_path": "/home/me/big.tar.gz",
  "remote_path": "/tmp/big.tar.gz",
  "max_bytes": 536870912   // 512 MiB
})
```

### Bigger than 1 GiB?

The hard ceiling exists deliberately — `mcp-ssh-live` is not meant to replace `rsync` / `scp` for large data movement. For anything over 1 GiB:

1. Use `rsync` or `scp` directly from a shell, or
2. `ssh_exec({"command": "scp user@src:/path /dst"})` and let the remote pull it, or
3. File an issue explaining the use case — if there's genuine demand, the ceiling can be raised.

---

## `ssh_upload` leaves a `.partial` file on the remote

Symptom: an upload crashed mid-transfer (network blip, killed the MCP server, etc.) and `/remote/path.partial` is still on the host.

This is **intentional** — the atomic-rename pattern writes to `.partial` first, then `posix_rename`s to the final path only on success. A crash at any point before the rename leaves the `.partial` as a debug artifact:

- You can inspect it: `ssh_exec({"command": "ls -la /remote/path.partial"})`
- You can resume manually: nothing clever; just re-run the upload. The `.partial` gets overwritten.
- You can delete it: `ssh_exec({"command": "rm /remote/path.partial"})`.

The next successful upload to the same target cleans up on its own.

Same pattern applies to `ssh_download`: a failed download leaves `<local_path>.partial`. The final `local_path` is never touched until the full byte stream verified, so downstream tools that check for the file's existence don't get confused.

---

## Compound commands (`&&`, `$var`) behave unexpectedly

Symptom: `ssh_spawn({"command": "read a; read b; echo got:$a,$b"})` prints `got:,` instead of the expected values.

Cause: early versions of `build_pid_wrapper` let the outer bash do parameter expansion on the inner script before handing it to the inner bash. The fix is in — every `$var` and `` `cmd` `` in the user's command is now escaped (`\$`, `` \` ``) before going through the double-quoted inner `bash -c`.

If you're on an older install (pre-v0.1.0), upgrade:

```bash
pipx upgrade mcp-ssh-live
# or, for editable installs:
cd mcp-ssh-live && git pull && pip install -e .
```

Check the wrapper output to confirm the fix is in:

```python
from mcp_ssh_live.connection import build_pid_wrapper
print(build_pid_wrapper("echo $PATH"))
# Should contain: exec bash -c "echo \$PATH"
```

If `\$` is missing, the fix isn't active in your build.

---

## Reader threads crash / Job marked as "crashed"

`ssh_list_jobs` shows `"status": "crashed"` and the last stderr line is something like:

```
[mcp-ssh-live: stdout reader crashed: OSError: Socket is closed]
```

Root causes, in order of likelihood:

### 1. The SSH transport was dropped

Your network blipped, the remote sshd restarted, the keepalive timer expired. The reader thread hit an unreadable socket and bailed.

Check:
```json
ssh_list_hosts({})
```

If `connected: false`, the transport is down. Next tool call (`ssh_exec`, `ssh_spawn`) triggers `connect_with_retries`, which by default tries 4 times with 2 s between attempts. The failed job stays marked as crashed — re-spawn it if you need to continue.

### 2. The remote process produced a binary blob that crashed UTF-8 decoding

Shouldn't happen — we decode with `errors="replace"` — but there's a 1 MiB line-length cap that force-flushes. If a program writes a gigabyte without a newline, the force-flush appends `[mcp-ssh-live: forced line flush at 1 MiB]` to that line, which shouldn't kill the reader but might surface an edge case.

Reproducer: `cat /dev/urandom` via `ssh_spawn` is the classic test.

### 3. sshd killed the channel because max_sessions exceeded

OpenSSH has a default `MaxSessions 10` per connection. If you `ssh_spawn` 20 long-running jobs on one host, the 11th+ fails with a channel-open error, and any currently-running readers can be collateral damage if sshd closes the whole transport.

Fix: either
- Raise `MaxSessions` in `/etc/ssh/sshd_config` on the remote (then `systemctl reload sshd`), or
- Keep `limits.max_jobs_per_host` below the remote's `MaxSessions`.

---

## Multiple hosts — `host` argument not resolving

```json
ssh_exec({"command": "hostname", "host": "prod"})
→ {"error": {"kind": "config", "message": "Unknown host 'prod' (available: ['default'])"}}
```

Means `mcp-ssh-live` doesn't have an alias `prod` configured. Check:

```json
ssh_list_hosts({})
```

Every alias the server knows about is listed. If `prod` isn't there, either:

1. Your TOML config didn't load. Check `--config` path and watch the server's startup log for `Loading config from ...`.
2. You passed `--host prod=1.2.3.4` but something else overrode it — check `--alias` (which renames a single `--host` entry) and `--default-host`.
3. The server is reading a different config than you think. Pass `--log-level DEBUG` and look for the resolved config dump at startup.

See [`CONFIG.md`](./CONFIG.md) for the full precedence order.

---

## Password contains `$` / `#` / `@` / special characters

Symptom: authentication fails even though the password is correct in a manual `ssh` test.

### Root cause

If you pass the password via env var (the recommended way), **the shell that sets the env var may perform expansion** before `mcp-ssh-live` sees it.

For example:

```bash
# WRONG — bash expands $mP as a variable
export SSH_PASSWORD=My$Passw0rd@Example#1

# CORRECT — single quotes prevent expansion
export SSH_PASSWORD='My$Passw0rd@Example#1'
```

Or in `.env`:

```bash
# WRONG — dotenv / source may expand
SSH_PASSWORD=My$Passw0rd@Example#1

# CORRECT — quote it
SSH_PASSWORD='My$Passw0rd@Example#1'
```

To verify what `mcp-ssh-live` actually sees, print the env var from inside the expected context:

```bash
printenv SSH_PASSWORD
# Should output exactly: My$Passw0rd@Example#1
# If any character is missing or changed, the shell ate it.
```

### Edge: `#` as comment

In some dotenv parsers, an unquoted `#` starts a comment:

```bash
# WRONG — everything after # is stripped as a comment
SSH_PASSWORD=My$Passw0rd@Example#1
# mcp-ssh-live sees: My$Passw0rd@Example
```

Always single-quote passwords in `.env` files.

### Edge: backslashes in JSON (Zed / Claude Desktop config)

In `env` blocks of `settings.json`, backslashes must be JSON-escaped:

```json
"env": {
  "SSH_PASSWORD": "My$Passw0rd@Example"
}
```

Though usually passwords with `$` in JSON are just fine as-is — JSON doesn't interpret `$`. The hazard is only at the shell layer before the JSON is written.

---

## Logs are noisy / missing / in the wrong place

### Where do logs go?

`mcp-ssh-live` writes its own logs to **stderr**. Stdout is reserved for the MCP JSON-RPC stream; anything on stdout corrupts the protocol.

In Zed, stderr from context servers goes to `Zed.log`:
- **macOS / Linux**: `~/.local/share/zed/logs/Zed.log`
- **Windows**: `%LOCALAPPDATA%\Zed\logs\Zed.log`

Grep for `mcp_ssh_live` or the tool name.

### Too noisy

Default level is `INFO`, which logs every tool call and every SSH connect. Drop to `WARNING` to quiet down:

```bash
mcp-ssh-live --log-level WARNING ...
```

### Need more detail

Bump to `DEBUG`:

```bash
mcp-ssh-live --log-level DEBUG ...
```

DEBUG shows:
- Every `ssh_tail` poll with cursor / line-count.
- Per-job reader thread state transitions.
- paramiko's own internal negotiation (if you need it, usually not).

### Separate log file

Tell the shell to redirect stderr:

```bash
mcp-ssh-live ... 2> /var/log/mcp-ssh-live.log
```

In Zed `settings.json`, this isn't directly expressible — Zed captures stderr itself. Enable `--log-dir` for **per-job** output and read `Zed.log` for server-level events.

---

## Windows-specific issues

### `project-name\nul` errors in Zed log

```
ERROR [worktree] error processing ".../mcp-ssh-live\nul": Неверная функция.
```

Windows reserves `nul` / `con` / `aux` / `prn` as device names at the filesystem level. If any code writes to `./nul` (classic Unix "discard" trick), Windows flags it.

`mcp-ssh-live` doesn't do this directly, but some dev tools might. The errors are noise — harmless, not caused by `mcp-ssh-live`, ignore.

### Path separators

CLI flags accept both forward-slash (`/`) and backslash (`\`) path separators. `.zed/settings.json` is JSON — use forward slashes or escape backslashes:

```json
"command": "C:/your/project/mcp-ssh-live/.venv/Scripts/mcp-ssh-live.exe"
// or
"command": "C:\\your\\project\\mcp-ssh-live\\.venv\\Scripts\\mcp-ssh-live.exe"
```

### cp1251 console encoding

If you see `UnicodeEncodeError: 'charmap' codec can't encode character '\u2192'`, your console is set to a codepage that can't render Unicode arrows / box-drawing. Fix:

```cmd
chcp 65001
```

Sets the console to UTF-8. Or just use ASCII-only output scripts (the smoke test scripts are ASCII-only for this exact reason).

### WSL vs native Python

If you have both WSL and native Windows Python installed, make sure `.venv` was created with the version you actually want to use. `.venv/Scripts/mcp-ssh-live.exe` exists for native Windows; `.venv/bin/mcp-ssh-live` for WSL / Unix. Mixing them causes mysterious import errors.

---

## How to get a good bug report

When filing an issue, include:

1. **Version**: `mcp-ssh-live --version`
2. **Platform**: OS + Python version (`python --version`)
3. **Config**: sanitized `.zed/settings.json` or TOML + CLI args (strip passwords / hostnames if needed)
4. **Reproducer**: the exact tool calls / prompt that triggers the bug
5. **Logs**: 50–100 lines of `Zed.log` (or server stderr) around the failure, with `--log-level DEBUG` if possible
6. **Expected vs actual**: what should have happened vs what did

Good example title: *"ssh_signal returns sent=true but Python child of bash shell keeps running"*

Bad example title: *"doesn't work"*

---

## See also

- [`../README.md`](../README.md) — installation and MCP client setup.
- [`CONFIG.md`](./CONFIG.md) — CLI + TOML reference.
- [`USAGE.md`](./USAGE.md) — real-world per-tool examples.
- [`../SPEC.md`](../SPEC.md) — full technical spec.
- Open an issue: https://github.com/pmboxbiz/mcp-ssh-live/issues
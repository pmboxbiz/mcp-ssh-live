# Usage — real-world examples

Per-tool recipes that actually show up in day-to-day work. Every example uses the `mcp-ssh-live` tool shapes as they appear on the wire (JSON arguments to FastMCP); in Zed / Claude Desktop / Cursor you'd ask the agent in plain English and it picks the same tools underneath.

For the full tool catalog with JSON schemas, see [`../SPEC.md`](../SPEC.md). For config knobs, see [`CONFIG.md`](./CONFIG.md).

---

## Table of contents

- [`ssh_exec` — synchronous one-shot](#ssh_exec--synchronous-one-shot)
- [`ssh_spawn` + `ssh_tail` — streaming long jobs](#ssh_spawn--ssh_tail--streaming-long-jobs)
- [`ssh_signal` — killing jobs](#ssh_signal--killing-jobs)
- [`ssh_send_stdin` — sudo, REPLs, interactive input](#ssh_send_stdin--sudo-repls-interactive-input)
- [`ssh_list_jobs` + `ssh_remove_job` — registry hygiene](#ssh_list_jobs--ssh_remove_job--registry-hygiene)
- [`ssh_upload` + `ssh_download` — SFTP](#ssh_upload--ssh_download--sftp)
- [`ssh_list_hosts` — multi-host discovery](#ssh_list_hosts--multi-host-discovery)
- [Canonical polling loop](#canonical-polling-loop)
- [Patterns across tools](#patterns-across-tools)

---

## `ssh_exec` — synchronous one-shot

Use it for short commands that finish in under a minute and fit in a single response.

### Check if a service is running

```json
ssh_exec({"command": "systemctl is-active nginx"})
→ {"stdout": "active\n", "stderr": "", "exit_status": 0, "duration_ms": 167,
   "truncated": false, "timed_out": false, "host": "prod"}
```

`exit_status=0` means active, `3` means inactive. The LLM branches on `exit_status` — it's faster and more reliable than string-matching `stdout`.

### Quick system summary

```json
ssh_exec({"command": "hostname && uptime && df -h / && free -h"})
```

Compound `&&` chains work normally — the PID-capture wrapper preserves shell metacharacters (`&&`, `;`, `|`, `$var`, backticks). See [`../SPEC.md`](../SPEC.md) §"Edge cases" for why.

### With timeout and working directory

```json
ssh_exec({
  "command": "./build.sh --release",
  "cwd": "/opt/project",
  "env": {"CI": "1", "RUSTFLAGS": "-C opt-level=3"},
  "timeout_ms": 30000
})
```

On timeout: SIGTERM → 5 s grace → SIGKILL, partial stdout/stderr still returned, `timed_out=true`, `exit_status=-1`.

### Output too large?

```json
ssh_exec({"command": "cat /var/log/syslog"})
→ {"stdout": "...first 64 KiB...[...truncated 4823917 chars...]",
   "truncated": true, "exit_status": 0, ...}
```

`max_inline_chars` (default 64 KiB) caps the payload. For larger output use `ssh_spawn` + `ssh_tail` instead — they stream incrementally with a ring buffer.

### Targeting a specific host

```json
ssh_exec({"command": "uname -a", "host": "stage"})
```

`host` accepts an alias or a raw address matching one of the configured hosts. Omit it to use `default_host`.

---

## `ssh_spawn` + `ssh_tail` — streaming long jobs

The reason this project exists. Start a job, get a `job_id` in under 100 ms, stream its output line-by-line with a blocking `wait_ms` tail that's near-live (sub-10s latency) without busy-polling.

### Watch a deploy in real time

```json
ssh_spawn({
  "command": "cd /opt/app && ./deploy.sh --env=prod 2>&1",
  "label": "deploy-$(date +%s)"
})
→ {"ok": true, "job_id": "a3f8b2", "host": "prod", "pty": false, ...}
```

Then loop:

```json
ssh_tail({"job_id": "a3f8b2", "since_line_no": 0, "wait_ms": 5000, "max_lines": 200})
→ {"ok": true, "lines": [
     {"line_no": 1, "stream": "stdout", "ts": 1737123456.12, "text": "==> pulling image..."},
     {"line_no": 2, "stream": "stdout", "ts": 1737123458.90, "text": "==> running migrations..."}
   ],
   "last_line_no": 2, "still_running": true, "exit_status": null,
   "status": "running", "buffer_truncated": false, ...}
```

Feed `last_line_no` back as `since_line_no` next call. Stop when `still_running=false`. Full polling loop below.

### Stream buffering gotcha

Python (and most languages) **block-buffer stdout when not writing to a TTY**. You'll see no output for minutes, then everything at once when the job exits. Three fixes:

```json
// Option 1 — allocate a remote pty
ssh_spawn({"command": "python parser.py", "pty": true})

// Option 2 — unbuffered Python
ssh_spawn({"command": "python -u parser.py"})

// Option 3 — env var (works for most Python tools)
ssh_spawn({
  "command": "python parser.py",
  "env": {"PYTHONUNBUFFERED": "1"}
})
```

For non-Python tools:
- `stdbuf -oL <cmd>` — force line-buffered stdout on any process.
- `unbuffer <cmd>` (from `expect` package) — allocates a pty wrapper.

See [`TROUBLESHOOTING.md`](./TROUBLESHOOTING.md#stream-buffering) for the full discussion.

### Streaming a log file

```json
ssh_spawn({"command": "tail -f /var/log/nginx/access.log", "label": "nginx-log"})
```

Then loop `ssh_tail(wait_ms=5000)` — new access-log lines stream in. When you're done, `ssh_signal` to kill it (below). Without the signal, `tail -f` runs forever.

### Merged stdout + stderr

`ssh_tail(stream="both")` (the default) interleaves both streams in their original order — stdout line 7 and stderr line 8 appear adjacent in the response, exactly as a human on a terminal would see them. The two streams share a `LineCounter` so line numbers are globally monotonic.

For a stderr-only view, pass `stream="stderr"`.

### Handling buffer truncation

Ring buffers default to 10 000 lines per stream. A very chatty job that runs for hours can evict lines before your poller catches up:

```json
ssh_tail({"job_id": "a3f8b2", "since_line_no": 0, "wait_ms": 0})
→ {"buffer_truncated": true, ...}
```

Three options:
1. **Live with it** — bump the polling frequency, accept the gap, move on.
2. **Raise the cap** — `limits.ring_buffer_lines` in TOML, up to 100k or more.
3. **Enable disk mirror** — `--log-dir /path` writes everything to `<log_dir>/<job_id>.log` regardless of ring buffer state. Read the file directly (e.g. via `ssh_exec "cat /path/<id>.log"` if it's on the same box, or via `ssh_download` if remote).

---

## `ssh_signal` — killing jobs

Used when you want to stop a running job cleanly — `tail -f`, a runaway parser, a deploy that's hanging.

### Polite stop

```json
ssh_signal({"job_id": "a3f8b2", "signal": "TERM", "wait_ms": 5000})
→ {"ok": true, "sent": true, "sent_via_channel": false, "sent_via_pid": true,
   "signal": "SIGTERM", "signal_number": 15, "pid": 830462,
   "exit_status": -1, "still_running": false, ...}
```

`wait_ms` blocks up to that long for the job to actually exit and returns the real exit status. Without it, you'd need to poll `ssh_tail` afterwards to see when the job stopped.

### Hard kill

```json
ssh_signal({"job_id": "a3f8b2", "signal": "KILL"})
```

No grace period, no exit handlers. Reserve for `TERM` not working.

### Ctrl-C equivalent

```json
ssh_signal({"job_id": "a3f8b2", "signal": "INT"})
```

SIGINT. Useful for REPLs, long-running scripts with interrupt handlers.

### Why two delivery paths

The response's `sent_via_channel` and `sent_via_pid` tell you which mechanism worked:

- `sent_via_channel: true` — paramiko's `channel.send_signal()` was honored by the remote sshd (rare on OpenSSH).
- `sent_via_pid: true` — the fallback: a fresh `kill -TERM <pid>` exec on the same SSH transport, using the PID captured from the spawn wrapper.

On a typical OpenSSH server you'll always see `sent_via_channel: false, sent_via_pid: true`. That's expected; the signal still landed.

### Signal names accepted

`TERM`, `KILL`, `INT`, `HUP`, `QUIT`, `USR1`, `USR2`, `STOP`, `CONT`, `ABRT`, `PIPE`, `ALRM`. With or without the `SIG` prefix. Case-insensitive. Numeric (`9`, `"15"`) also works.

---

## `ssh_send_stdin` — sudo, REPLs, interactive input

Write to a running job's stdin. The main use cases are sudo password prompts and REPL feeding.

### sudo with a password prompt

```json
// 1. Spawn with pty=True (sudo refuses to read from a non-TTY stdin)
ssh_spawn({
  "command": "sudo -S -p '' systemctl restart nginx",
  "pty": true
})
→ {"ok": true, "job_id": "b77d14", ...}

// 2. Feed the password
ssh_send_stdin({"job_id": "b77d14", "data": "your-sudo-password"})
→ {"ok": true, "bytes_written": 20, "newline_appended": true, ...}

// 3. Tail for output
ssh_tail({"job_id": "b77d14", "wait_ms": 5000, "stream": "both"})
```

Notes:
- `sudo -S` reads password from stdin.
- `-p ''` suppresses the prompt string (which would otherwise mix into stdout).
- `pty=true` is required — sudo refuses piped stdin on most distros.
- `ssh_send_stdin` appends `\n` by default (what sudo needs); pass `newline: false` for raw bytes.

The password itself is NEVER logged — only its byte count. Safe to use in environments with audited MCP transcripts.

### Feeding a REPL

```json
ssh_spawn({"command": "python3 -i -u", "pty": true, "label": "python-repl"})
→ job_id "c3ef22"

ssh_send_stdin({"job_id": "c3ef22", "data": "x = 2 + 2"})
ssh_send_stdin({"job_id": "c3ef22", "data": "print(x)"})
ssh_tail({"job_id": "c3ef22", "wait_ms": 2000})
// → "4" in stdout

ssh_send_stdin({"job_id": "c3ef22", "data": "exit()"})
```

### Ctrl-C / Ctrl-D via control characters

```json
// Ctrl-C (SIGINT via line discipline)
ssh_send_stdin({"job_id": "c3ef22", "data": "\u0003", "newline": false})

// Ctrl-D (EOF)
ssh_send_stdin({"job_id": "c3ef22", "data": "\u0004", "newline": false})
```

For a cleaner kill, use `ssh_signal` instead. The control-character path is for when you specifically want the pty's line discipline to handle it (e.g. a full-screen TUI).

### Closing stdin (EOF)

```json
ssh_spawn({"command": "wc -l", "label": "line-count"})
→ job_id "d4a8f9"

ssh_send_stdin({"job_id": "d4a8f9", "data": "line one\nline two\nline three"})
ssh_send_stdin({"job_id": "d4a8f9", "data": "", "newline": false, "close_stdin": true})
ssh_tail({"job_id": "d4a8f9", "wait_ms": 2000})
// → "3"  (wc exits after seeing EOF)
```

`close_stdin: true` shuts the write half of the channel, signaling EOF to the remote. After that, further `ssh_send_stdin` calls return `error.kind="channel_closed"`.

---

## `ssh_list_jobs` + `ssh_remove_job` — registry hygiene

### List everything running

```json
ssh_list_jobs({})
→ {"ok": true, "jobs": [
     {"job_id": "a3f8b2", "host": "prod", "cmd": "python parser.py",
      "label": "nightly-parse", "started_at": 1737123400.12,
      "finished_at": null, "exit_status": null, "status": "running",
      "pid": 830462, "pty": false,
      "stdout_lines": 1247, "stderr_lines": 3},
     ...
   ],
   "total": 1, "host_filter": null, ...}
```

### Running jobs only

```json
ssh_list_jobs({"include_finished": false})
```

Useful before `ssh_spawn` when you want to check the per-host cap isn't about to trip.

### Filter by host

```json
ssh_list_jobs({"host": "stage"})
```

Accepts either an alias or a raw address.

### Remove finished jobs

```json
ssh_remove_job({"job_id": "a3f8b2"})
→ {"ok": true, "removed": true, "was_running": false, "forced": false, ...}
```

Idempotent: removing an already-gone id returns `removed: false` without error.

### Force-remove a running job

Running jobs require explicit `force: true`:

```json
ssh_remove_job({"job_id": "a3f8b2"})
→ {"ok": false, "error": {"kind": "still_running",
   "message": "job 'a3f8b2' is still running; signal it first or pass force=True to remove anyway"}}

ssh_remove_job({"job_id": "a3f8b2", "force": true})
→ {"ok": true, "removed": true, "was_running": true, "forced": true, ...}
```

Note: `force: true` closes the SSH channel but does NOT guarantee the remote process dies — for that, `ssh_signal("KILL")` first, then `ssh_remove_job`.

### Finished-job reaper

Finished jobs automatically get reaped after `limits.reap_finished_after_sec` (default 600 s = 10 min). Until then `ssh_tail` can still fetch their output and `ssh_list_jobs` shows them with `status="finished"`. Explicit `ssh_remove_job` just cuts that window short.

---

## `ssh_upload` + `ssh_download` — SFTP

Binary-safe file transfer. Never use `cat > file <<EOF` over `ssh_exec` for anything bigger than a short config snippet.

### Upload a script and make it executable

```json
ssh_upload({
  "local_path": "/home/me/deploy.sh",
  "remote_path": "/opt/app/deploy.sh",
  "mode": 493
})
→ {"ok": true, "bytes": 1834, "sha256": "3f...", "mode_set": 493, ...}
```

`493` is `0o755` in decimal. The response's `sha256` matches the local file; compute yours and compare if you want paranoia-grade integrity.

### Upload to a directory (scp-style)

If `remote_path` is an existing directory, the local filename is appended:

```json
ssh_upload({"local_path": "/home/me/config.toml", "remote_path": "/etc/myapp/"})
// lands at /etc/myapp/config.toml
```

### Download a log file

```json
ssh_download({
  "remote_path": "/var/log/nginx/access.log",
  "local_path": "/tmp/nginx-access.log"
})
→ {"ok": true, "bytes": 2841920, "sha256": "88...", "duration_ms": 3142, ...}
```

Parent directories auto-created locally. Default cap is 100 MiB.

### Pull a bigger file

```json
ssh_download({
  "remote_path": "/var/backups/db.dump",
  "local_path": "/tmp/db.dump",
  "max_bytes": 524288000   // 500 MiB
})
```

Hard ceiling is 1 GiB regardless of what you pass.

### Auto-mkdir on upload

Parent directories are created recursively on the remote — you don't need to precheck:

```json
ssh_upload({
  "local_path": "/tmp/data.json",
  "remote_path": "/opt/app/data/processed/2026/04/18/data.json"
})
// /opt/app/data/processed/2026/04/18/ auto-created
```

### Atomic rename

Both upload and download write to `<path>.partial` first, then atomic-rename. A failed transfer never leaves a half-written file where downstream tooling would pick it up:

- Upload: `remote_path.partial` → `posix_rename` → `remote_path`.
- Download: `local_path.partial` → `os.replace` → `local_path`.

A `.partial` file lying around post-failure is a deliberate debug artifact; inspect it with `ssh_exec "ls -la …"` or just let the next run overwrite it.

### Why not `cat > file <<EOF`

- Binary files get corrupted (nulls, CRLF translation, shell escaping).
- Large files blow past sshd's line-length limits on many builds.
- No integrity check without manual `sha256sum` comparison.
- No atomic rename — a killed session leaves a partial target file.

SFTP solves all four. Use it.

---

## `ssh_list_hosts` — multi-host discovery

```json
ssh_list_hosts({})
→ {"ok": true, "hosts": [
     {"alias": "prod", "host": "1.2.3.4", "port": 22, "user": "root",
      "auth": "password_env", "password_env": "PROD_PASS",
      "key": null, "key_passphrase_env": null,
      "connected": true, "active_jobs": 2, "is_default": true},
     {"alias": "stage", "host": "10.0.0.5", "port": 22, "user": "deploy",
      "auth": "key", "password_env": null,
      "key": "~/.ssh/stage_ed25519", "key_passphrase_env": null,
      "connected": false, "active_jobs": 0, "is_default": false}
   ],
   "total": 2, "default_host": "prod", ...}
```

Use it to:
- Confirm startup config matches intent (did my `--host` flag really land?).
- Check `active_jobs` before `ssh_spawn` — don't trip the per-host cap.
- Discover aliases when jumping into an existing session where you don't know what's configured.

**Never contains secrets.** Only the env var *names* and key file *paths* appear. Password values are resolved only at SSH handshake time.

---

## Canonical polling loop

The pattern every agent should use for long jobs. Pseudo-code (real clients express this in English or tool-chain DSLs):

```python
spawn = ssh_spawn({"command": "python -u parser.py", "label": "parser-run"})
if not spawn["ok"]:
    handle_error(spawn["error"])
    return
job_id = spawn["job_id"]

cursor = 0
while True:
    r = ssh_tail({
        "job_id": job_id,
        "since_line_no": cursor,
        "wait_ms": 5000,
        "max_lines": 500,
        "stream": "both"
    })
    if not r["ok"]:
        break  # job was reaped or the server restarted

    for line in r["lines"]:
        display(line["text"])      # stream to user
    cursor = r["last_line_no"]

    if r["buffer_truncated"]:
        log_warning("tail fell behind; some lines lost")

    if not r["still_running"]:
        display(f"exit={r['exit_status']} status={r['status']}")
        break

ssh_remove_job({"job_id": job_id})
```

Key properties:
- `wait_ms=5000` means the loop never spins faster than once every ~5 seconds when there's no output.
- `since_line_no=last_line_no` means each poll returns only the new lines.
- The loop exits cleanly on `still_running=false`; no missed exit.

---

## Patterns across tools

### Structured errors

Every tool returns `{"ok": bool, ..., "error": null | {"kind": str, "message": str}}`. Failures are *folded* into the normal response shape rather than raising, so the agent pattern-matches once:

```python
r = ssh_exec({"command": "some-cmd"})
if r["ok"]:
    use(r["stdout"])
else:
    if r["error"]["kind"] == "connect":
        retry_or_bail()
    elif r["error"]["kind"] == "config":
        report_typo_to_user()
    else:
        log(r["error"]["message"])
```

Common `kind` values:
- `config` — bad host alias, empty path, invalid arg.
- `connect` — SSH handshake failed.
- `ssh` — paramiko raised an SSHException.
- `bad_param` — validation error (unknown signal name, payload too large).
- `not_found` — unknown job id.
- `still_running` — tried to remove a live job without `force=true`.
- `remote_io` — SFTP error (file not found, too large, permission denied).
- `local_io` — local file system error on upload/download.
- `delivery_failed` — `ssh_signal` couldn't deliver via either path.
- `no_pid` — signal requested PID fallback but the spawn wrapper didn't capture one.
- `capacity` — `max_jobs_per_host` hit.
- `channel_closed` — `ssh_send_stdin` after a previous `close_stdin=true`.
- `unexpected` — catch-all. Always logged at WARNING server-side.

### `host` argument

Every tool that hits a remote accepts an optional `host` to override the default. Works the same across `ssh_exec`, `ssh_spawn`, `ssh_upload`, `ssh_download`. Omitting it uses `default_host`.

### `duration_ms`

`ssh_exec`, `ssh_upload`, `ssh_download` all include `duration_ms` — a wall-clock measurement of just the operation, not the full round-trip. Handy for back-of-envelope performance comparisons across hosts.

### `label`

Optional human tag on `ssh_spawn`. Echoed by `ssh_list_jobs`. Use it when you have several concurrent jobs so you (and the agent) can tell them apart without tracking UUIDs:

```json
ssh_spawn({"command": "python train.py --gpu 0", "label": "train-gpu0"})
ssh_spawn({"command": "python train.py --gpu 1", "label": "train-gpu1"})
ssh_spawn({"command": "tensorboard --logdir runs/", "label": "tensorboard"})
```

---

## See also

- [`../README.md`](../README.md) — installation and MCP client setup.
- [`CONFIG.md`](./CONFIG.md) — full CLI + TOML reference.
- [`TROUBLESHOOTING.md`](./TROUBLESHOOTING.md) — common failure modes with fixes.
- [`../SPEC.md`](../SPEC.md) — full technical spec.
# Configuration reference

Complete reference for every way to configure `mcp-ssh-live`: CLI flags, TOML config file, environment variables, and how they interact.

---

## Precedence

From lowest to highest — later sources override earlier ones:

1. Built-in defaults (shown in each section below).
2. TOML config file — `~/.config/mcp-ssh-live/config.toml` by default, or the path given to `--config`.
3. Environment variables — currently only `--password-env` / `--key-passphrase-env` values, plus `FASTMCP_DISABLE_VERSION_CHECK`.
4. CLI flags.

This means a CLI `--host` will always win over a TOML `[hosts.*]` with the same alias, and a TOML file that defines `default_host = "prod"` will override the built-in "use the only configured host" fallback.

---

## CLI flags

Run `mcp-ssh-live --help` to see the live version of this table.

### Target

| Flag | Default | Description |
|---|---|---|
| `--host [ALIAS=]HOST[:PORT]` | — | Remote host. Repeatable for multi-host setups. Accepted forms: `1.2.3.4`, `1.2.3.4:2222`, `prod=1.2.3.4`, `prod=1.2.3.4:2222`. At least one required unless a TOML config file provides them. |
| `--user`, `-u` | `root` | Remote username. Applies to every `--host` entry without its own per-entry user (see TOML for per-host users). |
| `--alias NAME` | — | Short name for the single `--host` entry. Ignored when multiple `--host` flags are given — use the `alias=host` form in the `--host` value instead. |
| `--default-host NAME` | first (if only one) | Which alias tools use when their `host` argument is omitted. Required only when two or more hosts are configured without an obvious default. |

### Auth

| Flag | Default | Description |
|---|---|---|
| `--password-env ENV_VAR` | — | Name of the environment variable holding the SSH password. The *name* goes on the command line; the *value* is read from `os.environ` at connect time. Preferred over any inline-password alternative (which doesn't exist, on purpose — passwords never go on argv). |
| `--key PATH` | — | Path to a private key file. Tilde expansion applied. Mutually exclusive with `--password-env`. |
| `--key-passphrase-env ENV_VAR` | — | Env var name holding a key passphrase, for encrypted private keys. |

If neither `--password-env` nor `--key` is given, paramiko falls back to the SSH agent and default key locations (`~/.ssh/id_rsa`, `id_ed25519`, etc.). This is **agent mode**; `ssh_list_hosts` reports it as `auth="agent"`.

### Host key verification

| Flag | Default | Description |
|---|---|---|
| `--known-hosts PATH` | paramiko system default | Explicit known_hosts file. Overrides both the system and user default locations. |
| `--insecure-auto-add` | `false` | Auto-accept unknown host keys (paramiko's `AutoAddPolicy`). **Vulnerable to MITM on first connect.** Use only for ephemeral dev boxes. |

The known_hosts file is loaded in memory only; this process never writes to it. If you use `--insecure-auto-add`, the accepted key is trusted for the lifetime of the server process and forgotten on restart (TOFU per session).

### Config file

| Flag | Default | Description |
|---|---|---|
| `--config PATH`, `-c PATH` | `~/.config/mcp-ssh-live/config.toml` if it exists, else skipped | Explicit TOML config file path. Tilde expansion applied. |

### Disk log mirror

| Flag | Default | Description |
|---|---|---|
| `--log-dir PATH` | off | Opt-in directory where every spawned job's stdout/stderr is mirrored to `<log_dir>/<job_id>.log` in the `<iso_ts> <stream> <text>` line format. Parent directories auto-created. A broken log dir (e.g. a file where a dir was expected) degrades silently to in-memory-only with a warning — it never takes a job down. |

### Logging

| Flag | Default | Description |
|---|---|---|
| `--log-level LEVEL` | `INFO` | Python log level for this process's own stderr output. `DEBUG`, `INFO`, `WARNING`, `ERROR`. Stdout is reserved for MCP JSON-RPC; these logs always go to stderr. |

### Version

| Flag | Description |
|---|---|
| `--version` | Print the package version and exit. |

---

## TOML config file

Defaults live at `~/.config/mcp-ssh-live/config.toml`. Override with `--config`.

### Full example

```toml
# Name of the default host for tool calls that omit the `host` argument.
# Must match one of the aliases below, or be omitted when only one host
# is configured (in which case that host is the implicit default).
default_host = "prod"

# ---------------------------------------------------------------------------
# Hosts — one [hosts.<alias>] block per target.
# The alias is what tools see when they pick a host.
# ---------------------------------------------------------------------------

[hosts.prod]
host = "1.2.3.4"
port = 22                       # optional, default 22
user = "root"
password_env = "PROD_PASS"      # env var NAME, not the password itself

[hosts.stage]
host = "10.0.0.5"
user = "deploy"
key = "~/.ssh/stage_ed25519"    # mutually exclusive with password_env
key_passphrase_env = "STAGE_KEY_PASS"   # optional, for encrypted keys

[hosts.backup]
host = "backup.example.com"
port = 2222
user = "backup-svc"
# No auth fields → agent mode (paramiko uses ~/.ssh/id_* + ssh-agent)

# ---------------------------------------------------------------------------
# Resource caps.
# ---------------------------------------------------------------------------

[limits]
ring_buffer_lines = 10000       # per stream, per job
max_jobs_per_host = 50
max_inline_chars = 65536        # cap on ssh_exec stdout/stderr payload size
reap_finished_after_sec = 600   # how long finished jobs stay in ssh_list_jobs
exec_timeout_ms = 60000         # default ssh_exec wall-clock timeout
reconnect_retries = 3           # how many retries on SSHConnectError
reconnect_delay_sec = 2.0       # fixed delay between reconnect attempts

# ---------------------------------------------------------------------------
# Server-level knobs (host-key policy, log mirror).
# ---------------------------------------------------------------------------

[server]
insecure_auto_add = false               # set true only for dev
known_hosts = "~/.ssh/known_hosts"      # optional; paramiko default if omitted
log_dir = "~/.cache/mcp-ssh-live/logs"  # opt-in disk mirror for ssh_spawn jobs
```

### `[hosts.<alias>]` table

| Key | Required | Default | Description |
|---|---|---|---|
| `host` | yes | — | IP address or DNS name of the remote. |
| `port` | no | `22` | TCP port. |
| `user` | no | `"root"` | Remote username. |
| `password` | no | — | Literal password. **Strongly discouraged** — use `password_env` instead. Present so tests can inject a fixed value without touching `os.environ`. |
| `password_env` | no | — | Name of the env var holding the password. The actual value is resolved only at SSH handshake time. Never leaks through `ssh_list_hosts`. |
| `key` | no | — | Path to a private key. Tilde expansion applied. Mutually exclusive with password. |
| `key_passphrase_env` | no | — | Env var name holding the passphrase for an encrypted key. |

An auth stanza must be exactly one of: `password` / `password_env` / `key` / none (= agent). Supplying both `password_env` and `key` is a config error at startup.

### `[limits]` table

Every field is optional; defaults match what's shown in the example.

| Key | Default | Description |
|---|---|---|
| `ring_buffer_lines` | `10000` | Hard cap on retained lines per stream per job. Oldest lines silently evicted; `ssh_tail` returns `buffer_truncated=true` when a caller's cursor has fallen off the back. |
| `max_jobs_per_host` | `50` | `ssh_spawn` returns `error.kind="capacity"` when a new job would push a host over this. |
| `max_inline_chars` | `65536` | Truncation cap for `ssh_exec` stdout/stderr. Larger jobs should use `ssh_spawn` + `ssh_tail`. |
| `reap_finished_after_sec` | `600` | How long finished jobs remain in the registry (and therefore visible to `ssh_list_jobs` / `ssh_tail`) after their `exit_status` lands. |
| `exec_timeout_ms` | `60000` | Default wall-clock timeout for `ssh_exec` when the caller doesn't pass `timeout_ms`. Timeout triggers SIGTERM → 5 s grace → SIGKILL. |
| `reconnect_retries` | `3` | How many times `SSHConnection.connect_with_retries` retries after a `SSHConnectError`. Total attempts = `retries + 1`. Non-SSH errors (e.g. `ValueError` from bad config) propagate immediately. |
| `reconnect_delay_sec` | `2.0` | Fixed delay between reconnect attempts. No exponential backoff — optimized for "server just rebooted" more than "long outage". |

### `[server]` table

| Key | Default | Description |
|---|---|---|
| `insecure_auto_add` | `false` | Equivalent to the `--insecure-auto-add` CLI flag. |
| `known_hosts` | paramiko default | Path to a known_hosts file. Tilde expansion applied. |
| `log_dir` | — | Path to the opt-in disk mirror directory (equivalent to `--log-dir`). |

### `default_host` key

Top-level string. Must match one of the `[hosts.<alias>]` aliases. Ignored (with a warning) if the alias doesn't exist. Leave unset when only one host is configured — the solo host becomes the implicit default.

---

## Environment variables

`mcp-ssh-live` reads env vars only for three things:

| Variable | Who reads it | Effect |
|---|---|---|
| Whatever you named with `--password-env` | `HostConfig.resolve_password()` | The SSH password itself. Read at connect time, never stored, never logged. |
| Whatever you named with `--key-passphrase-env` | `HostConfig.resolve_key_passphrase()` | Passphrase for an encrypted private key. Same no-storage / no-logging rules. |
| `FASTMCP_DISABLE_VERSION_CHECK` | FastMCP itself | When `=1`, FastMCP skips its startup HTTPS request to `pypi.org`. Recommended — speeds up cold start and avoids timeouts on restricted networks. |

No other variables are read. In particular there is **no** `MCP_SSH_LIVE_*` magic — the env-var footprint is deliberately tiny so secrets never end up in places you didn't explicitly name.

---

## Multi-host examples

### Two hosts on the CLI

```bash
mcp-ssh-live \
  --host prod=1.2.3.4:22 --user root --password-env PROD_PASS \
  --host stage=10.0.0.5  --user deploy --key ~/.ssh/stage_ed25519 \
  --default-host prod
```

Gotcha: `--user` / `--password-env` / `--key` on the CLI apply to **all** `--host` entries that don't override them. When the hosts need different users or auth methods, put them in a TOML file instead.

### Three hosts via TOML

```toml
default_host = "prod"

[hosts.prod]
host = "prod.example.com"
user = "root"
password_env = "PROD_PASS"

[hosts.stage]
host = "stage.example.com"
user = "deploy"
key = "~/.ssh/stage_ed25519"

[hosts.backup]
host = "backup.example.com"
port = 2222
user = "backup-svc"
key = "~/.ssh/backup_ed25519"
```

```bash
mcp-ssh-live --config ~/.config/mcp-ssh-live/config.toml
```

Tool calls pick a host by alias:

```
ssh_spawn(command="python parser.py", host="prod")
ssh_upload(local_path="/etc/nginx.conf", remote_path="/tmp/", host="stage")
ssh_list_jobs(host="prod", include_finished=false)
```

Omitting `host` uses `default_host` (`"prod"` here).

### CLI on top of TOML

CLI flags override the TOML file when they collide. Common pattern: TOML file defines the full production topology; CLI injects a temporary host for a one-off task without editing the file:

```bash
mcp-ssh-live \
  --config ~/.config/mcp-ssh-live/config.toml \
  --host scratch=172.30.0.1 \
  --user ubuntu \
  --password-env SCRATCH_PASS
```

The TOML hosts stay intact; `scratch` is added. `default_host` from TOML remains in effect unless overridden with `--default-host`.

---

## Validating your config

Every config is validated at server startup. In **credential-free mode** (no `--host` flags, no TOML) the server starts with an empty host list — this is normal. Hosts are added at runtime via `ssh_connect`.

If you use pre-configured hosts, common failure messages:

| Error | Cause |
|---|---|
| `No hosts configured. Provide --host or a TOML config with [hosts.*].` | Empty host list. |
| `host 'prod': one of password, password_env, or key is required` | A `[hosts.prod]` block with no auth stanza (except when you actually want agent mode — in which case pass `--log-level DEBUG` and confirm paramiko picks up your agent). |
| `host 'prod': key file does not exist: /home/you/.ssh/stage_key` | `key` path is wrong or the file has different permissions. |
| `default_host='foo' not found in hosts (available: ['prod', 'stage'])` | Typo in `default_host`. |
| `--host aliases must be unique; duplicate: 'prod'` | Two `--host prod=…` on the CLI. Use different aliases. |

Warnings (not fatal, logged at `WARNING`):

| Warning | Cause |
|---|---|
| `Host 'prod': password_env='PROD_PASS' is not set in environment` | You referenced an env var that isn't set. Paramiko will fail at connect time with an auth error. Fix it before the first tool call. |
| `host 'prod': key file /home/you/.ssh/stage_key has permissive mode 0644 (recommend 0600)` | Private key is world-readable. OpenSSH would refuse it; paramiko doesn't care but the warning is a nudge. |

---

## Per-tool overrides

A few tool arguments override config on a per-call basis. They don't mutate the server's config — just the single request.

| Tool argument | Overrides config | Notes |
|---|---|---|
| `host` on any tool | `default_host` | Accepts either an alias or a raw address that matches a configured host. |
| `timeout_ms` on `ssh_exec` | `limits.exec_timeout_ms` | Per-call wall-clock budget. `0` or negative → no timeout. |
| `max_lines` on `ssh_tail` | `500` default | Capped at `10000` server-side. |
| `wait_ms` on `ssh_tail` / `ssh_signal` | `0` default | Capped at `60000` / `30000` respectively. |
| `max_bytes` on `ssh_upload` / `ssh_download` | `100 MiB` default | Hard ceiling `1 GiB`. |
| `mode` on `ssh_upload` | no chmod | Octal POSIX mode bits applied via SFTP `chmod` after upload. |

---

## See also

- [`../README.md`](../README.md) — installation and MCP client setup.
- [`USAGE.md`](./USAGE.md) — real-world per-tool examples.
- [`TROUBLESHOOTING.md`](./TROUBLESHOOTING.md) — common failure modes.
- [`../SPEC.md`](../SPEC.md) — full technical spec, JSON schemas for every tool.
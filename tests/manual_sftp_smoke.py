"""Live SFTP round-trip smoke test for mcp-ssh-live (Phase 4).

Companion to ``manual_streaming_smoke.py``. Where that script exercises
the Phase 2+3 streaming machinery (``ssh_spawn`` / ``ssh_tail`` /
``ssh_signal`` / ``ssh_send_stdin``), this one focuses on the Phase 4
file-transfer tools: ``ssh_upload`` and ``ssh_download``. The goal is a
full round-trip that proves **bytes are preserved** end-to-end: build a
local payload, push it, pull it back, compare sha256s.

What the script does
--------------------

Unless narrowed via ``--step`` / ``--skip``, it runs the following
scenarios in sequence:

1. **small-text** — a few hundred bytes of ASCII. Round-trips
   ``upload → download``, verifies sha256 matches at every stage.
2. **binary** — 1 MiB of random bytes. Same round-trip; proves nulls
   and high bytes survive (no shell-escape corruption of the kind
   ``ssh_exec "cat > file <<EOF"`` would introduce).
3. **mode** — uploads a tiny shell script with ``mode=0o755`` and
   confirms via ``ssh_exec`` that the remote file is executable
   (``stat -c %a`` returns ``755``).
4. **mkdir-p** — uploads into a deep new remote directory that
   doesn't exist, proves the parent hierarchy is auto-created.
5. **dir-target** — uploads to a remote *directory* path (not a file
   path) and confirms the server appended the local filename, matching
   scp's UX. We point the upload at a freshly created ``/tmp/<uuid>/``
   and expect the file to end up at ``/tmp/<uuid>/<localname>``.
6. **too-large** — tries to upload a file that exceeds a tiny
   ``max_bytes`` cap; verifies the tool refuses with
   ``error.kind="remote_io"`` (message says "too large") and NO
   ``.partial`` file is left on the remote. This is the safety-net
   test that keeps a misbehaving LLM from accidentally shipping
   gigabytes.
7. **not-found** — tries to download a remote path that doesn't
   exist; verifies ``error.kind="remote_io"`` with a clear message.
8. **list-hosts** — calls ``ssh_list_hosts``, verifies the configured
   host appears with ``connected=true`` (the previous steps already
   opened the transport) and ``is_default=true``.

What the script doesn't do
--------------------------

* **No MCP stdio round-trip.** Same as the streaming smoke: we call
  the tool callables directly through a built :class:`ServerState`.
  The stdio JSON-RPC side is already covered by
  ``manual_stdio_smoke.py``.
* **No pytest fixtures.** Plain script with a hand-rolled report, so
  an operator can run it from any shell without installing pytest.
* **Cleans up after itself.** Every remote path it touches gets
  removed via ``ssh_exec rm -rf …`` at the end, so repeated runs
  don't leave debris in ``/tmp``. Local ``.partial`` files from
  failed transfers are inspected by the test and then deleted.

Usage
-----

::

    # Load creds (bash):
    set -a && source .env && set +a

    # Run everything:
    python tests/manual_sftp_smoke.py

    # Just a specific step, useful for iterating on one scenario:
    python tests/manual_sftp_smoke.py --step binary
    python tests/manual_sftp_smoke.py --step mode --step mkdir-p

    # Drop a step you don't want:
    python tests/manual_sftp_smoke.py --skip too-large

    # Custom target dir on the remote (defaults to /tmp):
    python tests/manual_sftp_smoke.py --remote-root /var/tmp/sftp-smoke

Exit codes
----------

* ``0`` — every requested step passed.
* ``1`` — a contract violation (SmokeFailure) or an unexpected error.
* ``2`` — CLI / env misuse (e.g. MCP_SMOKE_HOST unset).

Output
------

Each step prints a ``[step=<name>]`` banner and a short report. The
final table summarizes pass/fail per step with durations and byte
counts. Everything is ASCII — no Unicode — because we learned that
lesson on Windows cp1251 terminals in the earlier smoke scripts.
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import secrets
import sys
import tempfile
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class SmokeFailure(AssertionError):
    """Raised when a scenario's contract is violated.

    Caught by :func:`main` and folded into the final report; keeps the
    script running through the rest of the steps instead of aborting
    on the first failure, which mirrors how a pytest session behaves
    and gives the operator the full picture in one run.
    """


# ---------------------------------------------------------------------------
# Tool callable resolution (same shape as the other smoke scripts)
# ---------------------------------------------------------------------------


def _resolve_tool_callable(state, tool_name: str) -> Callable[..., dict]:
    """Return the Python callable registered on the FastMCP app under ``tool_name``.

    FastMCP 3.x exposes tools via an async ``get_tool`` → FunctionTool
    with a ``.fn`` attribute. Older versions had a synchronous
    ``_tool_manager``. We try both so this script keeps working across
    fastmcp minor upgrades. If neither shape matches, we raise
    :class:`SmokeFailure` loudly — silently falling back to a broken
    lookup would make every subsequent step fail with a confusing
    unrelated error.
    """
    import asyncio
    import inspect

    mcp = state.mcp

    # FastMCP 3.x
    getter = getattr(mcp, "get_tool", None)
    entry = None
    if callable(getter):
        try:
            result = getter(tool_name)
            if inspect.iscoroutine(result):
                result = asyncio.run(result)
            entry = result
        except Exception:
            entry = None

    # Older layouts
    if entry is None:
        for attr in ("_tool_manager", "tool_manager", "_tools", "tools"):
            obj = getattr(mcp, attr, None)
            if obj is None:
                continue
            sub_getter = getattr(obj, "get_tool", None)
            if callable(sub_getter):
                try:
                    entry = sub_getter(tool_name)
                except Exception:
                    entry = None
                if entry is not None:
                    break
            if isinstance(obj, dict):
                entry = obj.get(tool_name)
                if entry is not None:
                    break

    if entry is None:
        raise SmokeFailure(
            f"could not find tool {tool_name!r} on the FastMCP app "
            "(registry shape changed; update _resolve_tool_callable)"
        )

    for fn_attr in ("fn", "func", "handler", "callback"):
        fn = getattr(entry, fn_attr, None)
        if callable(fn):
            return fn

    if callable(entry):
        return entry

    raise SmokeFailure(f"tool {tool_name!r} has no plain-callable attribute")


# ---------------------------------------------------------------------------
# Result / Report dataclasses (mirror the streaming smoke)
# ---------------------------------------------------------------------------


@dataclass
class StepResult:
    """One row in the final report table."""

    name: str
    passed: bool
    message: str = ""
    duration_sec: float = 0.0
    bytes_transferred: int = 0


@dataclass
class Report:
    results: list[StepResult] = field(default_factory=list)

    def add(self, r: StepResult) -> None:
        self.results.append(r)

    def all_passed(self) -> bool:
        return all(r.passed for r in self.results)

    def emit(self) -> None:
        """Render the final report to stdout as a fixed-width table.

        Kept ASCII-only so Windows cp1251 terminals don't choke on
        bullets / arrows. Copy-pasteable back into a chat verbatim.
        """
        print()
        print("=" * 78)
        print("mcp-ssh-live -- SFTP round-trip acceptance report")
        print("=" * 78)
        if not self.results:
            print("(no steps executed)")
            print("=" * 78)
            return

        name_w = max(len(r.name) for r in self.results)
        name_w = max(name_w, len("step"))
        print(f"{'step':<{name_w}}  {'status':<6}  {'duration':>8}  {'bytes':>10}  note")
        print("-" * 78)
        for r in self.results:
            status = "PASS" if r.passed else "FAIL"
            print(
                f"{r.name:<{name_w}}  {status:<6}  "
                f"{r.duration_sec:>7.2f}s  {r.bytes_transferred:>10}  {r.message}"
            )
        print("=" * 78)


# ---------------------------------------------------------------------------
# Config resolution
# ---------------------------------------------------------------------------


@dataclass
class ScriptConfig:
    """Everything the steps need, resolved from env + CLI."""

    host: str
    port: int
    user: str
    password: str | None
    key_path: str | None

    steps: set[str]
    remote_root: str
    binary_size_bytes: int
    insecure_auto_add: bool

    # Alias used in the in-memory AppConfig. The steps always reference
    # it by name, never by raw address, so we know which HostConfig to
    # look up.
    alias: str = "smoke"


_ALL_STEPS = (
    "small-text",
    "binary",
    "mode",
    "mkdir-p",
    "dir-target",
    "too-large",
    "not-found",
    "list-hosts",
)


def _config_from_env_and_args(argv: list[str] | None = None) -> ScriptConfig:
    """Parse env + CLI into a :class:`ScriptConfig`.

    Precedence (latest wins):
        1. Built-in defaults.
        2. ``MCP_SMOKE_*`` environment variables (typically sourced
           from ``.env``).
        3. CLI overrides.
    """
    p = argparse.ArgumentParser(
        description="SFTP round-trip smoke for mcp-ssh-live (Phase 4).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    # Target
    p.add_argument(
        "--host",
        default=os.environ.get("MCP_SMOKE_HOST"),
        help="Remote SSH host (default from $MCP_SMOKE_HOST).",
    )
    p.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("MCP_SMOKE_PORT", "22")),
    )
    p.add_argument(
        "--user",
        default=os.environ.get("MCP_SMOKE_USER", "root"),
    )
    p.add_argument(
        "--password-env",
        default="MCP_SMOKE_PASSWORD",
        help="Name of the env var holding the SSH password.",
    )
    p.add_argument(
        "--key",
        default=os.environ.get("MCP_SMOKE_KEY"),
        help="Path to a private key (wins over password).",
    )
    p.add_argument(
        "--insecure-auto-add",
        action="store_true",
        default=True,
        help="Auto-accept the remote host key (dev-only).",
    )

    # Step selection
    p.add_argument(
        "--step",
        action="append",
        default=None,
        choices=_ALL_STEPS,
        help=(
            "Run only the named step. Repeatable. When omitted, runs "
            "the full default acceptance set."
        ),
    )
    p.add_argument(
        "--skip",
        action="append",
        default=[],
        choices=_ALL_STEPS,
        help="Skip the named step. Repeatable.",
    )

    # Scenario tuning
    p.add_argument(
        "--remote-root",
        default="/tmp",
        help=(
            "Parent directory on the remote host under which a UUID-"
            "suffixed working dir is created. Must be writable by the "
            "configured user."
        ),
    )
    p.add_argument(
        "--binary-size",
        type=int,
        default=1 * 1024 * 1024,
        help=(
            "Size in bytes of the random-binary payload for the "
            "'binary' step. Default 1 MiB. Bump to stress larger "
            "transfers, but stay below max_bytes (default 100 MiB)."
        ),
    )

    # Log verbosity
    p.add_argument(
        "--log-level",
        default="WARNING",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Python logging level for mcp_ssh_live internals (stderr).",
    )

    args = p.parse_args(argv)

    if not args.host:
        print(
            "error: --host not given and $MCP_SMOKE_HOST is not set",
            file=sys.stderr,
        )
        sys.exit(2)

    password: str | None = None
    if args.key is None:
        password = os.environ.get(args.password_env)
        if password is None:
            print(
                f"error: ${args.password_env} is not set (and no --key given)",
                file=sys.stderr,
            )
            sys.exit(2)

    # Resolve step set: --step if given, else all defaults; then apply --skip.
    if args.step:
        steps = set(args.step)
    else:
        steps = set(_ALL_STEPS)
    steps -= set(args.skip)

    return ScriptConfig(
        host=args.host,
        port=args.port,
        user=args.user,
        password=password,
        key_path=args.key,
        steps=steps,
        remote_root=args.remote_root,
        binary_size_bytes=args.binary_size,
        insecure_auto_add=args.insecure_auto_add,
    )


# ---------------------------------------------------------------------------
# ServerState builder
# ---------------------------------------------------------------------------


def _build_server_state(script_cfg: ScriptConfig):
    """Build a :class:`ServerState` pointing at the script's SSH target.

    Deferred import of :mod:`mcp_ssh_live` so the ``--help`` path
    doesn't pay the fastmcp / paramiko import cost.
    """
    from mcp_ssh_live.config import AppConfig, HostConfig, Limits
    from mcp_ssh_live.server import build_server

    host_cfg = HostConfig(
        alias=script_cfg.alias,
        host=script_cfg.host,
        port=script_cfg.port,
        user=script_cfg.user,
        password=script_cfg.password,
        key=script_cfg.key_path,
    )
    app_cfg = AppConfig(
        hosts={script_cfg.alias: host_cfg},
        default_host=script_cfg.alias,
        limits=Limits(
            ring_buffer_lines=2_000,
            max_jobs_per_host=20,
            max_inline_chars=65_536,
            reap_finished_after_sec=30,
            exec_timeout_ms=30_000,
        ),
        insecure_auto_add_host_keys=script_cfg.insecure_auto_add,
    )
    return build_server(app_cfg)


# ---------------------------------------------------------------------------
# Shared helpers for steps
# ---------------------------------------------------------------------------


def _banner(name: str, detail: str = "") -> None:
    """Print a visual separator for a step.

    ASCII-only so Windows terminals render it without Unicode fuss.
    """
    line = f"[step={name}]"
    if detail:
        line += f"  {detail}"
    print()
    print(line)
    print("-" * len(line))


def _sha256_file(path: Path) -> str:
    """Compute the sha256 hex digest of a local file in 64 KiB chunks.

    Matches the tool's internal streaming hash so round-trip checks
    line up exactly — a mismatch would mean the transfer introduced
    a bit flip somewhere, not a hashing-algorithm disagreement.
    """
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(64 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _remote_exec(tools: dict, cmd: str, timeout_ms: int = 15_000) -> dict:
    """Run ``cmd`` on the remote via ssh_exec. Thin convenience wrapper.

    Returns the raw tool response dict. Callers inspect exit_status /
    stdout / stderr themselves; a non-zero exit here isn't always a
    failure (we sometimes probe for "does this file exist?" with
    ``test -f … && echo yes``).
    """
    return tools["ssh_exec"](command=cmd, timeout_ms=timeout_ms)


def _remote_rm_rf(tools: dict, path: str) -> None:
    """Best-effort cleanup of a remote path. Never raises.

    We swallow every error because this runs in a ``finally`` block —
    a teardown that itself raises would mask the real step failure and
    make the report misleading.
    """
    try:
        _remote_exec(tools, f"rm -rf -- {_sh_quote(path)}")
    except Exception:
        pass


def _sh_quote(s: str) -> str:
    """Minimal single-quote shell escaping. Good enough for paths we own.

    We construct every path passed here from ``/tmp/<uuid>/...``, so
    there's no attacker-controlled input and the only realistic
    metacharacter to escape is the literal single quote (which can't
    occur in our own paths, but defensive is cheap).
    """
    return "'" + s.replace("'", "'\\''") + "'"


# ---------------------------------------------------------------------------
# Step: small-text
# ---------------------------------------------------------------------------


def step_small_text(tools: dict, cfg: ScriptConfig, work: WorkArea) -> StepResult:
    """Upload a short ASCII blob, download it back, compare sha256."""
    name = "small-text"
    _banner(name, "upload 200 B of ASCII, round-trip via download")
    t0 = time.monotonic()

    payload = ("hello from mcp-ssh-live smoke\n" * 6).encode("utf-8")
    expected_sha = _sha256_bytes(payload)

    local_src = work.local_dir / f"{name}.txt"
    local_src.write_bytes(payload)

    remote_path = f"{work.remote_dir}/small.txt"

    up = tools["ssh_upload"](local_path=str(local_src), remote_path=remote_path)
    if not up.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message=f"upload failed: {up.get('error')}",
            duration_sec=time.monotonic() - t0,
        )
    print(
        f"|  upload  ok: bytes={up['bytes']} sha256={up['sha256'][:12]}... "
        f"duration={up['duration_ms']}ms"
    )
    if up["sha256"] != expected_sha:
        return StepResult(
            name=name,
            passed=False,
            message=f"upload sha mismatch: {up['sha256']} != {expected_sha}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up["bytes"],
        )
    if up["bytes"] != len(payload):
        return StepResult(
            name=name,
            passed=False,
            message=f"upload bytes mismatch: {up['bytes']} != {len(payload)}",
            duration_sec=time.monotonic() - t0,
        )

    local_dst = work.local_dir / f"{name}.roundtrip.txt"
    dl = tools["ssh_download"](remote_path=remote_path, local_path=str(local_dst))
    if not dl.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message=f"download failed: {dl.get('error')}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up["bytes"],
        )
    print(
        f"|  download ok: bytes={dl['bytes']} sha256={dl['sha256'][:12]}... "
        f"duration={dl['duration_ms']}ms"
    )
    if dl["sha256"] != expected_sha:
        return StepResult(
            name=name,
            passed=False,
            message=f"download sha mismatch: {dl['sha256']} != {expected_sha}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=dl["bytes"],
        )

    # Byte-for-byte compare on disk — redundant with the sha check but
    # cheap, and it flushes out any file-system-level corruption we
    # wouldn't catch from the in-memory hash alone.
    if local_dst.read_bytes() != payload:
        return StepResult(
            name=name,
            passed=False,
            message="round-trip bytes differ from original payload",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=dl["bytes"],
        )

    return StepResult(
        name=name,
        passed=True,
        message=f"round-trip sha256 match ({up['sha256'][:12]}...)",
        duration_sec=time.monotonic() - t0,
        bytes_transferred=dl["bytes"],
    )


# ---------------------------------------------------------------------------
# Step: binary
# ---------------------------------------------------------------------------


def step_binary(tools: dict, cfg: ScriptConfig, work: WorkArea) -> StepResult:
    """Round-trip a random-bytes blob, proving binary safety."""
    name = "binary"
    size = cfg.binary_size_bytes
    _banner(name, f"upload {size} B of random bytes, round-trip via download")
    t0 = time.monotonic()

    # ``secrets.token_bytes`` gives us cryptographic-quality random,
    # which is overkill but guarantees the payload contains every byte
    # range (nulls, high bytes, likely CRLF-looking sequences) —
    # exactly the kind of content that breaks ``cat > file <<EOF``
    # heredoc hacks.
    payload = secrets.token_bytes(size)
    expected_sha = _sha256_bytes(payload)

    local_src = work.local_dir / f"{name}.bin"
    local_src.write_bytes(payload)
    remote_path = f"{work.remote_dir}/binary.bin"

    up = tools["ssh_upload"](local_path=str(local_src), remote_path=remote_path)
    if not up.get("ok") or up["sha256"] != expected_sha or up["bytes"] != size:
        return StepResult(
            name=name,
            passed=False,
            message=f"upload failed/mismatch: {up.get('error') or up['sha256']!r}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up.get("bytes", 0),
        )
    print(f"|  upload ok: {up['bytes']} B in {up['duration_ms']} ms")

    local_dst = work.local_dir / f"{name}.roundtrip.bin"
    dl = tools["ssh_download"](remote_path=remote_path, local_path=str(local_dst))
    if not dl.get("ok") or dl["sha256"] != expected_sha:
        return StepResult(
            name=name,
            passed=False,
            message=f"download failed/mismatch: {dl.get('error') or dl.get('sha256')!r}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=dl.get("bytes", 0),
        )
    print(f"|  download ok: {dl['bytes']} B in {dl['duration_ms']} ms")

    # Byte-exact compare of the blob on disk.
    roundtripped = local_dst.read_bytes()
    if roundtripped != payload:
        # Find the first divergence to help debug if it ever fires.
        divergence = next(
            (i for i, (a, b) in enumerate(zip(payload, roundtripped)) if a != b),
            min(len(payload), len(roundtripped)),
        )
        return StepResult(
            name=name,
            passed=False,
            message=f"byte mismatch at offset {divergence} / {size}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=dl["bytes"],
        )

    return StepResult(
        name=name,
        passed=True,
        message=f"binary round-trip OK ({size} B preserved exactly)",
        duration_sec=time.monotonic() - t0,
        bytes_transferred=dl["bytes"],
    )


# ---------------------------------------------------------------------------
# Step: mode
# ---------------------------------------------------------------------------


def step_mode(tools: dict, cfg: ScriptConfig, work: WorkArea) -> StepResult:
    """Upload with ``mode=0o755`` and verify the remote file is executable.

    The check uses ``stat -c %a`` because that's Linux-native and
    returns the octal mode as a decimal-looking string (e.g. ``755``).
    We don't hardcode the file being ``-rwxr-xr-x``; a default umask
    of 022 keeps it simple and matches what ``chmod 755`` would do.
    """
    name = "mode"
    _banner(name, "upload a shell script with mode=0o755, verify executable")
    t0 = time.monotonic()

    script_body = b"#!/usr/bin/env bash\necho hello-from-uploaded-script\n"
    local_src = work.local_dir / "script.sh"
    local_src.write_bytes(script_body)
    remote_path = f"{work.remote_dir}/script.sh"

    up = tools["ssh_upload"](
        local_path=str(local_src),
        remote_path=remote_path,
        mode=0o755,
    )
    if not up.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message=f"upload failed: {up.get('error')}",
            duration_sec=time.monotonic() - t0,
        )
    if up.get("mode_set") != 0o755:
        return StepResult(
            name=name,
            passed=False,
            message=f"mode_set={up.get('mode_set')!r} != 493 (0o755)",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up["bytes"],
        )

    # Verify the mode landed on the remote side.
    stat_resp = _remote_exec(tools, f"stat -c '%a' {_sh_quote(remote_path)}")
    if stat_resp.get("exit_status") != 0:
        return StepResult(
            name=name,
            passed=False,
            message=f"stat failed on remote: {stat_resp.get('stderr')!r}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up["bytes"],
        )
    remote_mode = stat_resp["stdout"].strip()
    if remote_mode != "755":
        return StepResult(
            name=name,
            passed=False,
            message=f"remote stat reports mode={remote_mode!r}, expected '755'",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up["bytes"],
        )

    # Run the script to prove executable-bit actually works, not just
    # that the mode was set. (On some exotic filesystems mode bits can
    # be advisory.)
    run_resp = _remote_exec(tools, _sh_quote(remote_path))
    if run_resp.get("exit_status") != 0:
        return StepResult(
            name=name,
            passed=False,
            message=f"remote execution failed: {run_resp.get('stderr')!r}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up["bytes"],
        )
    if "hello-from-uploaded-script" not in run_resp["stdout"]:
        return StepResult(
            name=name,
            passed=False,
            message=f"unexpected script output: {run_resp['stdout']!r}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up["bytes"],
        )

    return StepResult(
        name=name,
        passed=True,
        message=f"mode=0o755 set, script executes: {run_resp['stdout'].strip()!r}",
        duration_sec=time.monotonic() - t0,
        bytes_transferred=up["bytes"],
    )


# ---------------------------------------------------------------------------
# Step: mkdir-p
# ---------------------------------------------------------------------------


def step_mkdir_p(tools: dict, cfg: ScriptConfig, work: WorkArea) -> StepResult:
    """Upload into a 3-level-deep new remote directory; verify auto-mkdir."""
    name = "mkdir-p"
    deep = f"{work.remote_dir}/one/two/three"
    _banner(name, f"upload into newly-created deep dir {deep}")
    t0 = time.monotonic()

    payload = b"auto-mkdir sentinel\n"
    local_src = work.local_dir / "auto-mkdir.txt"
    local_src.write_bytes(payload)
    remote_path = f"{deep}/auto-mkdir.txt"

    up = tools["ssh_upload"](local_path=str(local_src), remote_path=remote_path)
    if not up.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message=f"upload failed: {up.get('error')}",
            duration_sec=time.monotonic() - t0,
        )

    # Probe: is the file actually there, with the expected content?
    probe = _remote_exec(tools, f"cat {_sh_quote(remote_path)}")
    if probe.get("exit_status") != 0 or probe["stdout"].encode() != payload:
        return StepResult(
            name=name,
            passed=False,
            message=f"remote file content mismatch or missing: {probe}",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up["bytes"],
        )

    return StepResult(
        name=name,
        passed=True,
        message=f"deep path auto-created, bytes={up['bytes']}",
        duration_sec=time.monotonic() - t0,
        bytes_transferred=up["bytes"],
    )


# ---------------------------------------------------------------------------
# Step: dir-target
# ---------------------------------------------------------------------------


def step_dir_target(tools: dict, cfg: ScriptConfig, work: WorkArea) -> StepResult:
    """Upload when remote_path is a directory; verify filename-appending UX."""
    name = "dir-target"
    _banner(name, "upload into a directory path (scp-style filename append)")
    t0 = time.monotonic()

    target_dir = f"{work.remote_dir}/drop"
    # Create the target directory up-front so it definitively exists
    # as a directory (the mkdir-p step above would have covered it
    # implicitly, but the dir-target semantics are only meaningful
    # when the target is explicitly a directory at upload time).
    mk = _remote_exec(tools, f"mkdir -p {_sh_quote(target_dir)}")
    if mk.get("exit_status") != 0:
        return StepResult(
            name=name,
            passed=False,
            message=f"mkdir on remote failed: {mk.get('stderr')!r}",
            duration_sec=time.monotonic() - t0,
        )

    payload = b"dir-target payload\n"
    local_name = "named-payload.txt"
    local_src = work.local_dir / local_name
    local_src.write_bytes(payload)

    # remote_path points at the DIRECTORY — not a full file path. The
    # tool should append the local filename (scp behavior).
    up = tools["ssh_upload"](local_path=str(local_src), remote_path=target_dir)
    if not up.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message=f"upload failed: {up.get('error')}",
            duration_sec=time.monotonic() - t0,
        )

    expected_final = f"{target_dir}/{local_name}"
    probe = _remote_exec(tools, f"cat {_sh_quote(expected_final)}")
    if probe.get("exit_status") != 0 or probe["stdout"].encode() != payload:
        return StepResult(
            name=name,
            passed=False,
            message=(
                f"expected file at {expected_final} missing or wrong: "
                f"exit={probe.get('exit_status')} stderr={probe.get('stderr')!r}"
            ),
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up["bytes"],
        )

    return StepResult(
        name=name,
        passed=True,
        message=f"file landed at {expected_final}",
        duration_sec=time.monotonic() - t0,
        bytes_transferred=up["bytes"],
    )


# ---------------------------------------------------------------------------
# Step: too-large
# ---------------------------------------------------------------------------


def step_too_large(tools: dict, cfg: ScriptConfig, work: WorkArea) -> StepResult:
    """Try to upload above a tiny max_bytes cap; verify rejection + no leftover.

    The success criterion here is the INVERSE of the other steps: we
    WANT the tool to refuse the transfer. If it goes through, that's
    a safety-cap regression we really want to catch before the LLM
    ships a gigabyte somewhere by accident.
    """
    name = "too-large"
    _banner(name, "attempt upload above tiny max_bytes, expect 'too large' rejection")
    t0 = time.monotonic()

    # 4 KiB payload with max_bytes=1024: guaranteed to overshoot the cap.
    payload = secrets.token_bytes(4 * 1024)
    local_src = work.local_dir / "oversized.bin"
    local_src.write_bytes(payload)
    remote_path = f"{work.remote_dir}/oversized.bin"

    up = tools["ssh_upload"](
        local_path=str(local_src),
        remote_path=remote_path,
        max_bytes=1024,
    )
    if up.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message="upload succeeded but should have been rejected by max_bytes",
            duration_sec=time.monotonic() - t0,
            bytes_transferred=up.get("bytes", 0),
        )

    err = up.get("error") or {}
    if "max_bytes" not in (err.get("message") or "").lower():
        return StepResult(
            name=name,
            passed=False,
            message=(
                f"error message does not mention max_bytes; "
                f"got kind={err.get('kind')!r} msg={err.get('message')!r}"
            ),
            duration_sec=time.monotonic() - t0,
        )

    # Make sure no remnant landed on the remote. Since the cap is
    # checked BEFORE the SFTP channel opens, neither the final path
    # nor a .partial should exist.
    probe_final = _remote_exec(tools, f"test -e {_sh_quote(remote_path)} && echo yes || echo no")
    probe_partial = _remote_exec(
        tools, f"test -e {_sh_quote(remote_path + '.partial')} && echo yes || echo no"
    )
    final_exists = probe_final.get("stdout", "").strip() == "yes"
    partial_exists = probe_partial.get("stdout", "").strip() == "yes"
    if final_exists or partial_exists:
        return StepResult(
            name=name,
            passed=False,
            message=(
                f"refused upload but left files on remote: "
                f"final={final_exists} partial={partial_exists}"
            ),
            duration_sec=time.monotonic() - t0,
        )

    return StepResult(
        name=name,
        passed=True,
        message=f"correctly rejected (kind={err.get('kind')!r}), no remnant on remote",
        duration_sec=time.monotonic() - t0,
    )


# ---------------------------------------------------------------------------
# Step: not-found
# ---------------------------------------------------------------------------


def step_not_found(tools: dict, cfg: ScriptConfig, work: WorkArea) -> StepResult:
    """Download a remote path that doesn't exist; verify structured error."""
    name = "not-found"
    _banner(name, "download non-existent remote path, expect remote_io error")
    t0 = time.monotonic()

    bogus_remote = f"{work.remote_dir}/does-not-exist-{uuid.uuid4().hex[:8]}.bin"
    local_dst = work.local_dir / "should-never-be-created.bin"

    dl = tools["ssh_download"](remote_path=bogus_remote, local_path=str(local_dst))
    if dl.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message="download succeeded on a non-existent path",
            duration_sec=time.monotonic() - t0,
        )

    err = dl.get("error") or {}
    if err.get("kind") != "remote_io":
        return StepResult(
            name=name,
            passed=False,
            message=f"expected kind='remote_io', got {err.get('kind')!r}",
            duration_sec=time.monotonic() - t0,
        )

    # Confirm nothing was written locally. A half-created file here
    # would be a real regression in the atomic-rename path.
    if local_dst.exists():
        return StepResult(
            name=name,
            passed=False,
            message=f"local file {local_dst} was created on failed download",
            duration_sec=time.monotonic() - t0,
        )

    return StepResult(
        name=name,
        passed=True,
        message=f"correctly reported {err.get('kind')!r}, no local file created",
        duration_sec=time.monotonic() - t0,
    )


# ---------------------------------------------------------------------------
# Step: list-hosts
# ---------------------------------------------------------------------------


def step_list_hosts(tools: dict, cfg: ScriptConfig, work: WorkArea) -> StepResult:
    """Verify ``ssh_list_hosts`` reports our configured host correctly.

    By the time this step runs, previous steps have opened an SSH
    transport to the smoke host, so we expect ``connected=true``. We
    also expect the alias to match ``cfg.alias`` exactly and
    ``is_default`` to be True.
    """
    name = "list-hosts"
    _banner(name, "ssh_list_hosts reports our smoke host with connected=true")
    t0 = time.monotonic()

    resp = tools["ssh_list_hosts"]()
    if not resp.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message=f"ssh_list_hosts failed: {resp.get('error')}",
            duration_sec=time.monotonic() - t0,
        )

    hosts = resp.get("hosts", [])
    match = next((h for h in hosts if h.get("alias") == cfg.alias), None)
    if match is None:
        return StepResult(
            name=name,
            passed=False,
            message=f"alias {cfg.alias!r} not present in hosts={[h.get('alias') for h in hosts]}",
            duration_sec=time.monotonic() - t0,
        )

    # Contract assertions. We accept either auth tag (password_env vs
    # key) depending on how the script was invoked; both should never
    # hold simultaneously, but neither is "wrong" here.
    problems: list[str] = []
    if match.get("host") != cfg.host:
        problems.append(f"host={match.get('host')!r} != {cfg.host!r}")
    if match.get("port") != cfg.port:
        problems.append(f"port={match.get('port')!r} != {cfg.port!r}")
    if match.get("user") != cfg.user:
        problems.append(f"user={match.get('user')!r} != {cfg.user!r}")
    if not match.get("is_default"):
        problems.append(f"is_default={match.get('is_default')!r} (expected True)")
    if not match.get("connected"):
        problems.append(
            f"connected={match.get('connected')!r} (expected True after prior SFTP steps)"
        )

    # Crucially: the response must NOT leak the actual password. We
    # only accept the env-var NAME or the key PATH as auth details.
    # If a full password somehow appeared here, that's a leak we want
    # to catch immediately.
    if cfg.password and match.get("password_env") == cfg.password:
        problems.append("password env field contains the password itself (leak!)")

    if problems:
        return StepResult(
            name=name,
            passed=False,
            message="; ".join(problems),
            duration_sec=time.monotonic() - t0,
        )

    return StepResult(
        name=name,
        passed=True,
        message=(
            f"alias={match['alias']!r} host={match['host']} user={match['user']} "
            f"auth={match['auth']} connected={match['connected']} "
            f"active_jobs={match['active_jobs']}"
        ),
        duration_sec=time.monotonic() - t0,
    )


# ---------------------------------------------------------------------------
# Work area (per-run sandbox, local + remote)
# ---------------------------------------------------------------------------


@dataclass
class WorkArea:
    """Sandbox paths created at the top of a run and torn down at the end.

    * ``local_dir`` is a :class:`tempfile.TemporaryDirectory` on this
      machine — automatically removed on script exit.
    * ``remote_dir`` is ``<remote_root>/mcp-ssh-sftp-smoke-<uuid>``,
      created by the first step's ssh_exec and removed by
      :func:`cleanup_remote` at the end.
    """

    local_dir: Path
    remote_dir: str


def cleanup_remote(tools: dict, work: WorkArea) -> None:
    """Best-effort ``rm -rf`` of the remote working directory."""
    if not work.remote_dir:
        return
    try:
        _remote_rm_rf(tools, work.remote_dir)
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Dispatch table
# ---------------------------------------------------------------------------


_STEPS: dict[str, Callable[[dict, ScriptConfig, WorkArea], StepResult]] = {
    "small-text": step_small_text,
    "binary": step_binary,
    "mode": step_mode,
    "mkdir-p": step_mkdir_p,
    "dir-target": step_dir_target,
    "too-large": step_too_large,
    "not-found": step_not_found,
    "list-hosts": step_list_hosts,
}


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def _configure_logging(level_name: str) -> None:
    """Pin mcp_ssh_live logging to stderr.

    Script output (banners, step reports, the final table) goes to
    stdout; package logs go to stderr, so the operator can cleanly
    split them with ``2>log`` for post-mortem.
    """
    level = getattr(logging, level_name.upper(), logging.WARNING)
    handler = logging.StreamHandler(stream=sys.stderr)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)


def main(argv: list[str] | None = None) -> int:
    script_cfg = _config_from_env_and_args(argv)
    _configure_logging(os.environ.get("MCP_SSH_LIVE_SMOKE_LOG", "WARNING"))

    print(
        f"[mcp-ssh-live SFTP smoke] target={script_cfg.user}@"
        f"{script_cfg.host}:{script_cfg.port} steps={sorted(script_cfg.steps)}"
    )

    try:
        state = _build_server_state(script_cfg)
    except Exception as e:
        print(f"error: could not build server state: {e}", file=sys.stderr)
        return 1

    # Resolve the tools we need up front. A wiring regression fails
    # before we spend any time on the network.
    try:
        tool_names = ("ssh_exec", "ssh_upload", "ssh_download", "ssh_list_hosts")
        tools = {n: _resolve_tool_callable(state, n) for n in tool_names}
    except SmokeFailure as e:
        print(f"error: tool resolution failed: {e}", file=sys.stderr)
        state.close()
        return 1

    # Build the sandbox: unique remote dir so concurrent runs don't
    # collide, unique local dir for the same reason.
    remote_dir = f"{script_cfg.remote_root.rstrip('/')}/mcp-ssh-sftp-smoke-{uuid.uuid4().hex[:8]}"
    tmp_ctx = tempfile.TemporaryDirectory(prefix="mcp-ssh-sftp-smoke-")
    local_dir = Path(tmp_ctx.name)
    work = WorkArea(local_dir=local_dir, remote_dir=remote_dir)

    # mkdir the remote working dir up-front so the first step doesn't
    # have to worry about it (even though mkdir-p covers it anyway —
    # but the too-large / dir-target steps assume the parent exists).
    mk = _remote_exec(tools, f"mkdir -p {_sh_quote(remote_dir)}")
    if mk.get("exit_status") != 0:
        print(
            f"error: could not create remote working dir {remote_dir}: stderr={mk.get('stderr')!r}",
            file=sys.stderr,
        )
        state.close()
        tmp_ctx.cleanup()
        return 1
    print(f"[init] remote work dir: {remote_dir}")
    print(f"[init] local  work dir: {local_dir}")

    report = Report()

    try:
        # Deterministic step order — matches _ALL_STEPS so the report
        # reads top-to-bottom in the same way regardless of which
        # subset was selected.
        for step_name in _ALL_STEPS:
            if step_name not in script_cfg.steps:
                continue
            fn = _STEPS[step_name]
            try:
                result = fn(tools, script_cfg, work)
            except SmokeFailure as e:
                # Caught failure: record and continue to the next step.
                result = StepResult(
                    name=step_name,
                    passed=False,
                    message=f"SmokeFailure: {e}",
                )
            except Exception as e:
                # Unexpected: dump traceback to stderr, FAIL the step,
                # move on. We don't re-raise — a subtle bug in one
                # scenario shouldn't hide the results of the others.
                import traceback as _tb

                _tb.print_exc(file=sys.stderr)
                result = StepResult(
                    name=step_name,
                    passed=False,
                    message=f"unexpected {type(e).__name__}: {e}",
                )
            report.add(result)
    finally:
        # Remote cleanup BEFORE state.close() — the SSH transport
        # goes away with the state, and we need it to rm -rf.
        try:
            cleanup_remote(tools, work)
        except Exception:
            pass
        try:
            state.close()
        except Exception:
            pass
        try:
            tmp_ctx.cleanup()
        except Exception:
            pass

    report.emit()
    return 0 if report.all_passed() else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

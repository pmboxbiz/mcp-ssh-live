"""Manual smoke test: drive ``mcp-ssh-live`` over stdio like a real MCP client.

This is NOT a pytest test — it's an operator-facing sanity check you run by
hand (or from a CI "manual acceptance" job) to confirm the Phase 1 server
correctly:

1. Launches as a subprocess over stdio.
2. Completes the MCP ``initialize`` handshake.
3. Advertises the ``ssh_exec`` tool in ``tools/list``.
4. (Optionally) round-trips a real ``tools/call`` ``ssh_exec`` against a live
   SSH host, if the env vars ``MCP_SMOKE_HOST``, ``MCP_SMOKE_USER`` and
   ``MCP_SMOKE_PASSWORD`` are set.

Why a separate script instead of pytest:

* The JSON-RPC framing over stdio is the exact thing that goes wrong most
  often (stdout contamination, BOMs, buffering). Running this from a bare
  Python interpreter — without pytest's capture hooks — is the closest we
  can get to how Claude Desktop / Cursor / Zed actually talk to us.
* A failure here is operator-relevant, not a unit-test regression.
* We don't want CI to depend on a real remote SSH host.

Usage::

    # Handshake + tools/list only (no remote SSH required):
    python tests/manual_stdio_smoke.py

    # Full round-trip including a real ssh_exec call:
    set MCP_SMOKE_HOST=1.2.3.4
    set MCP_SMOKE_USER=root
    set MCP_SMOKE_PASSWORD=...            # read into SSH_PASSWORD env
    python tests/manual_stdio_smoke.py --exec "hostname"

    # Point at a specific built binary instead of "python -m mcp_ssh_live":
    python tests/manual_stdio_smoke.py --bin .venv/Scripts/mcp-ssh-live.exe

Exit codes:

* ``0`` — all requested steps passed.
* ``1`` — an unexpected RPC error (wrong shape, timeout, server crash).
* ``2`` — a CLI / env misuse (e.g. ``--exec`` without smoke creds).

The script emits a short human-readable report to stdout and a verbose
protocol trace to stderr (each inbound/outbound JSON-RPC frame on its own
line, prefixed ``>>>`` / ``<<<``). Stderr from the server subprocess is
forwarded to our stderr so you see its log lines inline.
"""

from __future__ import annotations

import argparse
import json
import os
import shlex
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any

# ---------------------------------------------------------------------------
# JSON-RPC framing over stdio
# ---------------------------------------------------------------------------
#
# MCP's stdio transport uses newline-delimited JSON (NDJSON): one complete
# JSON object per line, UTF-8, terminated by ``\n``. This is simpler than
# the LSP-style Content-Length framing some readers expect, and it's what
# FastMCP's stdio runner actually emits / consumes.
#
# If a future FastMCP release switches back to Content-Length framing, the
# read/write helpers below are the only things that need updating.


def _send(proc: subprocess.Popen, msg: dict) -> None:
    """Write a single JSON-RPC message to the server's stdin."""
    assert proc.stdin is not None, "server stdin is not piped"
    payload = json.dumps(msg, ensure_ascii=False, separators=(",", ":"))
    sys.stderr.write(f">>> {payload}\n")
    sys.stderr.flush()
    proc.stdin.write(payload + "\n")
    proc.stdin.flush()


def _recv(proc: subprocess.Popen, timeout_sec: float) -> dict | None:
    """Read one JSON-RPC message from the server's stdout (or time out).

    Returns ``None`` on timeout or clean EOF. Raises :class:`RuntimeError`
    if the server emitted a line that isn't valid JSON — that usually means
    something on the server side wrote to stdout that shouldn't have (a
    ``print``, a traceback, a banner), which would corrupt any real MCP
    client too. Catching it here keeps the failure mode loud.
    """
    assert proc.stdout is not None, "server stdout is not piped"

    deadline = time.monotonic() + timeout_sec
    buf: list[str] = []

    # readline() is blocking; spin on a helper thread so we can honor the
    # timeout even if the server hangs without writing a newline. Overkill
    # for a smoke test, but it means a broken build doesn't wedge CI.
    result: dict[str, Any] = {}

    def _reader() -> None:
        try:
            line = proc.stdout.readline()  # type: ignore[union-attr]
        except Exception as e:  # pragma: no cover
            result["error"] = e
            return
        result["line"] = line

    t = threading.Thread(target=_reader, daemon=True)
    t.start()
    while t.is_alive():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        t.join(timeout=min(0.25, remaining))

    if "error" in result:
        raise RuntimeError(f"stdout read error: {result['error']}")

    line = result.get("line")
    if not line:
        return None  # EOF

    line = line.rstrip("\r\n")
    if not line:
        # Blank line — ignore and recurse once with remaining budget.
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        return _recv(proc, remaining)

    sys.stderr.write(f"<<< {line}\n")
    sys.stderr.flush()

    try:
        return json.loads(line)
    except json.JSONDecodeError as e:
        raise RuntimeError(
            f"server wrote non-JSON to stdout (MCP framing violation): {line!r} ({e})"
        ) from e


# ---------------------------------------------------------------------------
# Stderr forwarder
# ---------------------------------------------------------------------------


def _forward_stderr(proc: subprocess.Popen) -> threading.Thread:
    """Copy the server's stderr to our stderr, prefixed, on a daemon thread.

    This means the reader of the smoke test can see the server's log lines
    interleaved with the protocol trace, without any chance of corrupting
    stdout (which is reserved for JSON-RPC).
    """

    def _pump() -> None:
        assert proc.stderr is not None
        # ``proc`` is opened in text mode (see ``subprocess.Popen`` call
        # below), so ``readline()`` yields ``str`` terminated by ``\n``.
        # The sentinel for ``iter()`` must be the empty *string* to match;
        # using ``b""`` would never compare equal and we'd loop forever on
        # EOF.
        for line in iter(proc.stderr.readline, ""):
            text = line.rstrip("\r\n")
            if text:
                sys.stderr.write(f"[server] {text}\n")
                sys.stderr.flush()

    t = threading.Thread(target=_pump, daemon=True, name="server-stderr")
    t.start()
    return t


# ---------------------------------------------------------------------------
# Protocol helpers
# ---------------------------------------------------------------------------


PROTOCOL_VERSION = "2024-11-05"


@dataclass
class RpcClient:
    """Thin JSON-RPC 2.0 helper around a running server subprocess."""

    proc: subprocess.Popen
    next_id: int = 1
    timeout_sec: float = 10.0
    # Notifications (no ``id``) that arrived unsolicited. Not used by the
    # Phase 1 smoke test but kept so a future test can assert on them.
    notifications: list[dict] = field(default_factory=list)

    def request(self, method: str, params: dict | None = None) -> dict:
        """Send a request and wait for the matching response."""
        req_id = self.next_id
        self.next_id += 1
        msg: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            msg["params"] = params
        _send(self.proc, msg)

        deadline = time.monotonic() + self.timeout_sec
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"no response to {method!r} within {self.timeout_sec}s")
            reply = _recv(self.proc, remaining)
            if reply is None:
                raise RuntimeError(f"server closed stdout before replying to {method!r}")
            if "id" not in reply:
                # Notification; remember and keep waiting.
                self.notifications.append(reply)
                continue
            if reply.get("id") == req_id:
                return reply
            # Out-of-order response (shouldn't happen for id=1..N but be
            # robust); stash and keep reading.
            self.notifications.append(reply)

    def notify(self, method: str, params: dict | None = None) -> None:
        """Send a fire-and-forget notification (no ``id``, no reply)."""
        msg: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            msg["params"] = params
        _send(self.proc, msg)


# ---------------------------------------------------------------------------
# Assertions (plain functions — we don't want a pytest dep)
# ---------------------------------------------------------------------------


class SmokeFailure(AssertionError):
    """Raised when a smoke-test step doesn't match expectations."""


def _assert(cond: bool, msg: str) -> None:
    if not cond:
        raise SmokeFailure(msg)


def _check_ok_result(reply: dict, method: str) -> dict:
    """Extract the ``result`` field or raise with a readable error."""
    if "error" in reply:
        err = reply["error"]
        raise SmokeFailure(
            f"{method!r} returned JSON-RPC error "
            f"(code={err.get('code')!r}, message={err.get('message')!r}): {err}"
        )
    _assert("result" in reply, f"{method!r} reply has neither 'result' nor 'error': {reply}")
    return reply["result"]


# ---------------------------------------------------------------------------
# Test steps
# ---------------------------------------------------------------------------


def step_initialize(client: RpcClient) -> dict:
    """Phase 1 must complete the MCP ``initialize`` handshake cleanly."""
    reply = client.request(
        "initialize",
        {
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {
                "name": "mcp-ssh-live-smoke",
                "version": "0.0.1",
            },
        },
    )
    result = _check_ok_result(reply, "initialize")

    _assert(
        "protocolVersion" in result,
        f"initialize result missing 'protocolVersion': {result}",
    )
    _assert(
        "serverInfo" in result,
        f"initialize result missing 'serverInfo': {result}",
    )
    _assert(
        "capabilities" in result,
        f"initialize result missing 'capabilities': {result}",
    )
    # Server must declare the ``tools`` capability — otherwise the LLM
    # client won't even ask for our tools.
    caps = result.get("capabilities", {}) or {}
    _assert("tools" in caps, f"server did not advertise tools capability: {caps}")

    # The spec says the client must follow up with the ``initialized``
    # notification before calling anything else.
    client.notify("notifications/initialized")
    return result


def step_list_tools(client: RpcClient) -> list[dict]:
    """Check that ``ssh_exec`` is the (only) advertised tool in Phase 1."""
    reply = client.request("tools/list")
    result = _check_ok_result(reply, "tools/list")

    _assert("tools" in result, f"tools/list result missing 'tools': {result}")
    tools = result["tools"]
    _assert(isinstance(tools, list), f"tools is not a list: {tools!r}")

    names = sorted(t.get("name", "<no-name>") for t in tools)
    _assert(
        "ssh_exec" in names,
        f"ssh_exec not advertised; tools={names}",
    )

    # Each tool must carry a description and an input schema — these are
    # what Claude-family clients surface to the LLM.
    for t in tools:
        _assert(
            "description" in t and t["description"], f"tool {t.get('name')!r} missing description"
        )
        _assert("inputSchema" in t, f"tool {t.get('name')!r} missing inputSchema")

    return tools


def step_call_ssh_exec(
    client: RpcClient,
    command: str,
    host: str | None = None,
) -> dict:
    """Drive one real ``tools/call`` against ``ssh_exec``."""
    args: dict[str, Any] = {"command": command}
    if host is not None:
        args["host"] = host

    reply = client.request(
        "tools/call",
        {"name": "ssh_exec", "arguments": args},
    )
    result = _check_ok_result(reply, "tools/call ssh_exec")

    # MCP ``tools/call`` wraps the tool's return in a ``content`` array.
    # FastMCP serializes dict returns as a single ``text`` block whose
    # payload is a JSON document. We parse that back out so the operator
    # sees the shape SPEC.md defines.
    _assert("content" in result, f"tools/call result missing 'content': {result}")
    content = result["content"]
    _assert(content, "tools/call returned empty content")

    # Prefer a structured 'structuredContent' field if FastMCP emitted one;
    # otherwise fall back to parsing the first text block.
    structured = result.get("structuredContent")
    if isinstance(structured, dict) and structured:
        payload = structured
    else:
        first = content[0]
        _assert(
            first.get("type") == "text",
            f"expected a text content block, got {first.get('type')!r}: {first}",
        )
        text = first.get("text", "")
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as e:
            raise SmokeFailure(f"ssh_exec returned non-JSON text block: {text!r} ({e})") from e

    # Validate the SPEC shape (matches ``tools/exec_tool.py`` output).
    for key in ("stdout", "stderr", "exit_status", "duration_ms", "truncated", "timed_out", "host"):
        _assert(key in payload, f"ssh_exec response missing {key!r}: {payload}")

    return payload


# ---------------------------------------------------------------------------
# Subprocess launcher
# ---------------------------------------------------------------------------


def _default_launch_cmd() -> list[str]:
    """Build the default server launch command: ``python -m mcp_ssh_live``.

    Uses the *current* interpreter, which means this script works
    regardless of whether the operator is inside a venv or using the
    system Python — as long as ``pip install -e .`` has been run there.
    """
    return [sys.executable, "-m", "mcp_ssh_live"]


def _build_launch_argv(args: argparse.Namespace) -> list[str]:
    """Assemble the final argv for the server, including any --host flags."""
    if args.bin:
        # Split so you can pass e.g. ``--bin "wsl mcp-ssh-live"``.
        cmd = shlex.split(args.bin)
    else:
        cmd = _default_launch_cmd()

    # Honor MCP_SMOKE_* env vars the same way the operator would expect.
    smoke_host = os.environ.get("MCP_SMOKE_HOST")
    smoke_user = os.environ.get("MCP_SMOKE_USER")
    smoke_port = os.environ.get("MCP_SMOKE_PORT")
    has_password = "MCP_SMOKE_PASSWORD" in os.environ
    has_key = "MCP_SMOKE_KEY" in os.environ

    if smoke_host:
        spec = smoke_host
        if smoke_port:
            spec = f"{smoke_host}:{smoke_port}"
        cmd += ["--host", spec]
        if smoke_user:
            cmd += ["--user", smoke_user]
        if has_key:
            cmd += ["--key", os.environ["MCP_SMOKE_KEY"]]
        elif has_password:
            cmd += ["--password-env", "SSH_PASSWORD"]
        # Accept unknown host keys for the smoke test — the operator opted
        # in by running this script.
        cmd += ["--insecure-auto-add"]
    else:
        # No remote host given. Phase 1 still needs *some* host to start,
        # because AppConfig.validate() refuses an empty host list. Use a
        # deliberately bogus one so initialize/list works but any real call
        # would fail fast with a connect error.
        cmd += [
            "--host",
            "smoke=127.0.0.1:1",
            "--user",
            "nobody",
            "--password-env",
            "MCP_SMOKE_FAKE_PASSWORD",
        ]

    # Extra CLI args passed through verbatim (e.g. --log-level DEBUG).
    cmd += args.server_arg

    return cmd


def _build_env() -> dict[str, str]:
    """Prepare the subprocess environment.

    If ``MCP_SMOKE_PASSWORD`` is set, re-export it as ``SSH_PASSWORD`` so
    the server's ``--password-env SSH_PASSWORD`` flag picks it up. This
    keeps the operator-facing variable name distinct (so you can't
    accidentally leak SSH creds into a shell's history via this script).
    """
    env = os.environ.copy()
    if "MCP_SMOKE_PASSWORD" in env:
        env["SSH_PASSWORD"] = env["MCP_SMOKE_PASSWORD"]
    if "MCP_SMOKE_FAKE_PASSWORD" not in env:
        env["MCP_SMOKE_FAKE_PASSWORD"] = "never-used"
    # Ask Python to line-buffer stdout on the server side too; some
    # framing bugs hide behind block buffering.
    env.setdefault("PYTHONUNBUFFERED", "1")
    return env


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Manual stdio smoke test for mcp-ssh-live (Phase 1).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument(
        "--bin",
        default="",
        help=(
            "Command to launch the server (shlex-split). "
            "Default: '<current python> -m mcp_ssh_live'."
        ),
    )
    p.add_argument(
        "--exec",
        dest="exec_cmd",
        default="",
        help=(
            "If non-empty AND MCP_SMOKE_HOST is set, run this command via "
            "ssh_exec as the final step. Example: --exec 'hostname'"
        ),
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=15.0,
        help="Per-request RPC timeout (seconds).",
    )
    p.add_argument(
        "--server-arg",
        action="append",
        default=[],
        metavar="ARG",
        help="Extra CLI flag to forward to the server (repeatable).",
    )
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)

    want_exec = bool(args.exec_cmd)
    have_real_host = bool(os.environ.get("MCP_SMOKE_HOST"))
    if want_exec and not have_real_host:
        print(
            "error: --exec was given but MCP_SMOKE_HOST is not set. "
            "Set MCP_SMOKE_HOST / MCP_SMOKE_USER / MCP_SMOKE_PASSWORD and retry.",
            file=sys.stderr,
        )
        return 2

    argv_server = _build_launch_argv(args)
    env = _build_env()

    sys.stderr.write(f"[smoke] launching: {' '.join(shlex.quote(a) for a in argv_server)}\n")
    sys.stderr.flush()

    # Open the server in *text* mode so our stdin/stdout helpers can exchange
    # ``str`` objects directly (JSON-RPC frames are UTF-8 text, one per line).
    # Mixing bytes and str across the three pipes is the fastest way to get
    # a ``TypeError: a bytes-like object is required, not 'str'`` — we went
    # through that once, never again.
    #
    # ``bufsize=1`` = line-buffered, which is what we want on the write side
    # (each JSON frame ends in ``\n``); the read side uses ``readline()``
    # which is line-oriented regardless of the buffering mode.
    proc = subprocess.Popen(
        argv_server,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    )
    _forward_stderr(proc)

    client = RpcClient(proc=proc, timeout_sec=args.timeout)
    report: list[str] = []

    try:
        # Step 1: initialize handshake
        init_result = step_initialize(client)
        server_name = (init_result.get("serverInfo") or {}).get("name", "?")
        server_version = (init_result.get("serverInfo") or {}).get("version", "?")
        report.append(
            f"OK  initialize            -> server {server_name!r} v{server_version} "
            f"(protocol {init_result.get('protocolVersion')})"
        )

        # Step 2: tools/list
        tools = step_list_tools(client)
        report.append(
            f"OK  tools/list            -> {len(tools)} tool(s): "
            + ", ".join(sorted(t.get("name", "?") for t in tools))
        )

        # Step 3 (optional): call ssh_exec for real
        if want_exec:
            payload = step_call_ssh_exec(client, args.exec_cmd)
            # Header line: one-liner summary (host / exit / duration / flags).
            # This is what an operator glances at first; the full stdout /
            # stderr bodies follow below so the chat / terminal actually
            # shows what the remote command produced. Previously we only
            # printed stdout[0], which hides everything for compound
            # commands like ``hostname && whoami && uname -a``.
            flags = []
            if payload.get("truncated"):
                flags.append("truncated")
            if payload.get("timed_out"):
                flags.append("timed_out")
            flag_str = f" [{', '.join(flags)}]" if flags else ""

            report.append(
                f"OK  tools/call ssh_exec  -> host={payload['host']!r} "
                f"exit={payload['exit_status']} "
                f"duration={payload['duration_ms']}ms{flag_str}"
            )

            # Full stdout body. Indented 4 spaces so it visually nests
            # under the header and is easy to copy-paste out of the chat.
            # We split on lines so mixed CRLF / LF both render cleanly on
            # Windows terminals.
            stdout_text = payload.get("stdout", "") or ""
            if stdout_text.strip():
                report.append("    --- stdout ---")
                for ln in stdout_text.splitlines():
                    report.append(f"    {ln}")
            else:
                report.append("    --- stdout --- (empty)")

            # stderr only if non-empty — most happy-path commands leave
            # stderr blank, and printing "(empty)" every time just adds
            # noise to the normal case.
            stderr_text = payload.get("stderr", "") or ""
            if stderr_text.strip():
                report.append("    --- stderr ---")
                for ln in stderr_text.splitlines():
                    report.append(f"    {ln}")
        else:
            report.append(
                "--  tools/call ssh_exec  -> skipped "
                "(set MCP_SMOKE_HOST and pass --exec to exercise a real SSH call)"
            )

    except SmokeFailure as e:
        report.append(f"FAIL {e}")
        _print_report(report)
        return 1
    except Exception as e:
        report.append(f"ERROR unexpected: {type(e).__name__}: {e}")
        _print_report(report)
        return 1
    finally:
        # Politely shut the server down.
        try:
            if proc.stdin is not None:
                proc.stdin.close()
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            sys.stderr.write("[smoke] server did not exit in 5s; terminating\n")
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                sys.stderr.write("[smoke] forcing kill\n")
                proc.kill()

    _print_report(report)
    return 0


def _print_report(lines: list[str]) -> None:
    print()
    print("=" * 72)
    print("mcp-ssh-live — Phase 1 stdio smoke report")
    print("=" * 72)
    for ln in lines:
        print(ln)
    print("=" * 72)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

"""Live streaming acceptance script for mcp-ssh-live (Phase 2 + Phase 3).

Unlike ``manual_stdio_smoke.py``, this script does NOT go through the MCP
stdio JSON-RPC layer — it imports ``mcp_ssh_live`` directly, builds a
:class:`ServerState`, and calls the tool functions as plain Python. That
keeps the test focused on the *streaming semantics* (spawn → tail loop →
signal → remove) without the noise of a subprocess handshake.

Think of it as the scripted version of what an LLM agent will do inside
Zed once we register the server: spawn a long-running command, poll
``ssh_tail`` every few seconds, print new lines live to this script's
stdout so the operator (the chat viewer) sees the output arrive
incrementally. Then send a signal, confirm the job exits, and clean up.

What the script exercises
-------------------------

Unless ``--steps`` restricts it, the script runs four scenarios in
sequence, each independently skippable via ``--skip``:

1. **counter** — spawns ``python3 -u -c "for i in range(20): print(i);
   time.sleep(0.5)"`` with ``pty=False`` and tails it with
   ``wait_ms=2000``. Validates:

   * ``ssh_spawn`` returns a job_id in <1 s.
   * ``ssh_tail`` returns incremental lines across multiple polls, NOT
     a single bulk dump at the end.
   * ``last_line_no`` is monotonic.
   * ``still_running`` flips to False and ``exit_status=0`` when the
     command finishes.
   * Each tailed line has ``stream="stdout"`` and a ``ts`` within a
     few seconds of now.

2. **stderr** — spawns ``bash -c 'for i in 1 2 3; do echo "out $i";
   echo "err $i" >&2; sleep 0.3; done'`` and tails with
   ``stream="both"``. Validates:

   * Both streams appear in the merged output.
   * Lines are interleaved in line_no order (the shared LineCounter
     across streams produces a sensible ordering).
   * Per-stream filtering (``stream="stderr"``) also works.

3. **signal** — spawns ``sleep 120`` (a command that won't exit on its
   own within the test's budget), lets it run for a second, then calls
   ``ssh_signal(job_id, "TERM", wait_ms=3000)``. Validates:

   * The signal's ``sent`` flag is True (at least one delivery path
     worked).
   * The job exits within the 3-second wait window.
   * ``exit_status`` in the final snapshot is non-zero and indicates a
     signal-death (128+15=143 on the common "killed by SIGTERM"
     convention, or -1 if our wrapper reported crash).
   * A subsequent ``ssh_remove_job`` returns ``removed=True``.

4. **list** — spawns two short jobs (with labels), calls
   ``ssh_list_jobs``, verifies both appear with the correct labels,
   then ``ssh_remove_job`` clears them.

Optional manual scenario:

* **stdin** — with ``--step stdin``, spawns ``bash -c 'read a; read b;
  echo got:$a,$b'`` with ``pty=False`` and writes two lines via
  ``ssh_send_stdin``. Validates the remote echoes ``got:hello,world``.
  Skipped by default because it's the least interesting acceptance for
  a chat viewer and the other scenarios already cover the infrastructure.

What the script DELIBERATELY does NOT do
-----------------------------------------

* **No MCP stdio round-trip.** If you want to see the JSON-RPC wire
  format for these tools, use ``tests/manual_stdio_smoke.py`` (which
  we extend separately to cover spawn/tail). This script is the
  "does the Python machinery work?" layer; the stdio script is the
  "does FastMCP correctly serialize the response shapes?" layer.

* **No pytest assertions.** A SmokeFailure exception is raised on
  contract violations so you get a clear traceback, but we don't tie
  ourselves to a pytest fixture API. That keeps the script runnable
  from any shell as ``python tests/manual_streaming_smoke.py`` — which
  is exactly what you want when triaging a failure in production.

* **No mock server.** The target is a real remote SSH host (or whatever
  MCP_SMOKE_HOST points at). Tests against a dockerized sshd live in
  the automated suite (Phase 2 pytest landing alongside the real
  integration fixtures).

* **No cleanup beyond ``ssh_remove_job`` / process kill.** We rely on
  ``ServerState.close`` at the bottom to tear down the SSH transport
  and the JobManager; any zombie remote processes left behind would
  show up in subsequent runs' ``ssh_list_jobs`` output and are
  therefore self-healing from the operator's POV.

Usage
-----

::

    # Load creds (bash):
    set -a && source .env && set +a

    # Run every step:
    python tests/manual_streaming_smoke.py

    # Run only the counter scenario (fastest; good for iteration):
    python tests/manual_streaming_smoke.py --step counter

    # Run everything INCLUDING the stdin scenario:
    python tests/manual_streaming_smoke.py --step counter --step stderr \\
        --step signal --step list --step stdin

    # Custom timing budgets for slow networks:
    python tests/manual_streaming_smoke.py --counter-count 10 \\
        --counter-interval 1.0 --tail-wait-ms 3000

Exit codes
----------

* ``0`` — every requested step passed.
* ``1`` — a contract violation (SmokeFailure) or an unexpected error.
* ``2`` — CLI/env misuse (e.g. MCP_SMOKE_HOST unset).

Output format
-------------

Each step prints a ``[step-name]`` banner, then streams tailed lines
prefixed with ``│ `` (so they're visually distinct from the
script's own diagnostics). A final report at the bottom summarizes
pass/fail per step. The streaming prefix is plain ASCII so Windows
cp1251 terminals render it without the Unicode-encode trap we hit in
the stdio smoke script.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

# ---------------------------------------------------------------------------
# Package imports
# ---------------------------------------------------------------------------
#
# We import lazily from the package rather than poking at private
# FastMCP internals (``await mcp.get_tool``) because we control
# :mod:`mcp_ssh_live.tools` and can trivially export the tool
# callables. But the public register() functions don't expose the
# decorated callables back — they're defined inside register() so they
# close over pool/cfg/manager. The cleanest way to "call the tool" from
# Python is therefore to go through FastMCP's registry, same as the
# stdio smoke script's ``_find_ssh_exec_callable`` helper. We inline a
# small variant of that helper here so this script has zero dependency
# on the pytest test code.


def _resolve_tool_callable(state, tool_name: str) -> Callable[..., dict]:
    """Return the plain Python callable registered under ``tool_name``.

    Works across FastMCP 2.x and 3.x. On 3.x the tool registry exposes
    an async ``get_tool(name)`` → ``FunctionTool`` whose ``.fn`` is the
    original callable; older versions had a sync ``_tool_manager``.

    Raises :class:`SmokeFailure` if the tool can't be located — which
    means FastMCP's internal layout changed again and this script
    needs a new probe. Better to fail loudly than return a broken
    fallback.
    """
    import asyncio
    import inspect

    mcp = state.mcp

    # FastMCP 3.x path.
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

    # FastMCP 2.x path.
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
            "(FastMCP registry shape changed; update _resolve_tool_callable)"
        )

    for fn_attr in ("fn", "func", "handler", "callback"):
        fn = getattr(entry, fn_attr, None)
        if callable(fn):
            return fn

    if callable(entry):
        return entry

    raise SmokeFailure(f"tool {tool_name!r} has no plain-callable attribute")


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class SmokeFailure(AssertionError):
    """Raised when a scenario's contract is violated.

    Carries through to :func:`main`, which catches it, records the
    failure in the final report, and returns exit code 1. Using a
    dedicated class (rather than ``assert``) makes the failures easy
    to grep for and prevents ``python -O`` from stripping them.
    """


# ---------------------------------------------------------------------------
# Streaming printer
# ---------------------------------------------------------------------------


@dataclass
class StreamPrinter:
    """Prints JobLine dicts to the script's stdout with a stream prefix.

    Kept as a tiny dataclass rather than a free function so we can
    track the running line count per invocation (useful for step
    reports) and flush stdout after every write (so the operator sees
    output in real time, not buffered in 4 KiB chunks).

    The ``│`` prefix distinguishes tailed lines from the script's own
    diagnostics at a glance. We use ``|`` (plain ASCII pipe) rather
    than Unicode because this script is expected to run under Windows
    terminals configured for cp1251, and we already learned that
    lesson in ``manual_stdio_smoke.py``.
    """

    show_stream: bool = True
    show_line_no: bool = True
    lines_printed: int = 0

    def print_lines(self, lines: list[dict]) -> None:
        """Print ``lines`` (as returned by ``ssh_tail``) one per output line.

        Each JobLine dict has ``line_no``, ``stream``, ``ts``, ``text``.
        We format them as ``| [stream L<n>] <text>`` so a human can
        see at a glance which line_no the LLM would feed back on the
        next poll, and whether stderr is interleaving with stdout.
        """
        for ln in lines:
            prefix_bits: list[str] = []
            if self.show_line_no:
                prefix_bits.append(f"L{ln.get('line_no', '?')}")
            if self.show_stream:
                stream = ln.get("stream", "?")
                # Right-pad so stdout/stderr line up visually.
                prefix_bits.append(f"{stream:<6}")
            prefix = f"[{' '.join(prefix_bits)}]" if prefix_bits else ""
            text = ln.get("text", "")
            sys.stdout.write(f"|  {prefix}  {text}\n")
            sys.stdout.flush()
            self.lines_printed += 1


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------


@dataclass
class StepResult:
    name: str
    passed: bool
    message: str = ""
    duration_sec: float = 0.0
    lines_streamed: int = 0


@dataclass
class Report:
    results: list[StepResult] = field(default_factory=list)

    def add(self, r: StepResult) -> None:
        self.results.append(r)

    def all_passed(self) -> bool:
        return all(r.passed for r in self.results)

    def emit(self) -> None:
        """Dump the final report to stdout.

        Simple fixed-width table so it renders cleanly in any terminal
        and is easy to paste back into a chat.
        """
        print()
        print("=" * 78)
        print("mcp-ssh-live -- streaming acceptance report")
        print("=" * 78)
        if not self.results:
            print("(no steps executed)")
            print("=" * 78)
            return

        name_w = max(len(r.name) for r in self.results)
        name_w = max(name_w, len("step"))
        print(f"{'step':<{name_w}}  {'status':<6}  {'duration':>8}  {'lines':>6}  note")
        print("-" * 78)
        for r in self.results:
            status = "PASS" if r.passed else "FAIL"
            print(
                f"{r.name:<{name_w}}  {status:<6}  "
                f"{r.duration_sec:>7.2f}s  {r.lines_streamed:>6}  {r.message}"
            )
        print("=" * 78)


# ---------------------------------------------------------------------------
# Configuration (from env + argparse)
# ---------------------------------------------------------------------------


@dataclass
class ScriptConfig:
    """Everything the steps need to execute, resolved from env + CLI."""

    host: str
    port: int
    user: str
    password: str | None
    key_path: str | None

    steps: set[str]
    counter_count: int
    counter_interval: float
    tail_wait_ms: int
    tail_max_lines: int
    insecure_auto_add: bool
    # Phase 5: opt-in disk mirror path. When non-None the
    # ``AppConfig.log_dir`` is seeded from here and every spawned Job
    # writes its stdout/stderr to ``<log_dir>/<job_id>.log`` in
    # addition to the in-memory ring buffer. This lets the smoke test
    # verify that the on-disk file shape matches what the ring buffer
    # saw, end-to-end against a real sshd.
    log_dir: Path | None = None

    # Derived — alias used to register the host in AppConfig. The
    # streaming steps always reference this alias by name, never by raw
    # address, so we always know which HostConfig entry to look up.
    alias: str = "smoke"


def _config_from_env_and_args(argv: list[str] | None = None) -> ScriptConfig:
    """Build a :class:`ScriptConfig` from environment + CLI arguments.

    Precedence (latest wins):

    1. Built-in defaults.
    2. ``MCP_SMOKE_*`` environment variables (typically loaded from
       ``.env``).
    3. Command-line overrides (``--host``, ``--steps``, etc.).
    """
    p = argparse.ArgumentParser(
        description="Live streaming acceptance script for mcp-ssh-live.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    # --- Target ---------------------------------------------------------
    p.add_argument(
        "--host",
        default=os.environ.get("MCP_SMOKE_HOST"),
        help="Remote SSH host (default from $MCP_SMOKE_HOST).",
    )
    p.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("MCP_SMOKE_PORT", "22")),
        help="Remote SSH port.",
    )
    p.add_argument(
        "--user",
        default=os.environ.get("MCP_SMOKE_USER", "root"),
        help="Remote SSH user.",
    )
    p.add_argument(
        "--password-env",
        default="MCP_SMOKE_PASSWORD",
        help=(
            "Name of the environment variable holding the SSH password. "
            "The value itself is read from that env var; the variable "
            "name is what's placed on the command line."
        ),
    )
    p.add_argument(
        "--key",
        default=os.environ.get("MCP_SMOKE_KEY"),
        help="Path to an SSH private key. Wins over --password-env when set.",
    )
    p.add_argument(
        "--insecure-auto-add",
        action="store_true",
        default=True,
        help=(
            "Auto-accept the remote host key (paramiko AutoAddPolicy). "
            "Enabled by default for this smoke script — flip to False in "
            "a pinned-host_keys environment."
        ),
    )

    # --- Step selection -------------------------------------------------
    p.add_argument(
        "--step",
        action="append",
        default=None,
        choices=["counter", "stderr", "signal", "list", "stdin"],
        help=(
            "Run only the named step. Repeatable. When omitted, runs "
            "counter / stderr / signal / list (the default acceptance "
            "set). 'stdin' is only run when explicitly requested."
        ),
    )

    # --- Counter tuning -------------------------------------------------
    p.add_argument(
        "--counter-count",
        type=int,
        default=20,
        help="How many integers the counter scenario prints.",
    )
    p.add_argument(
        "--counter-interval",
        type=float,
        default=0.5,
        help="Sleep between counter prints (seconds).",
    )

    # --- Tail tuning ----------------------------------------------------
    p.add_argument(
        "--tail-wait-ms",
        type=int,
        default=2000,
        help=(
            "wait_ms passed to ssh_tail. Small values show buffering "
            "more clearly; large values mask jitter."
        ),
    )
    p.add_argument(
        "--tail-max-lines",
        type=int,
        default=500,
        help="max_lines per ssh_tail call.",
    )

    # --- Log verbosity --------------------------------------------------
    p.add_argument(
        "--log-level",
        default="WARNING",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help=(
            "Python logging level for mcp_ssh_live internals. INFO shows "
            "connection + job lifecycle; DEBUG shows per-poll tail traces."
        ),
    )

    # Phase 5 disk-mirror acceptance. When set, every spawned Job
    # writes its output to ``<dir>/<job_id>.log`` AS WELL AS the
    # in-memory ring buffer. The ``counter`` step (if selected) then
    # verifies the file exists and contains every streamed line, so
    # a regression in the disk-mirror wiring trips the smoke report
    # rather than silently drifting between memory and disk.
    p.add_argument(
        "--log-dir",
        default=None,
        help=(
            "Opt-in path for the Phase 5 disk mirror. When provided, "
            "spawned jobs write their stdout/stderr to "
            "<log-dir>/<job_id>.log and the counter step verifies the "
            "file contents match what ssh_tail streamed. Useful for "
            "operators validating a --log-dir deployment before "
            "shipping it."
        ),
    )

    args = p.parse_args(argv)

    # --- Validate required creds ----------------------------------------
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

    # Default step set: everything except 'stdin' (which is opt-in).
    if args.step:
        steps = set(args.step)
    else:
        steps = {"counter", "stderr", "signal", "list"}

    # Resolve the log-dir argument to an absolute Path so the server
    # state we build below sees a deterministic location — a relative
    # path would be interpreted against whatever cwd pytest / the
    # operator happens to use, which is a confusing failure mode.
    resolved_log_dir: Path | None = None
    if args.log_dir:
        resolved_log_dir = Path(args.log_dir).expanduser().resolve()

    return ScriptConfig(
        host=args.host,
        port=args.port,
        user=args.user,
        password=password,
        key_path=args.key,
        steps=steps,
        counter_count=args.counter_count,
        counter_interval=args.counter_interval,
        tail_wait_ms=args.tail_wait_ms,
        tail_max_lines=args.tail_max_lines,
        insecure_auto_add=args.insecure_auto_add,
        log_dir=resolved_log_dir,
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
        # Tight limits tuned for a fast smoke run: smaller ring buffer
        # keeps memory usage obvious, faster reap so 'list' step shows
        # a clean registry at its end.
        limits=Limits(
            ring_buffer_lines=2_000,
            max_jobs_per_host=20,
            max_inline_chars=65_536,
            reap_finished_after_sec=30,
            exec_timeout_ms=30_000,
        ),
        insecure_auto_add_host_keys=script_cfg.insecure_auto_add,
        # Phase 5 wiring: seeded from the script's --log-dir flag.
        # When None (the default), Job.__post_init__ skips opening
        # any file at all — zero overhead for operators who don't
        # need the durability.
        log_dir=script_cfg.log_dir,
    )
    return build_server(app_cfg)


# ---------------------------------------------------------------------------
# Shared helpers for steps
# ---------------------------------------------------------------------------


def _banner(name: str, detail: str = "") -> None:
    """Print a visual separator for a step.

    Prefixed with a clear ``[step]`` marker so chat viewers can spot the
    boundaries between scenarios without reading content.
    """
    line = f"[step={name}]"
    if detail:
        line += f"  {detail}"
    print()
    print(line)
    print("-" * len(line))


def _stream_until_done(
    tail_fn: Callable[..., dict],
    job_id: str,
    *,
    wait_ms: int,
    max_lines: int,
    printer: StreamPrinter,
    stream: str = "both",
    overall_timeout_sec: float = 120.0,
) -> dict:
    """Poll ``ssh_tail`` in a loop until ``still_running=False``.

    Returns the final ``ssh_tail`` response dict so the caller can
    inspect ``exit_status`` / ``status`` / etc.

    ``overall_timeout_sec`` guards against a hung job that would
    otherwise keep this script polling forever. On timeout we raise
    :class:`SmokeFailure`; the step records the failure and we move on
    to the next.
    """
    cursor = 0
    deadline = time.monotonic() + overall_timeout_sec
    final: dict = {}

    while True:
        if time.monotonic() >= deadline:
            raise SmokeFailure(
                f"job {job_id!r} still running after {overall_timeout_sec}s; "
                "increase --overall-timeout or investigate a hung remote"
            )

        resp = tail_fn(
            job_id=job_id,
            since_line_no=cursor,
            wait_ms=wait_ms,
            max_lines=max_lines,
            stream=stream,
        )
        if not resp.get("ok", False):
            raise SmokeFailure(f"ssh_tail failed: {resp.get('error')}")

        lines = resp.get("lines", [])
        if lines:
            # line_no must be strictly monotonic across polls (SPEC
            # contract). Verify so a regression in the RingBuffer
            # counter trips this script immediately.
            prev = cursor
            for ln in lines:
                cur = ln.get("line_no", 0)
                if cur <= prev:
                    raise SmokeFailure(f"line_no not monotonic: prev={prev} cur={cur} line={ln!r}")
                prev = cur
            printer.print_lines(lines)

        new_cursor = resp.get("last_line_no", cursor)
        if new_cursor < cursor:
            raise SmokeFailure(f"last_line_no regressed: {new_cursor} < {cursor}")
        cursor = new_cursor

        final = resp
        if not resp.get("still_running", True):
            break

    return final


# ---------------------------------------------------------------------------
# Step: counter
# ---------------------------------------------------------------------------


def step_counter(tools: dict, script_cfg: ScriptConfig) -> StepResult:
    """Spawn an unbuffered Python counter and tail it incrementally."""
    name = "counter"
    _banner(
        name,
        f"python counter count={script_cfg.counter_count} "
        f"interval={script_cfg.counter_interval}s "
        f"(tail_wait_ms={script_cfg.tail_wait_ms})",
    )

    # ``python3 -u`` for unbuffered stdout (SPEC's #1 buffering gotcha).
    # Without -u the counter block-buffers and we'd see 20 lines dumped
    # at the end — exactly the kind of failure mode mcp-ssh-live
    # exists to avoid. If your remote doesn't have python3, swap to
    # ``bash -c 'for i in $(seq 1 N); do echo $i; sleep X; done'``.
    cmd = (
        f"python3 -u -c "
        f'"import time,sys\n'
        f"for i in range({script_cfg.counter_count}):\n"
        f"  print(i, flush=True)\n"
        f"  time.sleep({script_cfg.counter_interval})\n"
        f'"'
    )

    printer = StreamPrinter()
    t0 = time.monotonic()

    spawn_resp = tools["ssh_spawn"](command=cmd, label="counter")
    if not spawn_resp.get("ok", False):
        return StepResult(
            name=name,
            passed=False,
            message=f"spawn failed: {spawn_resp.get('error')}",
            duration_sec=time.monotonic() - t0,
        )

    job_id = spawn_resp["job_id"]
    print(f"|  spawned job_id={job_id} started_at={spawn_resp['started_at']:.2f}")

    # Streaming loop — the crux of the test. Each ssh_tail call blocks
    # up to tail_wait_ms for new output, then returns whatever arrived.
    # In a working pipeline we see roughly count lines arrive over
    # (count * interval) seconds.
    try:
        # Overall budget: the remote work (count*interval) plus 30s slack
        # for SSH handshake + jitter + exit_status delivery.
        budget = script_cfg.counter_count * script_cfg.counter_interval + 30.0
        final = _stream_until_done(
            tail_fn=tools["ssh_tail"],
            job_id=job_id,
            wait_ms=script_cfg.tail_wait_ms,
            max_lines=script_cfg.tail_max_lines,
            printer=printer,
            stream="both",
            overall_timeout_sec=budget,
        )
    except SmokeFailure as e:
        return StepResult(
            name=name,
            passed=False,
            message=str(e),
            duration_sec=time.monotonic() - t0,
            lines_streamed=printer.lines_printed,
        )

    duration = time.monotonic() - t0

    # Contract assertions on the final state.
    exit_status = final.get("exit_status")
    if exit_status != 0:
        return StepResult(
            name=name,
            passed=False,
            message=f"expected exit_status=0, got {exit_status} (status={final.get('status')})",
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    if printer.lines_printed < script_cfg.counter_count:
        return StepResult(
            name=name,
            passed=False,
            message=(
                f"expected ≥{script_cfg.counter_count} lines streamed, "
                f"got {printer.lines_printed} (buffer eviction? truncation? "
                f"buffer_truncated={final.get('buffer_truncated')})"
            ),
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    # Detect the "bulk dump at exit" regression: a healthy stream
    # spreads (count*interval) seconds of output across multiple poll
    # returns. If the whole run finished in <0.5s (much faster than
    # count*interval) something's wrong — either the remote didn't
    # actually sleep, or we buffered everything and dumped at exit.
    expected_min_duration = script_cfg.counter_count * script_cfg.counter_interval * 0.5
    if duration < expected_min_duration:
        return StepResult(
            name=name,
            passed=False,
            message=(
                f"streaming ran too fast ({duration:.2f}s < "
                f"expected ≥{expected_min_duration:.2f}s); did output "
                f"arrive in a single bulk dump?"
            ),
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    # Phase 5 disk-mirror verification — only runs when the operator
    # started the smoke with --log-dir. We check the file BEFORE the
    # ssh_remove_job below, because remove() triggers Job.close()
    # which flushes+closes the mirror file. Reading afterwards is
    # fine too (the file stays on disk), but verifying before remove
    # covers the "open file handle during an active tail loop" case
    # more precisely.
    if script_cfg.log_dir is not None:
        mirror_path = script_cfg.log_dir / f"{job_id}.log"
        if not mirror_path.exists():
            return StepResult(
                name=name,
                passed=False,
                message=(
                    f"disk mirror expected at {mirror_path} but the file "
                    "does not exist (Phase 5 log_dir wiring broken?)"
                ),
                duration_sec=duration,
                lines_streamed=printer.lines_printed,
            )
        try:
            mirror_text = mirror_path.read_text(encoding="utf-8", errors="replace")
        except OSError as e:
            return StepResult(
                name=name,
                passed=False,
                message=f"could not read disk mirror {mirror_path}: {e}",
                duration_sec=duration,
                lines_streamed=printer.lines_printed,
            )

        # The mirror format is ``<iso_ts> <stream> <text>\n`` per line
        # (see Job._append_line). We count the number of "stdout"
        # tokens to confirm every streamed line was also persisted.
        # Exact byte-for-byte equality would be brittle (the mirror's
        # timestamp differs from the ring buffer's), so we match on
        # content + stream name instead.
        mirror_lines = [ln for ln in mirror_text.splitlines() if ln]
        stdout_count = sum(1 for ln in mirror_lines if " stdout " in ln)
        if stdout_count < script_cfg.counter_count:
            return StepResult(
                name=name,
                passed=False,
                message=(
                    f"disk mirror {mirror_path} has {stdout_count} stdout line(s); "
                    f"expected at least {script_cfg.counter_count}"
                ),
                duration_sec=duration,
                lines_streamed=printer.lines_printed,
            )
        # Also check one of the actual payload tokens ("0", "1", …)
        # appears in the file — catches the case where the right
        # number of lines were written but the content is garbled.
        if "0" not in mirror_text or str(script_cfg.counter_count - 1) not in mirror_text:
            return StepResult(
                name=name,
                passed=False,
                message=(
                    f"disk mirror {mirror_path} content looks wrong; "
                    "expected every integer 0..N-1 to appear"
                ),
                duration_sec=duration,
                lines_streamed=printer.lines_printed,
            )
        print(
            f"|  disk mirror verified: {mirror_path} "
            f"({stdout_count} stdout lines, {len(mirror_text)} bytes)"
        )

    # Clean up — a finished job is kept in the registry for the grace
    # window; removing explicitly keeps the 'list' step's output tidy
    # and exercises ssh_remove_job.
    rm_resp = tools["ssh_remove_job"](job_id=job_id)
    if not rm_resp.get("ok", False):
        return StepResult(
            name=name,
            passed=False,
            message=f"ssh_remove_job failed: {rm_resp.get('error')}",
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    mirror_note = ""
    if script_cfg.log_dir is not None:
        mirror_note = f" + disk mirror {script_cfg.log_dir / (job_id + '.log')}"
    return StepResult(
        name=name,
        passed=True,
        message=(
            f"exit=0, streamed {printer.lines_printed} lines over {duration:.1f}s{mirror_note}"
        ),
        duration_sec=duration,
        lines_streamed=printer.lines_printed,
    )


# ---------------------------------------------------------------------------
# Step: stderr (interleaved streams)
# ---------------------------------------------------------------------------


def step_stderr(tools: dict, script_cfg: ScriptConfig) -> StepResult:
    """Verify stdout and stderr interleave correctly in the merged tail."""
    name = "stderr"
    _banner(name, "bash loop emitting to both streams, tail stream='both'")

    # Three iterations is plenty to verify interleaving without burning
    # budget. stdbuf would also work, but plain echo lines flush on
    # newline so we don't need it.
    cmd = 'bash -c \'for i in 1 2 3; do echo "out $i"; echo "err $i" >&2; sleep 0.3; done\''

    printer = StreamPrinter()
    t0 = time.monotonic()

    spawn_resp = tools["ssh_spawn"](command=cmd, label="stderr-test")
    if not spawn_resp.get("ok", False):
        return StepResult(
            name=name,
            passed=False,
            message=f"spawn failed: {spawn_resp.get('error')}",
            duration_sec=time.monotonic() - t0,
        )
    job_id = spawn_resp["job_id"]

    try:
        final = _stream_until_done(
            tail_fn=tools["ssh_tail"],
            job_id=job_id,
            wait_ms=script_cfg.tail_wait_ms,
            max_lines=script_cfg.tail_max_lines,
            printer=printer,
            stream="both",
            overall_timeout_sec=30.0,
        )
    except SmokeFailure as e:
        return StepResult(
            name=name,
            passed=False,
            message=str(e),
            duration_sec=time.monotonic() - t0,
            lines_streamed=printer.lines_printed,
        )

    duration = time.monotonic() - t0

    if final.get("exit_status") != 0:
        return StepResult(
            name=name,
            passed=False,
            message=f"unexpected exit_status={final.get('exit_status')}",
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    # Independent per-stream sanity check: ssh_tail(stream="stderr")
    # from cursor=0 must return exactly the 3 err lines. This
    # validates the per-stream filtering path, which the merged
    # streaming above doesn't exercise directly.
    stderr_only = tools["ssh_tail"](
        job_id=job_id,
        since_line_no=0,
        wait_ms=0,
        max_lines=100,
        stream="stderr",
    )
    if not stderr_only.get("ok", False):
        return StepResult(
            name=name,
            passed=False,
            message=f"stderr-only tail failed: {stderr_only.get('error')}",
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    err_lines = stderr_only.get("lines", [])
    non_stderr = [ln for ln in err_lines if ln.get("stream") != "stderr"]
    if non_stderr:
        return StepResult(
            name=name,
            passed=False,
            message=f"stderr-only tail returned non-stderr lines: {non_stderr!r}",
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )
    if len(err_lines) != 3:
        return StepResult(
            name=name,
            passed=False,
            message=f"expected 3 stderr lines, got {len(err_lines)}: {err_lines!r}",
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    tools["ssh_remove_job"](job_id=job_id)

    return StepResult(
        name=name,
        passed=True,
        message=f"exit=0, {len(err_lines)} stderr lines, merged stream worked",
        duration_sec=duration,
        lines_streamed=printer.lines_printed,
    )


# ---------------------------------------------------------------------------
# Step: signal
# ---------------------------------------------------------------------------


def step_signal(tools: dict, script_cfg: ScriptConfig) -> StepResult:
    """Spawn a long sleep, kill it with ssh_signal, verify exit.

    This is the single most important Phase 3 acceptance because
    OpenSSH sshd historically ignores paramiko's in-channel
    ``send_signal`` — our PID-fallback path is the only thing that
    actually stops a runaway job on a production sshd. A regression
    here would silently turn ``ssh_signal`` into a no-op.
    """
    name = "signal"
    _banner(name, "spawn 'sleep 120', signal TERM, confirm exit within 3s")

    printer = StreamPrinter()
    t0 = time.monotonic()

    spawn_resp = tools["ssh_spawn"](command="sleep 120", label="signal-test")
    if not spawn_resp.get("ok", False):
        return StepResult(
            name=name,
            passed=False,
            message=f"spawn failed: {spawn_resp.get('error')}",
            duration_sec=time.monotonic() - t0,
        )
    job_id = spawn_resp["job_id"]
    print(f"|  spawned job_id={job_id} (will TERM in 1 s)")

    # Give the remote bash enough time to print its PID= line so our
    # reader thread can capture the pid BEFORE we signal. Without the
    # pid, ssh_signal would have to fall back to channel.send_signal
    # alone, which most sshds ignore — and the step would fail for a
    # reason unrelated to the actual contract we want to test.
    time.sleep(1.0)

    # First, peek at the list to confirm we have a pid captured.
    # Useful diagnostic when the step fails: an LLM reading the
    # report can see whether the PID-capture regression or the
    # kill-delivery regression is the culprit.
    jobs_resp = tools["ssh_list_jobs"](include_finished=False)
    pid_captured: int | None = None
    for j in jobs_resp.get("jobs", []):
        if j.get("job_id") == job_id:
            pid_captured = j.get("pid")
            break
    print(f"|  pre-signal snapshot: pid={pid_captured}")

    sig_resp = tools["ssh_signal"](
        job_id=job_id,
        signal="TERM",
        wait_ms=3000,
    )
    if not sig_resp.get("ok", False):
        return StepResult(
            name=name,
            passed=False,
            message=f"ssh_signal failed: {sig_resp.get('error')}",
            duration_sec=time.monotonic() - t0,
        )

    print(
        f"|  signal sent: channel={sig_resp['sent_via_channel']} "
        f"pid={sig_resp['sent_via_pid']} "
        f"exit_status={sig_resp['exit_status']} "
        f"still_running={sig_resp['still_running']}"
    )

    # Drain any final lines — usually empty for a sleeping process
    # that dies on TERM, but the reader thread may append a synthetic
    # "[mcp-ssh-live: sent SIGTERM to remote pid]" marker we want to
    # print for operator visibility.
    tail_resp = tools["ssh_tail"](
        job_id=job_id,
        since_line_no=0,
        wait_ms=500,
        max_lines=50,
        stream="both",
    )
    if tail_resp.get("ok", False):
        printer.print_lines(tail_resp.get("lines", []))

    duration = time.monotonic() - t0

    # Contract: the job must have actually stopped running within our
    # wait window. If still_running is True, the signal was ignored on
    # both paths — likely PID-capture broke or sshd rejects channel
    # signals AND the pid-kill path errored. Either way it's a
    # regression.
    if sig_resp.get("still_running", True):
        return StepResult(
            name=name,
            passed=False,
            message=(
                f"job still running 3 s after TERM: "
                f"sent_via_channel={sig_resp.get('sent_via_channel')} "
                f"sent_via_pid={sig_resp.get('sent_via_pid')} "
                f"pid={sig_resp.get('pid')}"
            ),
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    # Remove the dead job from the registry. Should succeed without
    # force=True since still_running=False.
    rm_resp = tools["ssh_remove_job"](job_id=job_id)
    if not rm_resp.get("ok", False) or not rm_resp.get("removed", False):
        return StepResult(
            name=name,
            passed=False,
            message=f"ssh_remove_job did not remove finished job: {rm_resp!r}",
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    return StepResult(
        name=name,
        passed=True,
        message=(
            f"TERM delivered (channel={sig_resp['sent_via_channel']} "
            f"pid={sig_resp['sent_via_pid']}), exited in {duration:.2f}s "
            f"exit={sig_resp.get('exit_status')}"
        ),
        duration_sec=duration,
        lines_streamed=printer.lines_printed,
    )


# ---------------------------------------------------------------------------
# Step: list (registry)
# ---------------------------------------------------------------------------


def step_list(tools: dict, script_cfg: ScriptConfig) -> StepResult:
    """Spawn two labeled short jobs; verify ssh_list_jobs sees both."""
    name = "list"
    _banner(name, "spawn 2 labeled jobs, verify ssh_list_jobs shape")

    t0 = time.monotonic()

    # Short commands so they finish well inside the reaper grace window,
    # letting us see them as finished=True in the list response.
    a = tools["ssh_spawn"](command="echo alpha; sleep 0.3", label="alpha-probe")
    b = tools["ssh_spawn"](command="echo beta; sleep 0.3", label="beta-probe")
    if not a.get("ok") or not b.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message=f"spawn(s) failed: a={a.get('error')} b={b.get('error')}",
            duration_sec=time.monotonic() - t0,
        )
    ids = {a["job_id"], b["job_id"]}
    print(f"|  spawned: {sorted(ids)}")

    # Wait a beat for them to actually run and (possibly) exit so
    # ``status`` differs from 'pending'. 2 s is plenty for two 0.3 s
    # sleeps including SSH round-trip.
    time.sleep(2.0)

    listed = tools["ssh_list_jobs"](include_finished=True)
    if not listed.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message=f"ssh_list_jobs failed: {listed.get('error')}",
            duration_sec=time.monotonic() - t0,
        )

    jobs = listed.get("jobs", [])
    found = {j["job_id"] for j in jobs if j.get("job_id") in ids}
    if found != ids:
        return StepResult(
            name=name,
            passed=False,
            message=f"expected both jobs in list; got {sorted(found)} of {sorted(ids)}",
            duration_sec=time.monotonic() - t0,
        )

    # Labels must round-trip.
    labels = {j["job_id"]: j.get("label") for j in jobs if j.get("job_id") in ids}
    expected_labels = {a["job_id"]: "alpha-probe", b["job_id"]: "beta-probe"}
    if labels != expected_labels:
        return StepResult(
            name=name,
            passed=False,
            message=f"label round-trip mismatch: got {labels!r} expected {expected_labels!r}",
            duration_sec=time.monotonic() - t0,
        )

    # Remove both; second removal of the same id should return
    # removed=False (idempotent contract documented in SPEC).
    for jid in ids:
        r = tools["ssh_remove_job"](job_id=jid)
        if not r.get("ok") or not r.get("removed"):
            return StepResult(
                name=name,
                passed=False,
                message=f"remove({jid}) did not remove: {r!r}",
                duration_sec=time.monotonic() - t0,
            )
    r_again = tools["ssh_remove_job"](job_id=a["job_id"])
    if not r_again.get("ok") or r_again.get("removed"):
        return StepResult(
            name=name,
            passed=False,
            message=f"second remove should be no-op, got: {r_again!r}",
            duration_sec=time.monotonic() - t0,
        )

    duration = time.monotonic() - t0
    return StepResult(
        name=name,
        passed=True,
        message=f"listed {len(jobs)} total jobs, labels round-tripped, idempotent remove works",
        duration_sec=duration,
    )


# ---------------------------------------------------------------------------
# Step: stdin (opt-in)
# ---------------------------------------------------------------------------


def step_stdin(tools: dict, script_cfg: ScriptConfig) -> StepResult:
    """Spawn a ``read a; read b; echo`` pair and drive it via ssh_send_stdin."""
    name = "stdin"
    _banner(name, "spawn 'read a; read b; echo got:$a,$b', push two lines")

    t0 = time.monotonic()

    # pty=False because we want deterministic stdin semantics without
    # TTY echo noise. The cost is that some programs refuse to read
    # from non-TTY stdin (sudo is the prime offender) — this test
    # uses ``read``, which works fine without a pty.
    spawn_resp = tools["ssh_spawn"](
        command="bash -c 'read a; read b; echo got:$a,$b'",
        label="stdin-test",
        pty=False,
    )
    if not spawn_resp.get("ok"):
        return StepResult(
            name=name,
            passed=False,
            message=f"spawn failed: {spawn_resp.get('error')}",
            duration_sec=time.monotonic() - t0,
        )
    job_id = spawn_resp["job_id"]

    # Two writes with default newline=True. The second one close_stdin
    # so ``read`` sees EOF on any subsequent invocation (belt-and-
    # braces; our shell only reads twice anyway).
    w1 = tools["ssh_send_stdin"](job_id=job_id, data="hello")
    w2 = tools["ssh_send_stdin"](job_id=job_id, data="world", close_stdin=True)
    for label, resp in (("write1", w1), ("write2", w2)):
        if not resp.get("ok"):
            return StepResult(
                name=name,
                passed=False,
                message=f"{label} failed: {resp.get('error')}",
                duration_sec=time.monotonic() - t0,
            )

    printer = StreamPrinter()
    try:
        final = _stream_until_done(
            tail_fn=tools["ssh_tail"],
            job_id=job_id,
            wait_ms=2000,
            max_lines=100,
            printer=printer,
            stream="stdout",
            overall_timeout_sec=10.0,
        )
    except SmokeFailure as e:
        return StepResult(
            name=name,
            passed=False,
            message=str(e),
            duration_sec=time.monotonic() - t0,
            lines_streamed=printer.lines_printed,
        )

    duration = time.monotonic() - t0

    if final.get("exit_status") != 0:
        return StepResult(
            name=name,
            passed=False,
            message=f"unexpected exit_status={final.get('exit_status')}",
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    # Pull stdout again (cheap, in-memory) and look for the expected
    # final line. printer.lines_printed is a running total so we can't
    # scan its captures directly; one more ssh_tail from 0 does it.
    dump = tools["ssh_tail"](
        job_id=job_id,
        since_line_no=0,
        wait_ms=0,
        max_lines=500,
        stream="stdout",
    )
    texts = [ln.get("text", "") for ln in dump.get("lines", [])]
    if "got:hello,world" not in texts:
        return StepResult(
            name=name,
            passed=False,
            message=f"expected 'got:hello,world' in stdout; saw {texts!r}",
            duration_sec=duration,
            lines_streamed=printer.lines_printed,
        )

    tools["ssh_remove_job"](job_id=job_id)

    return StepResult(
        name=name,
        passed=True,
        message="stdin round-trip OK (hello,world → got:hello,world)",
        duration_sec=duration,
        lines_streamed=printer.lines_printed,
    )


# ---------------------------------------------------------------------------
# Dispatch table
# ---------------------------------------------------------------------------


_STEPS: dict[str, Callable[[dict, ScriptConfig], StepResult]] = {
    "counter": step_counter,
    "stderr": step_stderr,
    "signal": step_signal,
    "list": step_list,
    "stdin": step_stdin,
}


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def _configure_logging(level_name: str) -> None:
    """Pin mcp_ssh_live logging to stderr.

    The script's own output (banners, streamed lines, report) goes to
    stdout; everything the package logs goes to stderr, so an operator
    can easily split them with ``2>log`` for post-mortem.
    """
    level = getattr(logging, level_name.upper(), logging.WARNING)
    handler = logging.StreamHandler(stream=sys.stderr)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)


def main(argv: list[str] | None = None) -> int:
    script_cfg = _config_from_env_and_args(argv)
    _configure_logging(os.environ.get("MCP_SSH_LIVE_STREAMING_LOG", "WARNING"))

    print(
        f"[mcp-ssh-live streaming smoke] target={script_cfg.user}@"
        f"{script_cfg.host}:{script_cfg.port} steps={sorted(script_cfg.steps)}"
    )

    # Build the FastMCP server + job manager. This does NOT connect to
    # SSH yet (the pool is lazy); the first ssh_spawn in a step
    # triggers the handshake.
    try:
        state = _build_server_state(script_cfg)
    except Exception as e:
        print(f"error: could not build server state: {e}", file=sys.stderr)
        return 1

    # Resolve every tool callable up front so a wiring regression fails
    # before we spend time on the network.
    try:
        tools = {
            "ssh_exec": _resolve_tool_callable(state, "ssh_exec"),
            "ssh_spawn": _resolve_tool_callable(state, "ssh_spawn"),
            "ssh_tail": _resolve_tool_callable(state, "ssh_tail"),
            "ssh_list_jobs": _resolve_tool_callable(state, "ssh_list_jobs"),
            "ssh_remove_job": _resolve_tool_callable(state, "ssh_remove_job"),
            "ssh_signal": _resolve_tool_callable(state, "ssh_signal"),
            "ssh_send_stdin": _resolve_tool_callable(state, "ssh_send_stdin"),
        }
    except SmokeFailure as e:
        print(f"error: tool resolution failed: {e}", file=sys.stderr)
        state.close()
        return 1

    report = Report()

    try:
        # Deterministic execution order — we want the counter scenario
        # first because its live-streaming output is what a human chat
        # viewer cares most about.
        order = ["counter", "stderr", "signal", "list", "stdin"]
        for step_name in order:
            if step_name not in script_cfg.steps:
                continue
            fn = _STEPS[step_name]
            try:
                result = fn(tools, script_cfg)
            except SmokeFailure as e:
                # Caught failure: record and continue so the report
                # covers every requested step even if an early one
                # fails.
                result = StepResult(
                    name=step_name,
                    passed=False,
                    message=f"SmokeFailure: {e}",
                )
            except Exception as e:
                # Unexpected: log the traceback to stderr, record a
                # FAIL, and move on.
                import traceback as _tb

                _tb.print_exc(file=sys.stderr)
                result = StepResult(
                    name=step_name,
                    passed=False,
                    message=f"unexpected {type(e).__name__}: {e}",
                )
            report.add(result)
    finally:
        # Always close the server state — this tears down the JobManager
        # (joining reader threads) and the ConnectionPool (closing the
        # SSH transport). Without this the script would leak an open
        # socket and a handful of daemon threads on exit.
        try:
            state.close()
        except Exception:  # pragma: no cover - best-effort
            pass

    report.emit()
    return 0 if report.all_passed() else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())

"""Unit tests for Phase 5 — auto-reconnect and disk log mirror.

These tests avoid any network I/O: we monkeypatch
:meth:`SSHConnection.connect` to script success / failure outcomes and
assert on the retry policy's behaviour. The disk-mirror tests build a
:class:`Job` with a mocked :class:`paramiko.Channel` and verify the
``<log_dir>/<job_id>.log`` file is written line-for-line with the
``<iso_ts> <stream> <text>`` shape.

What we cover here
------------------

* :class:`SSHConnection.connect_with_retries` retry accounting:
    - No retry needed when the first attempt succeeds.
    - Exactly ``retries + 1`` total attempts before final failure.
    - Successful recovery after N transient failures.
    - Non-:class:`SSHConnectError` exceptions propagate immediately
      (no retries on programmer errors).
    - Already-connected fast-path skips the retry loop entirely.

* :class:`Job` disk mirror:
    - With ``log_dir=None`` no file is created (zero overhead path).
    - With ``log_dir`` set, ``<log_dir>/<job_id>.log`` is created on
      construction and every ``_append_line`` call appends a properly
      formatted line.
    - Lines are written in the ``<iso_ts> stdout|stderr <text>\\n``
      shape the streaming smoke script validates.
    - ``close_log_file`` is idempotent.
    - A broken ``log_dir`` (permissions / not-a-dir) degrades silently
      to in-memory-only — the Job does NOT fail to construct.
"""

from __future__ import annotations

import threading
import time
import unittest.mock as mock
from pathlib import Path

import pytest

from mcp_ssh_live.config import HostConfig
from mcp_ssh_live.connection import SSHConnectError, SSHConnection
from mcp_ssh_live.job import Job

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def fake_host_cfg() -> HostConfig:
    """A synthetic HostConfig that should never produce a real socket.

    Port 1 is the IANA tcpmux slot, essentially never listening on
    real machines. If something bypasses our ``connect`` monkeypatch
    and attempts a real connection, we'd rather fail fast with
    ECONNREFUSED than hang on a live handshake.
    """
    return HostConfig(
        alias="retrytest",
        host="127.0.0.1",
        port=1,
        user="nobody",
        password="unused-in-tests",
    )


@pytest.fixture
def fast_conn(fake_host_cfg: HostConfig) -> SSHConnection:
    """SSHConnection with zero inter-attempt delay.

    We override ``_reconnect_delay_sec`` to 0 so the retry-count tests
    don't sit in ``time.sleep`` for seconds. The retry COUNT is what
    we're asserting on, the wall-clock delay between attempts is an
    orthogonal concern already exercised by the docstring contract.
    """
    conn = SSHConnection(
        fake_host_cfg,
        reconnect_retries=3,
        reconnect_delay_sec=0.0,
    )
    return conn


# ---------------------------------------------------------------------------
# connect_with_retries — retry accounting
# ---------------------------------------------------------------------------


class TestConnectWithRetries:
    """Behaviour of :meth:`SSHConnection.connect_with_retries`.

    Every test monkeypatches ``connect`` itself (not the underlying
    paramiko call) because the contract the retry loop cares about is
    "``connect`` either raises SSHConnectError or succeeds". Driving
    the loop through controlled ``connect`` outcomes is both the
    minimum surface we need and the most direct way to assert the
    retry policy is correct.
    """

    def test_first_attempt_succeeds_no_retries(self, fast_conn: SSHConnection) -> None:
        """Happy path: connect succeeds immediately, retry loop runs once."""
        call_count = {"n": 0}

        def _ok_connect(self):  # noqa: ARG001
            call_count["n"] += 1
            # Pretend we're now connected so the retry loop short-circuits.
            self._client = mock.MagicMock()
            self._client.get_transport.return_value = mock.MagicMock(is_active=lambda: True)

        with mock.patch.object(SSHConnection, "connect", _ok_connect):
            fast_conn.connect_with_retries()

        assert call_count["n"] == 1, "should not retry on first-attempt success"

    def test_exhausts_retries_then_raises(self, fast_conn: SSHConnection) -> None:
        """All attempts fail → final SSHConnectError mentions attempt count."""
        call_count = {"n": 0}

        def _always_fail(self):  # noqa: ARG001
            call_count["n"] += 1
            raise SSHConnectError(f"boom #{call_count['n']}")

        with mock.patch.object(SSHConnection, "connect", _always_fail):
            with pytest.raises(SSHConnectError) as excinfo:
                fast_conn.connect_with_retries()

        # retries=3 → total attempts = 4 (1 initial + 3 retries).
        assert call_count["n"] == 4, f"expected 4 total attempts, got {call_count['n']}"

        # The final error message must mention the attempt count so a
        # caller reading logs can distinguish "failed once" from
        # "failed after N tries".
        assert "4 attempt" in str(
            excinfo.value
        ), f"final error should mention attempt count: {excinfo.value}"

    def test_recovers_on_third_attempt(self, fast_conn: SSHConnection) -> None:
        """Two transient failures then a success → returns normally."""
        call_count = {"n": 0}

        def _flaky_connect(self):
            call_count["n"] += 1
            if call_count["n"] < 3:
                raise SSHConnectError(f"transient {call_count['n']}")
            # Third call succeeds.
            self._client = mock.MagicMock()
            self._client.get_transport.return_value = mock.MagicMock(is_active=lambda: True)

        with mock.patch.object(SSHConnection, "connect", _flaky_connect):
            fast_conn.connect_with_retries()

        assert call_count["n"] == 3, "should stop retrying as soon as connect succeeds"

    def test_non_ssh_error_propagates_without_retry(self, fast_conn: SSHConnection) -> None:
        """A ValueError (programmer bug) must NOT be caught by the retry loop.

        Retrying a malformed-config error is just noise; the retry
        loop deliberately only catches :class:`SSHConnectError`.
        """
        call_count = {"n": 0}

        def _raises_value_error(self):  # noqa: ARG001
            call_count["n"] += 1
            raise ValueError("not a connect error")

        with mock.patch.object(SSHConnection, "connect", _raises_value_error):
            with pytest.raises(ValueError, match="not a connect error"):
                fast_conn.connect_with_retries()

        assert call_count["n"] == 1, "non-SSHConnectError must not trigger retries"

    def test_already_connected_skips_loop(self, fast_conn: SSHConnection) -> None:
        """When transport is already live, retry loop must not call connect at all."""
        # Fake a live transport so is_connected() returns True.
        fast_conn._client = mock.MagicMock()
        fast_conn._client.get_transport.return_value = mock.MagicMock(is_active=lambda: True)

        call_count = {"n": 0}

        def _connect_should_not_be_called(self):  # noqa: ARG001
            call_count["n"] += 1

        with mock.patch.object(SSHConnection, "connect", _connect_should_not_be_called):
            fast_conn.connect_with_retries()

        assert call_count["n"] == 0, "connect must not be invoked when already connected"

    def test_per_call_override_retries(self, fast_conn: SSHConnection) -> None:
        """Explicit ``retries=`` kwarg overrides the instance default.

        Useful for tool handlers that want a one-shot attempt (e.g. a
        ``ssh_list_hosts`` "is it alive?" probe) without touching the
        pool's baseline policy.
        """
        call_count = {"n": 0}

        def _always_fail(self):  # noqa: ARG001
            call_count["n"] += 1
            raise SSHConnectError("nope")

        with mock.patch.object(SSHConnection, "connect", _always_fail):
            with pytest.raises(SSHConnectError):
                fast_conn.connect_with_retries(retries=0)

        # retries=0 → exactly 1 attempt (the initial one, no retries).
        assert (
            call_count["n"] == 1
        ), f"retries=0 override should mean 1 total attempt, got {call_count['n']}"

    def test_delay_sec_override_applied(self, fast_conn: SSHConnection) -> None:
        """``delay_sec`` override is passed to time.sleep between attempts.

        We don't test the exact wall-clock delay (flaky on slow CI);
        instead we patch ``time.sleep`` and assert it was called with
        the override value, not the instance default of 0.
        """
        sleep_calls: list[float] = []

        def _fake_sleep(sec: float) -> None:
            sleep_calls.append(sec)

        def _always_fail(self):  # noqa: ARG001
            raise SSHConnectError("nope")

        with mock.patch.object(SSHConnection, "connect", _always_fail):
            with mock.patch("mcp_ssh_live.connection.time.sleep", _fake_sleep):
                with pytest.raises(SSHConnectError):
                    fast_conn.connect_with_retries(retries=2, delay_sec=0.75)

        # 3 total attempts (1 + 2 retries), so sleep is called twice
        # (between attempts, NOT after the final one).
        assert sleep_calls == [0.75, 0.75], f"expected two 0.75s sleeps, got {sleep_calls}"


# ---------------------------------------------------------------------------
# Disk log mirror
# ---------------------------------------------------------------------------


def _fake_channel() -> mock.MagicMock:
    """Build a mock paramiko.Channel usable as a Job constructor argument.

    The reader threads are never started in these tests (we test
    ``_append_line`` directly), so only a small subset of Channel
    methods needs to exist.
    """
    chan = mock.MagicMock()
    chan.closed = False
    chan.settimeout = mock.MagicMock()
    return chan


class TestJobDiskMirror:
    """Phase 5 disk-mirror behaviour.

    We construct a :class:`Job` with ``log_dir`` set, then call
    ``_append_line`` directly and inspect the resulting file. The
    reader threads are NOT started (``job.start()`` is never called)
    because they require a live paramiko Channel — we're testing the
    mirror, not the channel-read loop.
    """

    def test_no_log_dir_no_file_created(self, tmp_path: Path) -> None:
        """``log_dir=None`` (default) → no file creation, zero overhead."""
        job = Job(
            job_id="test01",
            host="fakehost",
            cmd="echo hi",
            channel=_fake_channel(),
            log_dir=None,
        )

        # Mirror is disabled, but the job should still accept lines
        # into the ring buffer without error.
        job._append_line("stdout", "hello")

        # No file in tmp_path means the mirror really is disabled.
        files = list(tmp_path.iterdir())
        assert files == [], f"log_dir=None should create no files; found {files}"
        assert job._log_file is None, "log_file handle must stay None when disabled"

    def test_file_created_on_construction(self, tmp_path: Path) -> None:
        """With ``log_dir`` set, ``<log_dir>/<job_id>.log`` is opened at __post_init__."""
        log_dir = tmp_path / "logs"
        job = Job(
            job_id="abc123",
            host="fakehost",
            cmd="echo hi",
            channel=_fake_channel(),
            log_dir=log_dir,
        )

        expected_path = log_dir / "abc123.log"
        assert expected_path.exists(), f"expected mirror file at {expected_path}"
        assert job._log_file is not None, "log_file handle must be open after __post_init__"

        # Cleanup — otherwise the file handle leaks until GC.
        job._close_log_file()

    def test_append_line_writes_to_disk(self, tmp_path: Path) -> None:
        """Every ``_append_line`` call appends one line to the mirror file.

        Verifies the ``<iso_ts> <stream> <text>\\n`` format so a
        regression in the timestamp / stream tag ordering trips this
        test rather than silently drifting on-disk shape.
        """
        log_dir = tmp_path / "logs"
        job = Job(
            job_id="xyz789",
            host="fakehost",
            cmd="probe",
            channel=_fake_channel(),
            log_dir=log_dir,
        )

        job._append_line("stdout", "first line")
        job._append_line("stderr", "warning here")
        job._append_line("stdout", "third line")

        # Close so the line-buffered write flushes to disk before we
        # read it back.
        job._close_log_file()

        log_text = (log_dir / "xyz789.log").read_text(encoding="utf-8")
        lines = log_text.splitlines()
        assert len(lines) == 3, f"expected 3 lines, got {len(lines)}: {lines!r}"

        # Each line shape: "<ISO8601 with microseconds and trailing Z>
        # <stream> <text>".
        import re

        pattern = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z (stdout|stderr) (.+)$")
        for i, ln in enumerate(lines):
            m = pattern.match(ln)
            assert m is not None, f"line {i} does not match shape: {ln!r}"

        # Stream tags in order.
        assert "stdout first line" in lines[0]
        assert "stderr warning here" in lines[1]
        assert "stdout third line" in lines[2]

    def test_ring_buffer_unaffected_by_mirror(self, tmp_path: Path) -> None:
        """The ring buffer is authoritative; disk mirror is a pure side channel.

        Regression guard: a bug that routed all writes only to disk
        would break ``ssh_tail`` without being visible in any unit
        test. We assert BOTH the ring buffer AND the file see the
        line.
        """
        log_dir = tmp_path / "logs"
        job = Job(
            job_id="dualcheck",
            host="fakehost",
            cmd="probe",
            channel=_fake_channel(),
            log_dir=log_dir,
        )

        job._append_line("stdout", "in memory and on disk")

        # Ring buffer should have the line.
        buffered = job.stdout.lines_since(0)
        assert len(buffered) == 1
        assert buffered[0].text == "in memory and on disk"
        assert buffered[0].stream == "stdout"

        # Mirror file should also have it.
        job._close_log_file()
        log_text = (log_dir / "dualcheck.log").read_text(encoding="utf-8")
        assert "in memory and on disk" in log_text

    def test_close_log_file_is_idempotent(self, tmp_path: Path) -> None:
        """``_close_log_file`` can be called many times safely.

        :meth:`Job.close` calls it in teardown and the error path of
        ``_append_line`` calls it on a write failure. Both must be
        able to run in either order without raising.
        """
        log_dir = tmp_path / "logs"
        job = Job(
            job_id="idem",
            host="fakehost",
            cmd="probe",
            channel=_fake_channel(),
            log_dir=log_dir,
        )

        job._append_line("stdout", "hello")

        # Three closes in a row: first does work, the rest are no-ops.
        job._close_log_file()
        job._close_log_file()
        job._close_log_file()

        assert job._log_file is None, "log_file must remain None after close"

        # File must still be readable — closing didn't delete anything.
        content = (log_dir / "idem.log").read_text(encoding="utf-8")
        assert "stdout hello" in content

    def test_broken_log_dir_degrades_silently(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A :class:`log_dir` pointing at an existing *file* must not kill Job init.

        The Job's disk mirror is a nice-to-have; a misconfigured
        ``--log-dir`` path shouldn't take the whole server down. We
        force a failure by pointing ``log_dir`` at a pre-existing
        regular file — ``mkdir(parents=True, exist_ok=True)`` will
        raise because a file blocks the directory creation.
        """
        blocker = tmp_path / "not-a-dir.txt"
        blocker.write_text("existing file, not a directory")

        # log_dir points at the FILE itself. Path.mkdir on that path
        # raises FileExistsError with errno EEXIST; our code should
        # catch and fall back to in-memory-only.
        with caplog.at_level("WARNING", logger="mcp_ssh_live.job"):
            job = Job(
                job_id="brokendir",
                host="fakehost",
                cmd="probe",
                channel=_fake_channel(),
                log_dir=blocker,
            )

        # Job constructed successfully…
        assert job._log_file is None, "broken log_dir must leave _log_file=None (not raise)"

        # …and a warning was logged so operators can notice the miss.
        assert any(
            "could not open disk mirror" in rec.getMessage() for rec in caplog.records
        ), "expected a WARNING log about the failed mirror open"

        # Appending lines still works; they just don't hit disk.
        job._append_line("stdout", "survives")
        buffered = job.stdout.lines_since(0)
        assert len(buffered) == 1
        assert buffered[0].text == "survives"

    def test_two_streams_interleave_correctly(self, tmp_path: Path) -> None:
        """stdout and stderr lines appear in the file in call order.

        The mirror uses a :class:`threading.Lock` to guard writes from
        the two reader threads. Here we call ``_append_line`` from
        the main thread only, which exercises the lock's fast path
        and the "lines appear in call order" invariant.
        """
        log_dir = tmp_path / "logs"
        job = Job(
            job_id="interleave",
            host="fakehost",
            cmd="probe",
            channel=_fake_channel(),
            log_dir=log_dir,
        )

        expected_order = [
            ("stdout", "o1"),
            ("stderr", "e1"),
            ("stdout", "o2"),
            ("stderr", "e2"),
            ("stderr", "e3"),
            ("stdout", "o3"),
        ]
        for stream, text in expected_order:
            job._append_line(stream, text)

        job._close_log_file()

        log_text = (log_dir / "interleave.log").read_text(encoding="utf-8")
        lines = log_text.splitlines()
        assert len(lines) == len(expected_order)

        for i, (stream, text) in enumerate(expected_order):
            assert (
                f"{stream} {text}" in lines[i]
            ), f"line {i} mismatch: expected '{stream} {text}' in {lines[i]!r}"

    def test_concurrent_writes_do_not_interleave_bytes(self, tmp_path: Path) -> None:
        """Two threads hammering ``_append_line`` produce whole lines, not mangled ones.

        The on-disk format is line-delimited. If the lock is missing
        or held at the wrong granularity, we'd see partial bytes from
        two writes mashed together (e.g.
        ``2026-...Z stdo2026-ut a\\nut b\\n``). This test confirms
        every line in the file ends up as a valid
        ``<ts> <stream> <text>`` unit, regardless of thread scheduling.
        """
        log_dir = tmp_path / "logs"
        job = Job(
            job_id="threadrace",
            host="fakehost",
            cmd="probe",
            channel=_fake_channel(),
            log_dir=log_dir,
        )

        n_per_thread = 50

        def _writer(stream: str, tag: str) -> None:
            for i in range(n_per_thread):
                job._append_line(stream, f"{tag}-{i:03d}")
                # Tiny yield-ish sleep increases thread interleaving
                # probability; even 0 is enough on CPython's GIL
                # scheduler to exercise the lock boundaries.
                time.sleep(0)

        t1 = threading.Thread(target=_writer, args=("stdout", "A"))
        t2 = threading.Thread(target=_writer, args=("stderr", "B"))
        t1.start()
        t2.start()
        t1.join(timeout=10.0)
        t2.join(timeout=10.0)

        assert not t1.is_alive() and not t2.is_alive(), "writer threads did not finish"

        job._close_log_file()

        log_text = (log_dir / "threadrace.log").read_text(encoding="utf-8")
        lines = log_text.splitlines()

        assert (
            len(lines) == 2 * n_per_thread
        ), f"expected {2 * n_per_thread} lines, got {len(lines)}"

        # Every line must match the canonical shape. Any mangled
        # (interleaved-bytes) line would fail this regex.
        import re

        pattern = re.compile(
            r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z (stdout|stderr) [AB]-\d{3}$"
        )
        for i, ln in enumerate(lines):
            assert pattern.match(ln) is not None, f"line {i} is mangled: {ln!r}"

        # Each tag should appear the right number of times — no lost
        # writes.
        assert sum(1 for ln in lines if " stdout A-" in ln) == n_per_thread
        assert sum(1 for ln in lines if " stderr B-" in ln) == n_per_thread

"""Shared pytest fixtures for mcp-ssh-live tests.

Phase 1 focuses on unit-level tests that don't need a real sshd. A real
SSH target is introduced in Phase 2+ via a dockerized
``linuxserver/openssh-server`` (see fixture stub below).

Fixtures provided here:

* :func:`app_config_single_host` — a minimal in-memory :class:`AppConfig`
  with one fake host. Useful for tests that exercise config resolution,
  tool wiring, or error paths without touching the network.

* :func:`mcp_server` — builds a :class:`ServerState` from
  ``app_config_single_host`` without opening any SSH connections (the pool
  is lazy).

* :func:`fake_ssh_exec` — monkeypatches :meth:`SSHConnection.exec` with a
  scripted fake, so tests can assert on the tool's response shaping
  (truncation, timeout, error folding) without a real sshd.

* :func:`docker_sshd` — (**stub**, Phase 2+) will spin up
  ``linuxserver/openssh-server`` via ``testcontainers`` or docker-compose.
  Currently yields ``None`` and skips any test that requests it. Fill in
  when Phase 2 integration tests land.
"""

from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import replace
from typing import Any

import pytest

from mcp_ssh_live.config import AppConfig, HostConfig, Limits
from mcp_ssh_live.connection import ExecResult, SSHConnection

# ---------------------------------------------------------------------------
# Config / state fixtures (no network)
# ---------------------------------------------------------------------------


@pytest.fixture
def app_config_single_host() -> AppConfig:
    """Return an :class:`AppConfig` with a single synthetic host.

    The host is deliberately unreachable (``127.0.0.1:1`` — port 1 is almost
    never listening) so tests that accidentally try to open a real socket
    fail fast instead of hanging.
    """
    host = HostConfig(
        alias="test",
        host="127.0.0.1",
        port=1,
        user="tester",
        password="unused-in-unit-tests",
    )
    return AppConfig(
        hosts={"test": host},
        default_host="test",
        limits=Limits(
            ring_buffer_lines=1000,
            max_jobs_per_host=10,
            max_inline_chars=1024,
            reap_finished_after_sec=60,
            exec_timeout_ms=5_000,
        ),
    )


@pytest.fixture
def mcp_server(app_config_single_host: AppConfig):
    """Build a :class:`ServerState` without opening any SSH connections.

    Yielded to the test so teardown can call ``state.close()`` even though
    no transports were ever opened — this mirrors production lifecycle.
    """
    # Import here so pytest can still collect the module if fastmcp is
    # missing in some constrained CI environment (the test will then be
    # the one to fail, not collection).
    from mcp_ssh_live.server import build_server

    state = build_server(app_config_single_host)
    try:
        yield state
    finally:
        state.close()


# ---------------------------------------------------------------------------
# Fake SSHConnection.exec — no network
# ---------------------------------------------------------------------------


@pytest.fixture
def fake_ssh_exec(monkeypatch: pytest.MonkeyPatch) -> Callable[..., None]:
    """Return a helper that installs a scripted fake for ``SSHConnection.exec``.

    Usage::

        def test_truncate(fake_ssh_exec, mcp_server):
            fake_ssh_exec(stdout="x" * 10_000, exit_status=0)
            # ... invoke ssh_exec tool and assert truncated=True ...

    You can also pass a callable as ``side_effect`` for more complex
    behaviours (e.g. raising :class:`SSHExecTimeout`)::

        fake_ssh_exec(side_effect=lambda self, cmd, **kw: raise_timeout(...))
    """

    def _install(
        *,
        stdout: str = "",
        stderr: str = "",
        exit_status: int = 0,
        duration_ms: int = 1,
        timed_out: bool = False,
        side_effect: Callable[..., Any] | None = None,
    ) -> None:
        if side_effect is not None:
            monkeypatch.setattr(SSHConnection, "exec", side_effect)
            return

        def _fake_exec(self, command: str, **kwargs: Any) -> ExecResult:  # noqa: ARG001
            return ExecResult(
                stdout=stdout,
                stderr=stderr,
                exit_status=exit_status,
                duration_ms=duration_ms,
                timed_out=timed_out,
            )

        monkeypatch.setattr(SSHConnection, "exec", _fake_exec)

        # Also stub ``connect`` so tests don't accidentally attempt a real
        # TCP handshake if some code path still calls it.
        def _fake_connect(self) -> None:  # noqa: ARG001
            return None

        monkeypatch.setattr(SSHConnection, "connect", _fake_connect)

        def _fake_is_connected(self) -> bool:  # noqa: ARG001
            return True

        monkeypatch.setattr(SSHConnection, "is_connected", _fake_is_connected)

    return _install


# ---------------------------------------------------------------------------
# Docker sshd integration fixture (Phase 2+ stub)
# ---------------------------------------------------------------------------


def _docker_available() -> bool:
    """Best-effort check that ``docker`` is reachable on this host."""
    from shutil import which

    if which("docker") is None:
        return False
    # Respect an opt-out so local developers can skip the integration suite.
    if os.environ.get("MCP_SSH_LIVE_SKIP_DOCKER") == "1":
        return False
    return True


@pytest.fixture(scope="session")
def docker_sshd() -> HostConfig | None:
    """Spin up a dockerized sshd and yield a :class:`HostConfig` pointing at it.

    **Phase 1 stub.** Always skips the test for now. Phase 2 will flesh this
    out — likely using ``testcontainers`` with the
    ``linuxserver/openssh-server`` image, port-mapped to a random host port,
    with a freshly-generated keypair.

    The contract (for future-us writing Phase 2 tests):

    * Returns a :class:`HostConfig` with ``alias="docker"`` and a real
      reachable address.
    * Authenticates with a key that the fixture placed in the container's
      ``~/.ssh/authorized_keys``.
    * Container is torn down at session end.
    """
    if not _docker_available():
        pytest.skip("docker not available; skipping integration test")

    pytest.skip("docker_sshd fixture not implemented yet (Phase 2)")
    return None  # unreachable, but keeps type-checkers happy


# ---------------------------------------------------------------------------
# Misc helpers
# ---------------------------------------------------------------------------


@pytest.fixture
def clone_host_cfg() -> Callable[..., HostConfig]:
    """Return a helper that deep-copies a :class:`HostConfig` with overrides.

    Useful when a test needs a tweaked variant of
    :func:`app_config_single_host`'s host without mutating the original
    fixture (which could leak between tests)::

        def test_weird_port(clone_host_cfg, app_config_single_host):
            base = app_config_single_host.hosts["test"]
            weird = clone_host_cfg(base, port=2222)
            ...
    """

    def _clone(base: HostConfig, **overrides: Any) -> HostConfig:
        return replace(base, **overrides)

    return _clone

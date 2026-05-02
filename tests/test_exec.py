"""Unit tests for Phase 1 — ``ssh_exec`` tool and config plumbing.

These tests deliberately avoid any network I/O: the :func:`fake_ssh_exec`
fixture (see ``conftest.py``) monkeypatches :meth:`SSHConnection.exec`, so
they run fast and deterministically anywhere Python can import the package.

Integration tests against a real sshd land in Phase 2 via the
``docker_sshd`` fixture.

What we cover here:

* Config round-trip: CLI overrides, ``--host`` spec parsing, TOML loading.
* ``HostConfig.validate()`` rejects obviously broken configs.
* ``ssh_exec`` response shaping:
    - happy path (stdout/stderr/exit_status passthrough),
    - truncation when output exceeds ``max_inline_chars``,
    - timeout folding (``SSHExecTimeout`` → structured response),
    - connection-error folding (``SSHConnectError`` → structured response),
    - unknown-host config error folding.
* PID-wrapper builder shape (so the later Phase 2 code that parses ``PID=``
  keeps working).
"""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from mcp_ssh_live.config import (
    AppConfig,
    CliOverrides,
    ConfigError,
    HostConfig,
    apply_cli_overrides,
    config_from_toml,
    load_toml,
    parse_host_spec,
)
from mcp_ssh_live.connection import (
    SSHConnectError,
    SSHExecTimeout,
    _extract_pid,
    build_pid_wrapper,
)

# ---------------------------------------------------------------------------
# Helpers — call the registered ``ssh_exec`` tool on a FastMCP server
# ---------------------------------------------------------------------------


def _find_ssh_exec_callable(mcp_server) -> object:
    """Dig out the actual Python callable registered as ``ssh_exec``.

    FastMCP's tool registry layout has wobbled across versions:

    * 3.x (current): ``await FastMCP.get_tool(name)`` returns a
      ``FunctionTool`` whose ``.fn`` attribute is the original Python
      callable. ``get_tool`` is a coroutine.
    * 2.x: tools lived on a ``_tool_manager`` with a sync ``get_tool``.
    * Older: a plain ``_tools`` dict.

    We probe all three. If nothing matches, we ``pytest.skip`` rather than
    fail — the ``build_server()`` fixture already validated that the tool
    was *registered*; we just couldn't introspect it.
    """
    import asyncio
    import inspect

    mcp = mcp_server.mcp
    entry = None

    # Shape 1 (FastMCP 3.x): ``await mcp.get_tool("ssh_exec")``.
    getter = getattr(mcp, "get_tool", None)
    if callable(getter):
        try:
            result = getter("ssh_exec")
            if inspect.iscoroutine(result):
                result = asyncio.run(result)
            entry = result
        except Exception:
            entry = None

    # Shape 2 (FastMCP 2.x): ``mcp._tool_manager.get_tool("ssh_exec")``.
    if entry is None:
        for attr in ("_tool_manager", "tool_manager", "_tools", "tools"):
            obj = getattr(mcp, attr, None)
            if obj is None:
                continue
            mgr_getter = getattr(obj, "get_tool", None)
            if callable(mgr_getter):
                try:
                    entry = mgr_getter("ssh_exec")
                except Exception:
                    entry = None
                if entry is not None:
                    break
            if isinstance(obj, dict):
                entry = obj.get("ssh_exec")
                if entry is not None:
                    break

    if entry is not None:
        # ``FunctionTool.fn`` is the original Python callable on 3.x.
        for fn_attr in ("fn", "func", "handler", "callback"):
            fn = getattr(entry, fn_attr, None)
            if callable(fn):
                return fn
        # Fallbacks: ``.run`` on 3.x is async (takes MCP arguments dict);
        # only use it if the plain callable wasn't found.
        if callable(entry):
            return entry

    pytest.skip(
        "could not locate the ssh_exec callable on the FastMCP app "
        "(fastmcp internal layout changed); tool wiring still validated by "
        "the fact that build_server() succeeded."
    )
    return None  # unreachable


# ---------------------------------------------------------------------------
# parse_host_spec — the CLI --host micro-grammar
# ---------------------------------------------------------------------------


class TestParseHostSpec:
    def test_plain_host(self) -> None:
        assert parse_host_spec("1.2.3.4") == ("default", "1.2.3.4", 22)

    def test_host_with_port(self) -> None:
        assert parse_host_spec("1.2.3.4:2222") == ("default", "1.2.3.4", 2222)

    def test_alias_host(self) -> None:
        assert parse_host_spec("prod=1.2.3.4") == ("prod", "1.2.3.4", 22)

    def test_alias_host_port(self) -> None:
        assert parse_host_spec("prod=1.2.3.4:2222") == ("prod", "1.2.3.4", 2222)

    def test_whitespace_stripped(self) -> None:
        assert parse_host_spec("  prod = 1.2.3.4:22 ") == ("prod", "1.2.3.4", 22)

    def test_empty_rejected(self) -> None:
        with pytest.raises(ConfigError):
            parse_host_spec("")

    def test_empty_alias_rejected(self) -> None:
        with pytest.raises(ConfigError):
            parse_host_spec("=1.2.3.4")

    def test_empty_host_rejected(self) -> None:
        with pytest.raises(ConfigError):
            parse_host_spec("prod=")

    def test_bad_port_rejected(self) -> None:
        with pytest.raises(ConfigError):
            parse_host_spec("1.2.3.4:not-a-port")


# ---------------------------------------------------------------------------
# HostConfig.validate
# ---------------------------------------------------------------------------


class TestHostConfigValidate:
    def test_ok_with_password(self) -> None:
        HostConfig(alias="a", host="x", user="u", password="p").validate()

    def test_ok_with_password_env(self) -> None:
        HostConfig(alias="a", host="x", user="u", password_env="SSH_PASSWORD").validate()

    def test_missing_auth_rejected(self) -> None:
        with pytest.raises(ConfigError, match="password.*key"):
            HostConfig(alias="a", host="x", user="u").validate()

    def test_empty_host_rejected(self) -> None:
        with pytest.raises(ConfigError, match="'host' is required"):
            HostConfig(alias="a", host="", user="u", password="p").validate()

    def test_bad_port_rejected(self) -> None:
        with pytest.raises(ConfigError, match="invalid port"):
            HostConfig(alias="a", host="x", port=0, user="u", password="p").validate()

    def test_missing_key_file_rejected(self, tmp_path: Path) -> None:
        missing = tmp_path / "nope.key"
        with pytest.raises(ConfigError, match="key file does not exist"):
            HostConfig(alias="a", host="x", user="u", key=str(missing)).validate()

    def test_resolve_password_from_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("MCP_TEST_PW", "test-fixture-not-a-real-password")
        hc = HostConfig(alias="a", host="x", user="u", password_env="MCP_TEST_PW")
        assert hc.resolve_password() == "test-fixture-not-a-real-password"

    def test_resolve_password_missing_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("MCP_TEST_PW_DOES_NOT_EXIST", raising=False)
        hc = HostConfig(alias="a", host="x", user="u", password_env="MCP_TEST_PW_DOES_NOT_EXIST")
        assert hc.resolve_password() is None


# ---------------------------------------------------------------------------
# TOML config loading
# ---------------------------------------------------------------------------


class TestTomlConfig:
    def test_round_trip(self, tmp_path: Path) -> None:
        p = tmp_path / "config.toml"
        p.write_text(
            textwrap.dedent("""
                default_host = "prod"

                [hosts.prod]
                host = "1.2.3.4"
                port = 2222
                user = "root"
                password_env = "PROD_PASS"

                [hosts.stage]
                host = "10.0.0.5"
                user = "deploy"
                key = "~/.ssh/stage_key"

                [limits]
                ring_buffer_lines = 500
                max_jobs_per_host = 7
                max_inline_chars = 2048
                reap_finished_after_sec = 30
                exec_timeout_ms = 10000

                [server]
                insecure_auto_add = true
                """).strip(),
            encoding="utf-8",
        )
        cfg = config_from_toml(load_toml(p))

        assert set(cfg.hosts) == {"prod", "stage"}
        assert cfg.default_host == "prod"
        prod = cfg.hosts["prod"]
        assert (prod.host, prod.port, prod.user) == ("1.2.3.4", 2222, "root")
        assert prod.password_env == "PROD_PASS"
        stage = cfg.hosts["stage"]
        assert stage.key == "~/.ssh/stage_key"
        assert cfg.limits.ring_buffer_lines == 500
        assert cfg.limits.max_jobs_per_host == 7
        assert cfg.limits.max_inline_chars == 2048
        assert cfg.limits.reap_finished_after_sec == 30
        assert cfg.limits.exec_timeout_ms == 10_000
        assert cfg.insecure_auto_add_host_keys is True

    def test_missing_file_yields_empty_dict(self, tmp_path: Path) -> None:
        assert load_toml(tmp_path / "nope.toml") == {}

    def test_invalid_toml_raises(self, tmp_path: Path) -> None:
        p = tmp_path / "bad.toml"
        p.write_text("this is = not = toml = [", encoding="utf-8")
        with pytest.raises(ConfigError, match="invalid TOML"):
            load_toml(p)

    def test_hosts_must_be_table(self) -> None:
        with pytest.raises(ConfigError, match=r"\[hosts\] must be a table"):
            config_from_toml({"hosts": "not a table"})


# ---------------------------------------------------------------------------
# CLI overrides merging
# ---------------------------------------------------------------------------


class TestApplyCliOverrides:
    def test_single_host_sets_default(self) -> None:
        cfg = AppConfig()
        apply_cli_overrides(
            cfg,
            CliOverrides(
                host_specs=["1.2.3.4"],
                user="root",
                password_env="SSH_PASSWORD",
            ),
        )
        assert set(cfg.hosts) == {"default"}
        assert cfg.default_host == "default"
        hc = cfg.hosts["default"]
        assert (hc.host, hc.port, hc.user) == ("1.2.3.4", 22, "root")
        assert hc.password_env == "SSH_PASSWORD"

    def test_alias_flag_renames_single_host(self) -> None:
        cfg = AppConfig()
        apply_cli_overrides(
            cfg,
            CliOverrides(
                host_specs=["1.2.3.4"],
                user="root",
                password_env="SSH_PASSWORD",
                alias="prod",
            ),
        )
        assert set(cfg.hosts) == {"prod"}
        assert cfg.default_host == "prod"

    def test_multiple_hosts_no_implicit_default(self) -> None:
        cfg = AppConfig()
        apply_cli_overrides(
            cfg,
            CliOverrides(
                host_specs=["prod=1.1.1.1", "stage=2.2.2.2"],
                user="root",
                password_env="SSH_PASSWORD",
            ),
        )
        assert set(cfg.hosts) == {"prod", "stage"}
        assert cfg.default_host is None  # caller must pick

    def test_duplicate_aliases_rejected(self) -> None:
        cfg = AppConfig()
        with pytest.raises(ConfigError, match="duplicate"):
            apply_cli_overrides(
                cfg,
                CliOverrides(
                    host_specs=["prod=1.1.1.1", "prod=2.2.2.2"],
                    user="root",
                    password_env="SSH_PASSWORD",
                ),
            )

    def test_cli_wins_over_toml_on_alias_collision(self) -> None:
        cfg = config_from_toml(
            {
                "hosts": {"prod": {"host": "old.example", "user": "old", "password_env": "X"}},
                "default_host": "prod",
            }
        )
        apply_cli_overrides(
            cfg,
            CliOverrides(
                host_specs=["prod=new.example"],
                user="root",
                password_env="NEW_PASS",
            ),
        )
        hc = cfg.hosts["prod"]
        assert hc.host == "new.example"
        assert hc.user == "root"
        assert hc.password_env == "NEW_PASS"


# ---------------------------------------------------------------------------
# AppConfig.get_host resolution
# ---------------------------------------------------------------------------


class TestGetHost:
    def test_explicit_alias(self, app_config_single_host: AppConfig) -> None:
        hc = app_config_single_host.get_host("test")
        assert hc.alias == "test"

    def test_none_uses_default(self, app_config_single_host: AppConfig) -> None:
        hc = app_config_single_host.get_host(None)
        assert hc.alias == "test"

    def test_raw_address_match(self, app_config_single_host: AppConfig) -> None:
        hc = app_config_single_host.get_host("127.0.0.1")
        assert hc.alias == "test"

    def test_unknown_raises(self, app_config_single_host: AppConfig) -> None:
        with pytest.raises(ConfigError, match="Unknown host"):
            app_config_single_host.get_host("nope")

    def test_no_default_with_multiple_raises(self) -> None:
        cfg = AppConfig(
            hosts={
                "a": HostConfig(alias="a", host="1", user="u", password="p"),
                "b": HostConfig(alias="b", host="2", user="u", password="p"),
            }
        )
        with pytest.raises(ConfigError, match="No host specified"):
            cfg.get_host(None)


# ---------------------------------------------------------------------------
# build_pid_wrapper — shape matters for Phase 2 PID capture
# ---------------------------------------------------------------------------


class TestPidWrapper:
    def test_echoes_pid_first(self) -> None:
        wrapped = build_pid_wrapper("echo hello")
        assert wrapped.startswith("bash -c ")
        # The inner payload must print PID=$$ before exec'ing into an inner
        # bash -c "...", so Phase 2's reader thread can scrape the first
        # stdout line for the PID=<n> marker.
        assert "echo PID=$$" in wrapped
        # Two-level wrapping: the user cmd is delegated to an inner bash -c
        # so that compound shell constructs (&&, ;, |) survive the outer
        # exec. See test_compound_commands_survive below for the "why".
        assert 'exec bash -c "echo hello"' in wrapped

    def test_cwd_prefix(self) -> None:
        wrapped = build_pid_wrapper("ls", cwd="/opt/app")
        assert 'cd "/opt/app"' in wrapped
        assert "echo PID=$$" in wrapped
        assert 'exec bash -c "ls"' in wrapped

    def test_env_exports(self) -> None:
        wrapped = build_pid_wrapper("run", env={"FOO": "bar", "BAZ": "qux"})
        assert 'export FOO="bar"' in wrapped
        assert 'export BAZ="qux"' in wrapped

    def test_unsafe_env_name_rejected(self) -> None:
        with pytest.raises(ValueError, match="unsafe env"):
            build_pid_wrapper("run", env={"BAD NAME": "x"})

    def test_single_quote_in_command_is_handled(self) -> None:
        # Not shell-escaped inside, but the outer single-quote wrapping must
        # still produce a syntactically valid bash -c argument.
        wrapped = build_pid_wrapper("echo 'hi'")
        # Outer wrapper uses '...'\''...' to embed the literal single quote.
        assert wrapped.startswith("bash -c '")
        assert wrapped.endswith("'")

    def test_compound_commands_survive(self) -> None:
        # Regression test: a naive ``exec <cmd>`` wrapper would parse &&
        # at the outer shell and drop everything after the first simple
        # command (because the outer shell is gone after a successful
        # exec). The inner ``bash -c "..."`` wrapping fixes this.
        wrapped = build_pid_wrapper("hostname && whoami")
        # The whole compound expression must live inside the inner bash
        # -c string literal, not leak out as an outer-shell &&. The
        # command itself has no $ / ` / " / \ so no escaping is applied,
        # and we can match the literal substring verbatim.
        assert 'exec bash -c "hostname && whoami"' in wrapped

    def test_double_quote_in_command_is_escaped(self) -> None:
        # The inner bash -c "..." is a double-quoted string literal, so
        # any literal " in the user command must be escaped as \" to keep
        # the outer wrapper syntactically valid. Backslashes are escaped
        # first so \" produced by the user stays \".
        wrapped = build_pid_wrapper('echo "hi"')
        assert 'exec bash -c "echo \\"hi\\""' in wrapped

    def test_backslash_in_command_is_escaped(self) -> None:
        wrapped = build_pid_wrapper("printf 'a\\nb'")
        # Backslashes are doubled so the inner bash sees the original
        # single backslash the user intended.
        assert "\\\\n" in wrapped

    def test_dollar_in_command_is_escaped(self) -> None:
        # Regression test for the Phase 3 stdin bug: the OUTER bash runs
        # ``bash -c "<inner>"`` where the inner is a double-quoted string
        # literal, which means the outer shell performs parameter
        # expansion on $a / $b / $PATH / ${VAR} / $(cmd) BEFORE handing
        # the result to the inner bash. A user command like
        # ``read a; echo $a`` would therefore arrive at the inner bash
        # with $a already expanded (to empty) in the outer shell, so
        # the echo would print nothing. Escaping $ → \$ forces the outer
        # shell to pass the literal $ through, and the inner bash's own
        # double-quoted parsing then interprets $a as the variable the
        # user's ``read a`` just populated.
        wrapped = build_pid_wrapper("read a; echo $a")
        assert 'exec bash -c "read a; echo \\$a"' in wrapped

    def test_backtick_in_command_is_escaped(self) -> None:
        # Same class of bug as $: backticks in a double-quoted string
        # trigger command substitution in the outer shell. Without
        # escaping, the user's `date` would run in the outer bash at
        # wrapper-build time (ish) rather than in the inner bash where
        # they wrote it.
        wrapped = build_pid_wrapper("echo `date`")
        assert 'exec bash -c "echo \\`date\\`"' in wrapped


class TestExtractPid:
    def test_no_newline_yet(self) -> None:
        pid, rest, found = _extract_pid(b"PID=123")
        assert pid is None
        assert rest == b"PID=123"
        assert found is False

    def test_happy_path(self) -> None:
        pid, rest, found = _extract_pid(b"PID=4242\nhello\n")
        assert pid == 4242
        assert rest == b"hello\n"
        assert found is True

    def test_crlf_from_pty(self) -> None:
        pid, rest, found = _extract_pid(b"PID=7\r\nnext\n")
        assert pid == 7
        assert rest == b"next\n"
        assert found is True

    def test_first_line_not_pid(self) -> None:
        pid, rest, found = _extract_pid(b"regular output\nmore\n")
        assert pid is None
        # When the first line isn't a PID line we keep the buffer intact so
        # the caller can stream it back to the user verbatim.
        assert rest == b"regular output\nmore\n"
        assert found is True

    def test_malformed_pid_value(self) -> None:
        pid, rest, found = _extract_pid(b"PID=notanumber\nafter\n")
        assert pid is None
        # Same fallback — treat it all as stdout.
        assert found is True


# ---------------------------------------------------------------------------
# ssh_exec tool — response shaping via the fake fixture
# ---------------------------------------------------------------------------


class TestSshExecTool:
    def test_happy_path(self, fake_ssh_exec, mcp_server) -> None:
        fake_ssh_exec(stdout="hello\n", stderr="", exit_status=0, duration_ms=12)
        ssh_exec = _find_ssh_exec_callable(mcp_server)

        result = ssh_exec(command="echo hello")
        assert result["stdout"] == "hello\n"
        assert result["stderr"] == ""
        assert result["exit_status"] == 0
        assert result["duration_ms"] == 12
        assert result["truncated"] is False
        assert result["timed_out"] is False
        assert result["host"] == "test"

    def test_nonzero_exit(self, fake_ssh_exec, mcp_server) -> None:
        fake_ssh_exec(stdout="", stderr="boom\n", exit_status=2, duration_ms=3)
        ssh_exec = _find_ssh_exec_callable(mcp_server)

        result = ssh_exec(command="false")
        assert result["exit_status"] == 2
        assert result["stderr"] == "boom\n"

    def test_truncation(self, fake_ssh_exec, mcp_server) -> None:
        # ``max_inline_chars`` is 1024 in the test config fixture.
        big = "x" * 10_000
        fake_ssh_exec(stdout=big, exit_status=0)
        ssh_exec = _find_ssh_exec_callable(mcp_server)

        result = ssh_exec(command="cat /big")
        assert result["truncated"] is True
        assert len(result["stdout"]) <= 1024
        assert "truncated" in result["stdout"]

    def test_timeout_folded_into_response(self, fake_ssh_exec, mcp_server) -> None:
        def _raise_timeout(self, command: str, **kwargs):  # noqa: ARG001
            raise SSHExecTimeout(
                "timed out",
                stdout="partial stdout\n",
                stderr="partial stderr\n",
                duration_ms=5000,
                killed=True,
            )

        fake_ssh_exec(side_effect=_raise_timeout)
        ssh_exec = _find_ssh_exec_callable(mcp_server)

        result = ssh_exec(command="sleep 999", timeout_ms=5000)
        assert result["timed_out"] is True
        assert result["exit_status"] == -1
        assert result["duration_ms"] == 5000
        assert "partial stdout" in result["stdout"]
        assert "timed out after 5000 ms" in result["stderr"]
        assert "killed" in result["stderr"]

    def test_connect_error_folded(self, fake_ssh_exec, mcp_server) -> None:
        def _raise_connect(self, command: str, **kwargs):  # noqa: ARG001
            raise SSHConnectError("cannot reach host")

        fake_ssh_exec(side_effect=_raise_connect)
        ssh_exec = _find_ssh_exec_callable(mcp_server)

        result = ssh_exec(command="hostname")
        assert result["exit_status"] == -1
        assert result["stdout"] == ""
        assert "connection failed" in result["stderr"]
        assert "cannot reach host" in result["stderr"]
        assert result["timed_out"] is False

    def test_unknown_host_folded(self, fake_ssh_exec, mcp_server) -> None:
        fake_ssh_exec(stdout="unused", exit_status=0)
        ssh_exec = _find_ssh_exec_callable(mcp_server)

        result = ssh_exec(command="hostname", host="does-not-exist")
        assert result["exit_status"] == -1
        assert "config error" in result["stderr"]
        # The fake exec should never have been consulted since resolution
        # failed before the SSH layer — confirmed implicitly by the -1.

    def test_ok_result_passthrough_types(self, fake_ssh_exec, mcp_server) -> None:
        fake_ssh_exec(
            stdout="line1\nline2\n",
            stderr="warn\n",
            exit_status=0,
            duration_ms=77,
        )
        ssh_exec = _find_ssh_exec_callable(mcp_server)
        result = ssh_exec(command="whatever")

        # Verify the return shape matches SPEC.md §"1. ssh_exec".
        assert set(result) >= {
            "stdout",
            "stderr",
            "exit_status",
            "duration_ms",
            "truncated",
            "timed_out",
            "host",
        }
        assert isinstance(result["stdout"], str)
        assert isinstance(result["stderr"], str)
        assert isinstance(result["exit_status"], int)
        assert isinstance(result["duration_ms"], int)
        assert isinstance(result["truncated"], bool)
        assert isinstance(result["timed_out"], bool)
        assert isinstance(result["host"], str)

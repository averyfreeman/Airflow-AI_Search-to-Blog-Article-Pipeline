from pathlib import Path

from codex_provider import CodexProvider, ProviderResult, ResilientProvider, resolve_daemon_socket


def result(provider: str, model: str = "local-model") -> ProviderResult:
    return ProviderResult(
        text="{}",
        provider=provider,
        requested_model=model,
        actual_model=model,
        reasoning_effort="none",
        run_id=None,
        prompt_sha256="prompt",
        output_sha256="output",
    )


class Primary:
    model = "gpt-6-luna"

    def complete(self, prompt: str, **kwargs):
        raise RuntimeError("synthetic unavailable")


class Fallback:
    model = "local-model"

    def complete(self, prompt: str, **kwargs):
        return result("local-openai-compatible")


def test_fallback_records_requested_model_and_reason() -> None:
    value = ResilientProvider(Primary(), Fallback()).complete("safe prompt")
    assert value.provider == "local-openai-compatible"
    assert value.requested_model == "gpt-6-luna"
    assert "synthetic unavailable" in (value.fallback_reason or "")


def test_codex_provider_builds_daemon_proxy_config_when_socket_exists(tmp_path: Path) -> None:
    import sys

    sock = tmp_path / "app-server-control.sock"
    sock.write_text("", encoding="utf-8")
    provider = CodexProvider(codex_bin="/usr/bin/codex", daemon_socket=sock, use_daemon=True)
    config = provider._build_codex_config()
    assert config is not None
    assert config.launch_args_override[0] == sys.executable
    assert config.launch_args_override[1].endswith("codex_provider.py")
    assert config.launch_args_override[2:] == ("--daemon-ws-bridge", str(sock))


def test_codex_provider_falls_back_to_stdio_when_socket_missing(tmp_path: Path) -> None:
    missing = tmp_path / "missing.sock"
    provider = CodexProvider(codex_bin="/usr/bin/codex", daemon_socket=missing, use_daemon=True)
    config = provider._build_codex_config()
    assert config is not None
    assert config.launch_args_override is None
    assert config.codex_bin == "/usr/bin/codex"


def test_resolve_daemon_socket_respects_env(monkeypatch, tmp_path: Path) -> None:
    sock = tmp_path / "custom.sock"
    sock.write_text("", encoding="utf-8")
    monkeypatch.setenv("CODEX_APP_SERVER_SOCKET", str(sock))
    assert resolve_daemon_socket() == sock



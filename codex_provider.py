"""Provider seam for Codex-authenticated model work.

The primary provider launches the local Codex app-server through the official
Python SDK.  ChatGPT OAuth is owned by Codex; this module never reads or writes
Codex credential files and never turns an OAuth token into a direct API call.
When the primary runtime is unavailable, the configured local OpenAI-compatible
server is used and the fallback reason is retained in the result metadata.
"""

from __future__ import annotations

import base64
import dataclasses
import json
import os
import shutil
import socket
import struct
import sys
import threading
from pathlib import Path
from typing import Any, Protocol

import httpx

from privacy_filter import PrivacyDecision, sanitize_for_model
from prompt_policy import MODEL_ID, REASONING_EFFORT, prompt_hash


class ProviderUnavailable(RuntimeError):
    """Raised when a provider cannot complete a request."""


class PrivacyGateError(ProviderUnavailable):
    """Raised when model input contains blocked sensitive material."""


@dataclasses.dataclass(frozen=True)
class ProviderResult:
    text: str
    provider: str
    requested_model: str
    actual_model: str
    reasoning_effort: str
    run_id: str | None
    prompt_sha256: str
    output_sha256: str
    fallback_reason: str | None = None
    citations: tuple[dict[str, str], ...] = ()

    def as_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self) | {"citations": list(self.citations)}


class TextProvider(Protocol):
    model: str

    def complete(
        self,
        prompt: str,
        *,
        schema: dict[str, Any] | None = None,
        operation: str = "article",
        allow_web_search: bool = False,
        privacy: PrivacyDecision | None = None,
    ) -> ProviderResult: ...


def _sha256(value: str) -> str:
    import hashlib

    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _final_text(result: Any) -> str:
    value = getattr(result, "final_response", None)
    if value is None and isinstance(result, dict):
        value = result.get("final_response") or result.get("text")
    if value is None:
        raise ProviderUnavailable("Codex completed without a final response")
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


def _result_model(result: Any, requested: str) -> str:
    usage = getattr(result, "usage", None)
    model = getattr(usage, "model", None) if usage is not None else None
    if isinstance(usage, dict):
        model = usage.get("model") or usage.get("actual_model")
    return str(model or requested)


def _extract_citations(result: Any) -> tuple[dict[str, str], ...]:
    """Extract URL/title metadata without retaining model reasoning."""

    items = getattr(result, "items", None) or []
    found: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in items:
        raw = item.model_dump(mode="json") if hasattr(item, "model_dump") else item
        if not isinstance(raw, dict):
            continue
        blob = json.dumps(raw, ensure_ascii=False, default=str)
        for token in blob.split('"'):
            if token.startswith(("https://", "http://")) and token not in seen:
                seen.add(token)
                found.append({"url": token})
    return tuple(found)


DEFAULT_DAEMON_SOCKET = Path.home() / ".codex" / "app-server-control" / "app-server-control.sock"


def resolve_daemon_socket(explicit: Path | None = None) -> Path | None:
    """Return the active Codex app-server daemon socket path if it exists on the host."""
    if explicit is not None:
        return explicit if explicit.exists() else None
    env_sock = os.environ.get("CODEX_APP_SERVER_SOCKET", "").strip()
    candidate = Path(env_sock) if env_sock else DEFAULT_DAEMON_SOCKET
    return candidate if candidate.exists() else None


def _ws_send_frame(sock: socket.socket, opcode: int, payload: bytes, lock: threading.Lock) -> None:
    mask = os.urandom(4)
    length = len(payload)
    if length < 126:
        header = struct.pack("!BB", 0x80 | opcode, 0x80 | length)
    elif length < 65536:
        header = struct.pack("!BBH", 0x80 | opcode, 0x80 | 126, length)
    else:
        header = struct.pack("!BBQ", 0x80 | opcode, 0x80 | 127, length)
    masked = bytes(b ^ mask[idx & 3] for idx, b in enumerate(payload))
    with lock:
        sock.sendall(header + mask + masked)


def _ws_recv_exact(sock: socket.socket, size: int, buf: bytearray) -> bytes:
    while len(buf) < size:
        chunk = sock.recv(max(65536, size - len(buf)))
        if not chunk:
            raise EOFError("Daemon WebSocket closed")
        buf.extend(chunk)
    out = bytes(buf[:size])
    del buf[:size]
    return out


def run_daemon_ws_bridge(sock_path: Path) -> int:
    """Bridge stdio newline-delimited JSON-RPC to the Codex daemon's AF_UNIX WebSocket."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.connect(str(sock_path))
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        request = (
            "GET / HTTP/1.1\r\n"
            "Host: localhost\r\n"
            "Connection: Upgrade\r\n"
            "Upgrade: websocket\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            f"Sec-WebSocket-Key: {key}\r\n\r\n"
        ).encode("ascii")
        sock.sendall(request)
        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                raise RuntimeError("Codex daemon closed socket during WebSocket handshake")
            buf.extend(chunk)
        sep = buf.index(b"\r\n\r\n")
        status_line = bytes(buf[:sep]).decode("latin1", errors="replace").splitlines()[0]
        if "101" not in status_line:
            raise RuntimeError(f"Unexpected WebSocket handshake response: {status_line}")
        del buf[: sep + 4]

        write_lock = threading.Lock()
        stop_event = threading.Event()

        def _stdin_to_ws() -> None:
            try:
                for line in sys.stdin:
                    stripped = line.strip()
                    if not stripped:
                        continue
                    _ws_send_frame(sock, 0x1, stripped.encode("utf-8"), write_lock)
            except Exception:
                pass
            finally:
                stop_event.set()
                try:
                    _ws_send_frame(sock, 0x8, b"", write_lock)
                except Exception:
                    pass
                try:
                    sock.shutdown(socket.SHUT_WR)
                except Exception:
                    pass

        writer = threading.Thread(target=_stdin_to_ws, daemon=True)
        writer.start()

        try:
            while not stop_event.is_set():
                hdr = _ws_recv_exact(sock, 2, buf)
                opcode = hdr[0] & 0x0F
                masked = bool(hdr[1] & 0x80)
                length = hdr[1] & 0x7F
                if length == 126:
                    length = struct.unpack("!H", _ws_recv_exact(sock, 2, buf))[0]
                elif length == 127:
                    length = struct.unpack("!Q", _ws_recv_exact(sock, 8, buf))[0]
                mask_key = _ws_recv_exact(sock, 4, buf) if masked else b""
                payload = _ws_recv_exact(sock, length, buf)
                if masked:
                    payload = bytes(b ^ mask_key[idx & 3] for idx, b in enumerate(payload))
                if opcode == 0x1:  # text frame
                    text = payload.decode("utf-8", errors="replace").strip()
                    if text:
                        sys.stdout.write(text + "\n")
                        sys.stdout.flush()
                elif opcode == 0x9:  # ping -> pong
                    _ws_send_frame(sock, 0xA, payload, write_lock)
                elif opcode == 0x8:  # close
                    break
        except EOFError:
            pass
    return 0


class CodexProvider:
    """Run one isolated, read-only Codex SDK turn per request, preferring the host app-server daemon."""

    provider_name = "codex-app-server"

    def __init__(
        self,
        *,
        model: str = MODEL_ID,
        reasoning_effort: str = REASONING_EFFORT,
        codex_bin: str | None = None,
        daemon_socket: Path | None = None,
        use_daemon: bool | None = None,
    ) -> None:
        self.model = model
        self.reasoning_effort = reasoning_effort
        self.codex_bin = codex_bin
        self.daemon_socket = daemon_socket
        if use_daemon is None:
            use_daemon = os.environ.get("CODEX_USE_DAEMON", "true").lower() in {"1", "true", "yes"}
        self.use_daemon = use_daemon

    def _resolve_binary(self) -> str:
        if self.codex_bin:
            return self.codex_bin
        try:
            from codex_cli_bin import bundled_codex_path

            return str(bundled_codex_path())
        except Exception:
            return shutil.which("codex") or "codex"

    def _build_codex_config(self) -> Any:
        from openai_codex import CodexConfig

        if self.use_daemon:
            sock = resolve_daemon_socket(self.daemon_socket)
            if sock is not None:
                return CodexConfig(
                    codex_bin=self.codex_bin,
                    launch_args_override=(
                        sys.executable,
                        str(Path(__file__).resolve()),
                        "--daemon-ws-bridge",
                        str(sock),
                    ),
                )
        return CodexConfig(codex_bin=self.codex_bin) if self.codex_bin else None

    def complete(
        self,
        prompt: str,
        *,
        schema: dict[str, Any] | None = None,
        operation: str = "article",
        allow_web_search: bool = False,
        privacy: PrivacyDecision | None = None,
    ) -> ProviderResult:
        decision = privacy or sanitize_for_model(prompt)
        if decision.blocked:
            raise PrivacyGateError("Model input was blocked by the privacy gate")
        safe_prompt = decision.text
        try:
            from openai_codex import ApprovalMode, Codex, Sandbox
        except ImportError as exc:
            raise ProviderUnavailable("Install openai-codex to use the Codex provider") from exc

        config = self._build_codex_config()
        try:
            with Codex(config=config) as codex:
                thread_config: dict[str, Any] = {"mcp_servers": {}}
                if allow_web_search:
                    thread_config["web_search"] = "live"
                thread = codex.thread_start(
                    model=self.model,
                    ephemeral=True,
                    sandbox=Sandbox.read_only,
                    approval_mode=ApprovalMode.deny_all,
                    config=thread_config,
                )
                result = thread.run(
                    safe_prompt,
                    model=self.model,
                    effort=self.reasoning_effort,
                    output_schema=schema,
                    sandbox=Sandbox.read_only,
                    source=operation,
                )
        except Exception as exc:
            raise ProviderUnavailable(f"Codex app-server request failed: {type(exc).__name__}: {exc}") from exc

        text = _final_text(result)
        return ProviderResult(
            text=text,
            provider=self.provider_name,
            requested_model=self.model,
            actual_model=_result_model(result, self.model),
            reasoning_effort=self.reasoning_effort,
            run_id=str(getattr(result, "id", "")) or None,
            prompt_sha256=prompt_hash(safe_prompt),
            output_sha256=_sha256(text),
            citations=_extract_citations(result),
        )


class LocalCompatibleProvider:
    """Adapter for the existing local OpenAI-compatible server."""

    provider_name = "local-openai-compatible"

    def __init__(self, base_url: str, *, model: str | None = None, timeout: float = 600.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model or os.environ.get("LOCAL_LLM_MODEL", "")
        self.timeout = timeout

    def _model_id(self) -> str:
        if self.model and self.model != "auto":
            return self.model
        response = httpx.get(self.base_url + "/models", timeout=min(self.timeout, 15.0))
        response.raise_for_status()
        models = [str(item["id"]) for item in response.json().get("data", []) if item.get("id")]
        if len(models) != 1:
            raise ProviderUnavailable(f"Expected one local model, found {len(models)}")
        return models[0]

    def complete(
        self,
        prompt: str,
        *,
        schema: dict[str, Any] | None = None,
        operation: str = "article",
        allow_web_search: bool = False,
        privacy: PrivacyDecision | None = None,
    ) -> ProviderResult:
        decision = privacy or sanitize_for_model(prompt)
        if decision.blocked:
            raise PrivacyGateError("Model input was blocked by the privacy gate")
        model = self._model_id()
        payload: dict[str, Any] = {
            "model": model,
            "messages": [{"role": "user", "content": decision.text}],
            "temperature": 0.0,
            "max_tokens": 12000,
            "chat_template_kwargs": {"enable_thinking": False},
        }
        if schema:
            payload["response_format"] = {
                "type": "json_schema",
                "json_schema": {"name": operation.replace("-", "_"), "strict": True, "schema": schema},
            }
        try:
            response = httpx.post(self.base_url + "/chat/completions", json=payload, timeout=self.timeout)
            response.raise_for_status()
            text = str(response.json()["choices"][0]["message"]["content"])
        except Exception as exc:
            raise ProviderUnavailable(f"Local model request failed: {type(exc).__name__}: {exc}") from exc
        return ProviderResult(
            text=text,
            provider=self.provider_name,
            requested_model=model,
            actual_model=model,
            reasoning_effort="none",
            run_id=None,
            prompt_sha256=prompt_hash(decision.text),
            output_sha256=_sha256(text),
        )


class CodexGatewayClient:
    """Bearer-authenticated client for a host-side Codex gateway."""

    provider_name = "codex-gateway"

    def __init__(self, base_url: str, token_file: Path, *, timeout: float = 900.0, model: str = MODEL_ID) -> None:
        self.base_url = base_url.rstrip("/")
        self.token_file = token_file
        self.timeout = timeout
        self.model = model

    def complete(
        self,
        prompt: str,
        *,
        schema: dict[str, Any] | None = None,
        operation: str = "article",
        allow_web_search: bool = False,
        privacy: PrivacyDecision | None = None,
    ) -> ProviderResult:
        decision = privacy or sanitize_for_model(prompt)
        if decision.blocked:
            raise PrivacyGateError("Model input was blocked by the privacy gate")
        token = self.token_file.read_text(encoding="utf-8").strip()
        if not token:
            raise ProviderUnavailable("Codex gateway token file is empty")
        payload = {
            "prompt": decision.text,
            "schema": schema,
            "operation": operation,
            "allow_web_search": allow_web_search,
            "model": self.model,
            "reasoning_effort": REASONING_EFFORT,
        }
        try:
            response = httpx.post(
                self.base_url + "/v1/generate",
                headers={"Authorization": f"Bearer {token}"},
                json=payload,
                timeout=self.timeout,
            )
            response.raise_for_status()
            data = response.json()
        except Exception as exc:
            raise ProviderUnavailable(f"Codex gateway request failed: {type(exc).__name__}: {exc}") from exc
        return ProviderResult(
            text=str(data["text"]),
            provider=str(data.get("provider", self.provider_name)),
            requested_model=str(data.get("requested_model", self.model)),
            actual_model=str(data.get("actual_model", self.model)),
            reasoning_effort=str(data.get("reasoning_effort", REASONING_EFFORT)),
            run_id=data.get("run_id"),
            prompt_sha256=str(data.get("prompt_sha256", prompt_hash(decision.text))),
            output_sha256=str(data.get("output_sha256", _sha256(str(data["text"])))),
            fallback_reason=data.get("fallback_reason"),
            citations=tuple(data.get("citations", ())),
        )


class ResilientProvider:
    """Primary provider with explicit, auditable local fallback."""

    def __init__(self, primary: TextProvider, fallback: TextProvider | None = None) -> None:
        self.primary = primary
        self.fallback = fallback
        self.model = primary.model

    def complete(self, prompt: str, **kwargs: Any) -> ProviderResult:
        try:
            return self.primary.complete(prompt, **kwargs)
        except PrivacyGateError:
            raise
        except Exception as exc:
            if self.fallback is None:
                raise
            result = self.fallback.complete(prompt, **kwargs)
            return dataclasses.replace(
                result,
                requested_model=self.primary.model,
                fallback_reason=f"{type(exc).__name__}: {exc}",
            )


def runtime_provider_from_environment() -> ResilientProvider:
    """Build the host or Docker provider selected by environment variables."""

    mode = os.environ.get("CODEX_RUNTIME", "host").strip().lower()
    model = os.environ.get("CODEX_MODEL", MODEL_ID).strip() or MODEL_ID
    if mode == "gateway":
        primary: TextProvider = CodexGatewayClient(
            os.environ.get("CODEX_GATEWAY_URL", "http://host.docker.internal:8787"),
            Path(os.environ.get("CODEX_GATEWAY_TOKEN_FILE", "/run/secrets/codex_gateway_token")),
            model=model,
        )
    else:
        primary = CodexProvider(model=model, reasoning_effort=os.environ.get("CODEX_REASONING_EFFORT", REASONING_EFFORT))
    fallback: TextProvider | None = None
    if os.environ.get("CODEX_LOCAL_FALLBACK", "true").lower() in {"1", "true", "yes"}:
        fallback = LocalCompatibleProvider(
            os.environ.get("LOCAL_LLM_BASE_URL", "http://127.0.0.1:11400/v1"),
            model=os.environ.get("LOCAL_LLM_MODEL"),
        )
    return ResilientProvider(primary, fallback)


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "--daemon-ws-bridge":
        raise SystemExit(run_daemon_ws_bridge(Path(sys.argv[2])))
    raise SystemExit("Usage: python codex_provider.py --daemon-ws-bridge <socket_path>")

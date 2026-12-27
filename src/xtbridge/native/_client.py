"""大 QMT 原生策略热重载内部 HTTP/SSE 客户端与源码打包工具（零第三方依赖）。"""

from __future__ import annotations

import codecs
import contextlib
import http.client
import json
import logging
import os
import pathlib
import re
import socket
import threading
import warnings
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from .. import __version__
from .._config import DEFAULT_IP, DEFAULT_TRADE_PORT, get_config, is_loopback_ip
from ..client import BridgeError, BridgeHttpClient, open_nodelay_connection

logger = logging.getLogger("xtbridge.native")

DEFAULT_NATIVE_PORT = DEFAULT_TRADE_PORT
DEFAULT_PULL_PORT = DEFAULT_TRADE_PORT
DEFAULT_DEPLOY_TIMEOUT = 15.0
DEFAULT_SSE_READ_TIMEOUT = 25.0
DEFAULT_SSE_RECONNECT_DELAYS: tuple[float, ...] = (0.5, 1.0, 2.0, 5.0)

_CODING_COOKIE_RE = re.compile(rb"^[ \t\f]*#.*?coding[:=][ \t]*([-\w.]+)")
_GB_ENCODINGS: frozenset[str] = frozenset({"gbk", "gb2312", "gb18030", "cp936", "ms936"})

_IGNORED_DIR_NAMES: frozenset[str] = frozenset(
    {
        "__pycache__",
        ".git",
        ".hg",
        ".svn",
        ".venv",
        "venv",
        ".pytest_cache",
        ".ruff_cache",
        ".mypy_cache",
        "node_modules",
        "build",
        "dist",
    }
)


@dataclass(frozen=True)
class NativeConfig:
    """大 QMT 原生热重载连接配置。"""

    ip: str
    port: int
    token: str

    @property
    def base_url(self) -> str:
        return f"http://{self.ip}:{self.port}"


@dataclass(frozen=True)
class DeployResult:
    """代码推送/热重载响应结果。"""

    generation: int
    entry: str
    entry_path: str
    code_hash: str
    files: list[str]
    mode: str
    callbacks: list[str]
    hooks_called: list[str]
    hook_error: str
    cancelled_schedules: int
    output: list[str]
    elapsed_ms: float


@dataclass(frozen=True)
class NativeLogEvent:
    """大 QMT 远端实时日志事件。"""

    seq: int
    level: str
    source: str
    text: str
    generation: int
    ts: float
    event_id: str = ""
    raw: dict[str, Any] = field(default_factory=dict)


def _parse_env_native_port() -> int | None:
    raw = os.environ.get("XTBRIDGE_NATIVE_PORT", "").strip()
    if not raw:
        return None
    try:
        port = int(raw)
    except ValueError as exc:
        raise ValueError(f"环境变量 XTBRIDGE_NATIVE_PORT 必须为整数端口: {raw!r}") from exc
    if not (1 <= port <= 65535):
        raise ValueError(f"环境变量 XTBRIDGE_NATIVE_PORT 必须为 1~65535: {raw!r}")
    return port


def resolve_native_config(
    ip: str | None = None,
    port: int | None = None,
    token: str | None = None,
    *,
    default_port: int = DEFAULT_NATIVE_PORT,
) -> NativeConfig:
    """按「显式传参 > 环境变量 > 全局 xtbridge 配置 > 默认值」解析连接配置。"""
    base = get_config()
    eff_ip = (ip or "").strip() or base.ip or DEFAULT_IP
    if port is not None:
        if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
            raise ValueError(f"port 必须为 1~65535 之间的整数: {port!r}")
        eff_port = port
    else:
        eff_port = _parse_env_native_port() or default_port
    eff_token = token if token is not None else base.token
    return NativeConfig(ip=eff_ip, port=eff_port, token=eff_token)


def _path_to_module_name(root: pathlib.Path, file_path: pathlib.Path) -> str:
    rel = file_path.relative_to(root)
    parts = list(rel.with_suffix("").parts)
    if parts and parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _infer_entry_module(root: pathlib.Path, files: dict[str, dict[str, str]], entry: str) -> str:
    if entry.strip():
        raw = entry.strip()
        if raw in files:
            return raw
        candidate = (root / raw).resolve()
        if candidate.is_file() and candidate.suffix == ".py":
            mod = _path_to_module_name(root, candidate)
            if mod in files:
                return mod
        cleaned = raw.removesuffix(".py").replace("\\", "/").strip("/").replace("/", ".")
        if cleaned in files:
            return cleaned
        raise ValueError(f"入口模块或文件 {entry!r} 不在目标目录中（可选: {sorted(files)}）")

    for preferred in ("main", "strategy"):
        if preferred in files:
            return preferred
    top_level = [name for name in sorted(files) if "." not in name]
    if len(top_level) == 1:
        return top_level[0]
    if len(files) == 1:
        return next(iter(files))
    raise ValueError(
        f"目录包含多个 Python 文件，请通过 entry 指定入口模块或文件（可选: {sorted(files)}）"
    )


def _detect_coding_cookie(raw: bytes) -> str | None:
    """按 PEP 263 检查前两行是否声明了源码编码，不因非法字节或 BOM 抛异常。"""
    for line in raw.splitlines()[:2]:
        if match := _CODING_COOKIE_RE.search(line):
            return match.group(1).decode("ascii", errors="ignore").lower()
    return None


def decode_python_source(raw: bytes) -> str:
    """自动兼容 UTF-8（含 BOM）与 GBK/GB18030 源码，无论是否声明 ``#coding:gbk``。"""
    if raw.startswith(codecs.BOM_UTF8):
        text = raw.decode("utf-8-sig")
    else:
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as utf8_err:
            cookie = _detect_coding_cookie(raw)
            candidates: list[str] = []
            if cookie:
                candidates.append("gb18030" if cookie in _GB_ENCODINGS else cookie)
            if "gb18030" not in candidates:
                candidates.append("gb18030")
            decoded: str | None = None
            last_exc: Exception | None = None
            for enc in candidates:
                try:
                    decoded = raw.decode(enc)
                    break
                except (LookupError, UnicodeDecodeError) as exc:
                    last_exc = exc
            if decoded is None:
                assert last_exc is not None
                raise last_exc from utf8_err
            text = decoded
    return text.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n")


def read_python_source(path: pathlib.Path) -> str:
    """读取本地 Python 源码文件并自动解码为统一换行符的 UTF-8 文本。"""
    return decode_python_source(path.read_bytes())


def collect_source_bundle(
    target: str | os.PathLike[str],
    *,
    entry: str = "",
) -> tuple[dict[str, dict[str, str]], str]:
    """收集单文件或项目目录的 Python 源码包，供实盘 Push 热重载与回测 Pull 共用。"""
    target_path = pathlib.Path(target).expanduser().resolve()
    if not target_path.exists():
        raise FileNotFoundError(f"目标路径不存在: {target_path}")

    if target_path.is_file():
        if target_path.suffix != ".py":
            raise ValueError(f"仅支持推送 .py 文件: {target_path}")
        mod_name = entry.strip() or target_path.stem
        code = read_python_source(target_path)
        return {mod_name: {"path": str(target_path), "code": code}}, mod_name

    files: dict[str, dict[str, str]] = {}
    for dirpath, dirnames, filenames in os.walk(target_path):
        dirnames[:] = sorted(
            d for d in dirnames if d not in _IGNORED_DIR_NAMES and not d.startswith(".")
        )
        cur_dir = pathlib.Path(dirpath)
        for fname in sorted(filenames):
            if not fname.endswith(".py") or fname.startswith("."):
                continue
            fpath = cur_dir / fname
            mod_name = _path_to_module_name(target_path, fpath)
            if not mod_name:
                continue
            files[mod_name] = {"path": str(fpath), "code": read_python_source(fpath)}

    if not files:
        raise ValueError(f"目录 {target_path} 中未找到任何 .py 文件")

    entry_mod = _infer_entry_module(target_path, files, entry)
    return files, entry_mod


class NativeLogStream:
    """后台消费 ``GET /v1/native/logs`` SSE 的日志流客户端（支持自动重连与重启感知）。"""

    def __init__(
        self,
        config: NativeConfig,
        *,
        on_log: Callable[[NativeLogEvent], None],
        on_hello: Callable[[dict[str, Any]], None] | None = None,
        on_restart: Callable[[str, str], None] | None = None,
        read_timeout: float = DEFAULT_SSE_READ_TIMEOUT,
        reconnect_delays: tuple[float, ...] = DEFAULT_SSE_RECONNECT_DELAYS,
    ) -> None:
        self.config = config
        self._on_log = on_log
        self._on_hello = on_hello
        self._on_restart = on_restart
        self._read_timeout = read_timeout
        self._reconnect_delays = reconnect_delays or DEFAULT_SSE_RECONNECT_DELAYS

        self._stop_event = threading.Event()
        self._connected_event = threading.Event()
        self._lock = threading.Lock()
        self._conn: http.client.HTTPConnection | None = None
        self._sock: socket.socket | None = None
        self._resp: http.client.HTTPResponse | None = None
        self._last_event_id: str = ""
        self._last_boot_id: str = ""
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="xtbridge-native-logs",
            daemon=True,
        )
        self._thread.start()

    def wait_connected(self, timeout: float = 3.0) -> bool:
        return self._connected_event.wait(timeout=timeout)

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            conn = self._conn
            sock = self._sock
            resp = self._resp
            self._conn = None
            self._sock = None
            self._resp = None
        if sock is None and conn is not None:
            sock = conn.sock
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                sock.close()
        if resp is not None:
            with contextlib.suppress(OSError):
                resp.close()
        if conn is not None:
            with contextlib.suppress(OSError):
                conn.close()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)
        self._thread = None

    def _run(self) -> None:
        backoff_idx = 0
        while not self._stop_event.is_set():
            try:
                self._connect_and_consume()
                backoff_idx = 0
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                logger.debug("native log sse disconnected: %s", exc)
                delay = self._reconnect_delays[min(backoff_idx, len(self._reconnect_delays) - 1)]
                backoff_idx += 1
                self._stop_event.wait(delay)

    def _connect_and_consume(self) -> None:
        conn = open_nodelay_connection("http", self.config.ip, self.config.port, self._read_timeout)
        with self._lock:
            if self._stop_event.is_set():
                conn.close()
                return
            self._conn = conn
        try:
            headers = {
                "Accept": "text/event-stream",
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Bridge-Version": __version__,
            }
            if self.config.token:
                headers["X-Bridge-Token"] = self.config.token
            if self._last_event_id:
                headers["Last-Event-ID"] = self._last_event_id

            conn.request("GET", "/v1/native/logs", headers=headers)
            with self._lock:
                if self._conn is conn:
                    self._sock = conn.sock
            resp = conn.getresponse()
            with self._lock:
                if self._conn is conn:
                    self._resp = resp
            if resp.status != 200:
                body = resp.read().decode("utf-8", errors="replace")[:200]
                raise BridgeError(f"HTTP_{resp.status}", body, status=resp.status)

            ctype = (resp.getheader("Content-Type") or "").lower()
            if "text/event-stream" not in ctype:
                raw = resp.read().decode("utf-8", errors="replace")
                raise BridgeError("NATIVE_SSE_ERROR", raw[:200], status=resp.status)

            event_name = ""
            event_id = ""
            data_lines: list[str] = []
            while not self._stop_event.is_set():
                raw_line = resp.readline()
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                if not line:
                    if data_lines:
                        self._dispatch_frame(
                            event_name or "message", event_id, "\n".join(data_lines)
                        )
                    event_name = ""
                    event_id = ""
                    data_lines.clear()
                    continue
                if line.startswith(":"):
                    continue
                if line.startswith("event:"):
                    event_name = line[6:].strip()
                elif line.startswith("id:"):
                    event_id = line[3:].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[5:].lstrip(" "))
        finally:
            with self._lock:
                if self._conn is conn:
                    self._conn = None
                    self._sock = None
                    self._resp = None
            with contextlib.suppress(OSError):
                conn.close()

    def _dispatch_frame(self, event_name: str, event_id: str, data_text: str) -> None:
        try:
            payload = json.loads(data_text)
        except Exception:
            return
        if not isinstance(payload, dict):
            return
        if event_id:
            self._last_event_id = event_id

        if event_name == "hello":
            self._connected_event.set()
            new_boot = str(payload.get("boot_id", ""))
            old_boot = self._last_boot_id
            self._last_boot_id = new_boot
            if self._on_hello is not None:
                with contextlib.suppress(Exception):
                    self._on_hello(payload)
            if old_boot and new_boot and old_boot != new_boot and self._on_restart is not None:
                with contextlib.suppress(Exception):
                    self._on_restart(old_boot, new_boot)
            return

        if event_name == "log":
            ev = NativeLogEvent(
                seq=int(payload.get("seq", 0)),
                level=str(payload.get("level", "info")),
                source=str(payload.get("source", "strategy")),
                text=str(payload.get("text", "")),
                generation=int(payload.get("generation", 0)),
                ts=float(payload.get("ts", 0.0)),
                event_id=event_id,
                raw=payload,
            )
            with contextlib.suppress(Exception):
                self._on_log(ev)


class NativeClient:
    """内部使用的原生热重载与调试控制 HTTP 客户端。"""

    def __init__(
        self,
        ip: str | None = None,
        port: int | None = None,
        token: str | None = None,
        *,
        timeout: float = DEFAULT_DEPLOY_TIMEOUT,
    ) -> None:
        self.config = resolve_native_config(ip=ip, port=port, token=token)
        if not is_loopback_ip(self.config.ip) and not self.config.token:
            msg = (
                f"安全警告: xtbridge.native 目标为非本机地址 ({self.config.ip}) 且未配置 token，"
                "跨机访问强烈建议在内核与客户端同时配置 token。"
            )
            logger.warning(msg)
            warnings.warn(msg, RuntimeWarning, stacklevel=2)
        self._http = BridgeHttpClient(
            self.config.base_url,
            token=self.config.token,
            query_timeout=timeout,
            order_timeout=timeout,
        )

    def __enter__(self) -> NativeClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def ping(self) -> dict[str, Any]:
        return self._http.ping(warn_insecure=True)

    def health(self) -> dict[str, Any]:
        return self._http.health()

    def status(self) -> dict[str, Any]:
        payload = self._http.request_json("GET", "/v1/native/status")
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BridgeError("BAD_RESPONSE", "native status missing data")
        return data

    def push_bundle(
        self,
        files: dict[str, dict[str, str]],
        *,
        entry: str = "",
        mode: str = "hot",
        run_init: bool | None = None,
    ) -> DeployResult:
        body: dict[str, Any] = {
            "files": files,
            "entry": entry,
            "mode": mode,
        }
        if run_init is not None:
            body["run_init"] = bool(run_init)
        payload = self._http.request_json("POST", "/v1/native/deploy", json_body=body)
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BridgeError("BAD_RESPONSE", "native deploy missing data")
        return DeployResult(
            generation=int(data.get("generation", 0)),
            entry=str(data.get("entry", "")),
            entry_path=str(data.get("entry_path", "")),
            code_hash=str(data.get("code_hash", "")),
            files=list(data.get("files") or []),
            mode=str(data.get("mode", mode)),
            callbacks=list(data.get("callbacks") or []),
            hooks_called=list(data.get("hooks_called") or []),
            hook_error=str(data.get("hook_error", "")),
            cancelled_schedules=int(data.get("cancelled_schedules", 0)),
            output=list(data.get("output") or []),
            elapsed_ms=float(data.get("elapsed_ms", 0.0)),
        )

    def push(
        self,
        target: str | os.PathLike[str],
        *,
        entry: str = "",
        mode: str = "hot",
        run_init: bool | None = None,
    ) -> DeployResult:
        files, entry_mod = collect_source_bundle(target, entry=entry)
        return self.push_bundle(files, entry=entry_mod, mode=mode, run_init=run_init)

    def reset(self) -> dict[str, Any]:
        payload = self._http.request_json("POST", "/v1/native/reset", json_body={})
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BridgeError("BAD_RESPONSE", "native reset missing data")
        return data

    def start_debug(
        self,
        *,
        mode: str = "pdb",
        breakpoints: list[dict[str, Any]] | None = None,
        timeout: float = 60.0,
        port: int = 0,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "mode": mode,
            "breakpoints": breakpoints or [],
            "timeout": float(timeout),
            "port": int(port),
        }
        payload = self._http.request_json("POST", "/v1/native/debug/start", json_body=body)
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BridgeError("BAD_RESPONSE", "native debug start missing data")
        return data

    def set_debug_breakpoints(self, breakpoints: list[dict[str, Any]]) -> list[dict[str, Any]]:
        payload = self._http.request_json(
            "POST",
            "/v1/native/debug/breakpoints",
            json_body={"breakpoints": breakpoints},
        )
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BridgeError("BAD_RESPONSE", "native debug breakpoints missing data")
        return list(data.get("breakpoints") or [])

    def stop_debug(self) -> dict[str, Any]:
        payload = self._http.request_json("POST", "/v1/native/debug/stop", json_body={})
        data = payload.get("data")
        return data if isinstance(data, dict) else {}

    def debug_status(self) -> dict[str, Any]:
        payload = self._http.request_json("GET", "/v1/native/debug/status")
        data = payload.get("data")
        if not isinstance(data, dict):
            raise BridgeError("BAD_RESPONSE", "native debug status missing data")
        return data

    def start_log_stream(
        self,
        on_log: Callable[[NativeLogEvent], None],
        *,
        on_hello: Callable[[dict[str, Any]], None] | None = None,
        on_restart: Callable[[str, str], None] | None = None,
        read_timeout: float = DEFAULT_SSE_READ_TIMEOUT,
        reconnect_delays: tuple[float, ...] = DEFAULT_SSE_RECONNECT_DELAYS,
    ) -> NativeLogStream:
        stream = NativeLogStream(
            self.config,
            on_log=on_log,
            on_hello=on_hello,
            on_restart=on_restart,
            read_timeout=read_timeout,
            reconnect_delays=reconnect_delays,
        )
        stream.start()
        return stream

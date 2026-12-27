"""内核共享 HTTP/SSE 协议工具、IP/Host 策略与通用轻量数据结构（纯标准库）。"""

from __future__ import annotations

import collections
import contextlib
import json
import socket
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, Literal

from .._common import DEFAULT_ALLOWED_IPS, normalize_allowed_ips

type ConnMode = Literal["http", "sse", "data_sse", "native_sse", "reject", "reject_drain"]
type OrderKey = tuple[str, int]

LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "localhost", "::1"})


@dataclass(eq=False, slots=True)
class _Conn:
    sock: socket.socket
    addr: tuple[str, int]
    mode: ConnMode = "http"
    recv_buf: bytearray = field(default_factory=bytearray)
    send_buf: bytearray = field(default_factory=bytearray)
    close_after_send: bool = False
    last_active: float = field(default_factory=time.monotonic)
    last_ping: float = field(default_factory=time.monotonic)
    waiting_order_key: OrderKey | None = None
    waiting_data_req_id: int | None = None
    data_client_id: str = ""
    sse_account_ids: frozenset[str] = field(default_factory=frozenset)


@dataclass(slots=True)
class _PendingHttpAck:
    conn: _Conn
    close: bool
    deadline_mono: float
    client_req_id: str
    account_id: str
    order_id: int


@dataclass(frozen=True, slots=True)
class _SseEvent:
    seq: int
    event_id: str
    frame: bytes
    account_id: str = ""


STATUS_REASONS: dict[int, str] = {
    200: "OK",
    400: "Bad Request",
    401: "Unauthorized",
    403: "Forbidden",
    404: "Not Found",
    409: "Conflict",
    413: "Payload Too Large",
    500: "Internal Server Error",
    503: "Service Unavailable",
}

SSE_HEADERS: bytes = (
    "HTTP/1.1 200 OK\r\n"
    "Content-Type: text/event-stream; charset=utf-8\r\n"
    "Cache-Control: no-cache\r\n"
    "Connection: keep-alive\r\n"
    "X-Accel-Buffering: no\r\n"
    "\r\n"
).encode("ascii")


def resolve_ip_policy(allowed_ips: Iterable[str]) -> tuple[str, frozenset[str], bool]:
    """根据 ``ALLOWED_IPS`` 解析 ``(bind_host, effective_allowed_ips, allow_all)``。

    - 不能为空，否则抛出 ``ValueError``
    - 包含 ``"0.0.0.0"`` 表示不限制来源 IP（绑定 ``0.0.0.0``）
    - 仅包含 ``127.0.0.1`` 时绑定 ``127.0.0.1``；含其他 IP 时绑定 ``0.0.0.0`` 并校验白名单
    """
    cleaned = normalize_allowed_ips(allowed_ips)
    if "0.0.0.0" in cleaned:
        return "0.0.0.0", frozenset(), True
    bind_host = "127.0.0.1" if cleaned == DEFAULT_ALLOWED_IPS else "0.0.0.0"
    return bind_host, cleaned, False


def extract_host_name(raw_host: str) -> str | None:
    """提取 HTTP ``Host`` 头中的主机名（去除端口与 IPv6 方括号），非法返回 ``None``。"""
    text = raw_host.strip()
    if not text or any(ch.isspace() or ch in "/\\@" for ch in text):
        return None
    if text.startswith("["):
        end = text.find("]")
        if end == -1:
            return None
        rest = text[end + 1 :]
        if rest and (not rest.startswith(":") or not rest[1:].isdigit()):
            return None
        return text[1:end].lower()
    host, sep, port = text.rpartition(":")
    if sep:
        if not port.isdigit() or not host:
            return None
        return host.lower()
    return text.lower()


def build_raw_response(
    http_status: int,
    content_type: str,
    body: bytes,
    *,
    close: bool,
    gzipped: bool = False,
) -> bytes:
    conn_val = "close" if close else "keep-alive"
    reason = STATUS_REASONS.get(http_status, "OK")
    enc_hdr = "Content-Encoding: gzip\r\n" if gzipped else ""
    head = (
        f"HTTP/1.1 {http_status} {reason}\r\n"
        f"Content-Type: {content_type}\r\n"
        f"{enc_hdr}"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: {conn_val}\r\n"
        "\r\n"
    ).encode("ascii")
    return head + body


def build_json_response(http_status: int, payload: dict[str, Any], *, close: bool) -> bytes:
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    return build_raw_response(http_status, "application/json; charset=utf-8", raw, close=close)


def format_sse_frame(event: str, payload: dict[str, Any], *, event_id: str = "") -> bytes:
    prefix = f"id: {event_id}\n" if event_id else ""
    data = json.dumps(payload, ensure_ascii=False)
    return f"{prefix}event: {event}\ndata: {data}\n\n".encode()


def parse_json_object(
    body: bytes, *, allow_empty: bool = False
) -> tuple[dict[str, Any] | None, str | None]:
    if not body and allow_empty:
        return {}, None
    try:
        req = json.loads(body.decode("utf-8"))
    except Exception as exc:
        return None, f"invalid json: {exc}"
    if not isinstance(req, dict):
        return None, "request body must be a JSON object"
    return req, None


def parse_int(raw: Any, *, reject_bool: bool = False) -> int | None:
    if raw is None or (reject_bool and isinstance(raw, bool)):
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def create_listen_socket(
    bind_host: str,
    port: int,
    *,
    backlog: int = 64,
    blocking: bool = False,
    timeout: float | None = None,
    socket_mod: Any = socket,
) -> tuple[socket.socket, int]:
    """创建并绑定 TCP 监听套接字，失败时确保关闭句柄避免泄漏。"""
    sock = socket_mod.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock_opt = getattr(socket_mod, "SO_EXCLUSIVEADDRUSE", socket.SO_REUSEADDR)
        sock.setsockopt(socket.SOL_SOCKET, sock_opt, 1)
        sock.bind((bind_host, port))
        sock.listen(backlog)
        if timeout is not None:
            sock.settimeout(timeout)
        else:
            sock.setblocking(blocking)
        return sock, int(sock.getsockname()[1])
    except Exception:
        with contextlib.suppress(OSError):
            sock.close()
        raise


def compute_replay[T](
    last_event_id: str,
    *,
    boot_id: str,
    sep: str,
    cur_seq: int,
    buffer: collections.deque[T],
    seq_of: Callable[[T], int],
    predicate: Callable[[T], bool] | None = None,
) -> tuple[bool, list[T]]:
    """根据 ``Last-Event-ID`` 计算 SSE 断线重连是否存在缺口及需补发的事件列表。"""
    if not last_event_id:
        return False, []
    prefix, found_sep, raw_seq = last_event_id.rpartition(sep)
    if not found_sep or prefix != boot_id or not raw_seq.isdigit():
        return True, []
    seq_num = int(raw_seq)
    if seq_num > cur_seq:
        return True, []
    if seq_num == cur_seq:
        return False, []
    if buffer and seq_num < seq_of(buffer[0]) - 1:
        return True, []
    return False, [
        item for item in buffer if seq_of(item) > seq_num and (predicate is None or predicate(item))
    ]


def lru_put[K, V](cache: collections.OrderedDict[K, V], key: K, value: V, limit: int) -> None:
    cache[key] = value
    cache.move_to_end(key)
    while len(cache) > limit:
        cache.popitem(last=False)


__all__ = [
    "LOOPBACK_HOSTS",
    "SSE_HEADERS",
    "STATUS_REASONS",
    "ConnMode",
    "OrderKey",
    "_Conn",
    "_PendingHttpAck",
    "_SseEvent",
    "build_json_response",
    "build_raw_response",
    "compute_replay",
    "create_listen_socket",
    "extract_host_name",
    "format_sse_frame",
    "lru_put",
    "parse_int",
    "parse_json_object",
    "resolve_ip_policy",
]

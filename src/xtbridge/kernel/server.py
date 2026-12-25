"""纯主线程 ``selectors`` 非阻塞 HTTP/1.1 + SSE 交易内核引擎。"""

from __future__ import annotations

import collections
import contextlib
import datetime
import hmac
import json
import math
import selectors
import socket
import sys
import time
import traceback
import urllib.parse
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, TypedDict

from .. import __version__
from .. import xtconstant as _xtconst
from . import mapper
from .audit import AuditLogger
from .data_service import DEFAULT_DATA_QUEUE_SIZE, DataResult, DataTask, XtDataService
from .native_runner import DEFAULT_LOG_BUFFER_SIZE, NativeRunner
from .registry import IdempotencyEntry, OrderRegistry

MAX_BODY_BYTES = 256 * 1024
NATIVE_MAX_BODY_BYTES = 4 * 1024 * 1024
MAX_HEADER_BYTES = 32 * 1024
HTTP_IDLE_TIMEOUT = 60.0
SSE_HEARTBEAT_SEC = 10.0
SSE_BUFFER_MAX_EVENTS = 2000
SSE_MAX_SEND_BUF_BYTES = 512 * 1024
DATA_SSE_MAX_SEND_BUF_BYTES = 1024 * 1024
NATIVE_SSE_MAX_SEND_BUF_BYTES = 1024 * 1024
DATA_SUB_GRACE_SEC = 30.0
MAX_WAIT_MS = 5000
RECOVERY_CHECK_INTERVAL = 0.5

_SH_BJ_PROTECTION_PRICE_TYPES: frozenset[int] = frozenset(
    {
        _xtconst.MARKET_SH_CONVERT_5_CANCEL,
        _xtconst.MARKET_SH_CONVERT_5_LIMIT,
        _xtconst.MARKET_PEER_PRICE_FIRST,
        _xtconst.MARKET_MINE_PRICE_FIRST,
    }
)

_STATUS_REASONS: dict[int, str] = {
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

_DATA_POST_ACTIONS: dict[str, str] = {
    "/v1/data/full_tick": "full_tick",
    "/v1/data/market_ex": "market_ex",
    "/v1/data/market": "market",
    "/v1/data/instrument_detail": "instrument_detail",
    "/v1/data/instrument_type": "instrument_type",
    "/v1/data/sector/stocks": "sector_stocks",
    "/v1/data/trading_dates": "trading_dates",
    "/v1/data/divid_factors": "divid_factors",
    "/v1/data/financial": "financial",
    "/v1/data/index_weight": "index_weight",
    "/v1/data/meta": "meta",
    "/v1/data/download": "download",
    "/v1/data/subscribe": "subscribe",
    "/v1/data/unsubscribe": "unsubscribe",
}

_SSE_HEADERS: bytes = (
    "HTTP/1.1 200 OK\r\n"
    "Content-Type: text/event-stream; charset=utf-8\r\n"
    "Cache-Control: no-cache\r\n"
    "Connection: keep-alive\r\n"
    "X-Accel-Buffering: no\r\n"
    "\r\n"
).encode("ascii")

_ASSET_SIG_KEYS: tuple[str, ...] = (
    "cash",
    "frozen_cash",
    "market_value",
    "total_asset",
    "fetch_balance",
)

_POSITION_SIG_KEYS: tuple[str, ...] = (
    "volume",
    "can_use_volume",
    "frozen_volume",
    "on_road_volume",
    "yesterday_volume",
    "market_value",
    "last_price",
    "avg_price",
    "profit_rate",
    "float_profit",
    "position_profit",
)


_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "localhost", "::1"})
MAX_CANCEL_REQ_CACHE = 4096


def _normalize_account_ids(account_ids: str | Iterable[str]) -> tuple[str, ...]:
    if isinstance(account_ids, str):
        cleaned = account_ids.strip()
        return (cleaned,) if cleaned else ()
    return tuple(dict.fromkeys(s for item in account_ids if (s := str(item).strip())))


@dataclass(frozen=True)
class KernelConfig:
    """内核运行时配置。"""

    account_ids: tuple[str, ...] = ()
    port: int = 18766
    token: str = ""
    allowed_ips: frozenset[str] = field(default_factory=frozenset)
    read_only: bool = False
    max_order_value: float = 0.0
    max_order_volume: int = 0
    max_orders_per_minute: int = 0
    max_orders_per_day: int = 0
    poll_interval: str = "10nMilliSecond"
    pending_cancel_timeout: float = 10.0
    max_body_bytes: int = MAX_BODY_BYTES
    native_max_body_bytes: int = NATIVE_MAX_BODY_BYTES
    native_log_buffer_size: int = DEFAULT_LOG_BUFFER_SIZE
    http_idle_timeout: float = HTTP_IDLE_TIMEOUT
    sse_heartbeat_sec: float = SSE_HEARTBEAT_SEC
    sse_buffer_size: int = SSE_BUFFER_MAX_EVENTS
    sse_max_send_buf: int = SSE_MAX_SEND_BUF_BYTES
    data_queue_size: int = DEFAULT_DATA_QUEUE_SIZE
    data_sse_max_send_buf: int = DATA_SSE_MAX_SEND_BUF_BYTES
    data_sub_grace_sec: float = DATA_SUB_GRACE_SEC
    enable_audit_log: bool = True
    audit_log_dir: str = "userdata/logs"
    audit_echo: bool = True


@dataclass(eq=False)
class _Conn:
    sock: socket.socket
    addr: tuple[str, int]
    mode: str = "http"
    recv_buf: bytearray = field(default_factory=bytearray)
    send_buf: bytearray = field(default_factory=bytearray)
    close_after_send: bool = False
    last_active: float = field(default_factory=time.monotonic)
    last_ping: float = field(default_factory=time.monotonic)
    waiting_order_key: tuple[str, int] | None = None
    waiting_data_req_id: int | None = None
    data_client_id: str = ""
    sse_account_ids: frozenset[str] = field(default_factory=frozenset)


@dataclass
class _PendingHttpAck:
    conn: _Conn
    close: bool
    deadline_mono: float
    client_req_id: str
    account_id: str
    order_id: int


class _AccountCancelSummary(TypedDict):
    total: int
    cancelled: list[int]
    queued: list[int]
    failed: list[dict[str, Any]]


@dataclass(frozen=True)
class _SseEvent:
    seq: int
    event_id: str
    frame: bytes
    account_id: str = ""


def _is_conn_open(conn: _Conn) -> bool:
    try:
        return conn.sock.fileno() != -1
    except OSError:
        return False


def _build_raw_response(
    http_status: int,
    content_type: str,
    body: bytes,
    *,
    close: bool,
    gzipped: bool = False,
) -> bytes:
    conn_val = "close" if close else "keep-alive"
    reason = _STATUS_REASONS.get(http_status, "OK")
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


def _build_json_response(http_status: int, payload: dict[str, Any], *, close: bool) -> bytes:
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    return _build_raw_response(http_status, "application/json; charset=utf-8", raw, close=close)


def _format_sse_frame(event: str, payload: dict[str, Any], *, event_id: str = "") -> bytes:
    prefix = f"id: {event_id}\n" if event_id else ""
    data = json.dumps(payload, ensure_ascii=False)
    return f"{prefix}event: {event}\ndata: {data}\n\n".encode()


def _parse_json_object(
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


def _parse_int(raw: Any, *, reject_bool: bool = False) -> int | None:
    if raw is None or (reject_bool and isinstance(raw, bool)):
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _is_order_reported(order_status: int, order_sysid: str) -> bool:
    return bool(order_sysid) or order_status not in (
        _xtconst.ORDER_UNREPORTED,
        _xtconst.ORDER_WAIT_REPORTING,
    )


def _order_ack_payload(
    order_id: int,
    order_sysid: str,
    order_status: int,
    *,
    duplicated: bool = False,
    wait_timeout: bool = False,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "order_id": order_id,
        "order_sysid": order_sysid,
        "order_status": order_status,
        "duplicated": duplicated,
    }
    if wait_timeout:
        payload["wait_timeout"] = True
    return payload


def _order_error_data(code: str, order_id: int) -> dict[str, int] | None:
    return {"order_id": order_id} if code == "ORDER_REJECTED" and order_id > 0 else None


def _with_client_req_id(mapped: dict[str, Any], rec: Any) -> dict[str, Any]:
    if rec is not None and rec.client_req_id:
        return {**mapped, "client_req_id": rec.client_req_id}
    return mapped


def _resolve_ip_policy(allowed_ips: frozenset[str]) -> tuple[str, frozenset[str], bool]:
    """根据 ``ALLOWED_IPS`` 解析 ``(bind_host, effective_allowed_ips, allow_all)``。

    - 空集合等价于仅允许 ``127.0.0.1``（仅绑定回环地址）
    - 包含 ``"0.0.0.0"`` 表示不限制来源 IP（绑定 ``0.0.0.0``）
    - 仅包含 ``127.0.0.1`` 时绑定 ``127.0.0.1``；含其他 IP 时绑定 ``0.0.0.0`` 并校验白名单
    """
    cleaned = frozenset(ip.strip() for ip in allowed_ips if ip and ip.strip())
    if not cleaned:
        return "127.0.0.1", frozenset({"127.0.0.1"}), False
    if "0.0.0.0" in cleaned:
        return "0.0.0.0", frozenset(), True
    bind_host = "127.0.0.1" if cleaned == frozenset({"127.0.0.1"}) else "0.0.0.0"
    return bind_host, cleaned, False


def _extract_host_name(raw_host: str) -> str | None:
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


def _lru_put[K, V](cache: collections.OrderedDict[K, V], key: K, value: V, limit: int) -> None:
    cache[key] = value
    cache.move_to_end(key)
    while len(cache) > limit:
        cache.popitem(last=False)


def _disambiguate_matches(
    matches: list[str],
    in_cache: Callable[[str], bool],
) -> tuple[bool, str | None]:
    if not matches:
        return False, None
    if len(matches) == 1:
        return True, matches[0]
    narrowed = [aid for aid in matches if in_cache(aid)]
    return True, narrowed[0] if len(narrowed) == 1 else None


class KernelServer:
    """大 QMT 交易内核主对象（保存于 ``sys._xtbridge_runtimes``）。"""

    def __init__(
        self,
        config: KernelConfig,
        *,
        passorder_fn: Callable[..., Any] | None = None,
        cancel_fn: Callable[..., Any] | None = None,
        get_trade_detail_data_fn: Callable[..., Any] | None = None,
        xtdata_provider: Callable[[], Any] | None = None,
        logger: AuditLogger | None = None,
        now_fn: Callable[[], float] | None = None,
        mono_fn: Callable[[], float] | None = None,
        datetime_fn: Callable[[], datetime.datetime] | None = None,
        target_globals: dict[str, Any] | None = None,
        qmt_globals_snapshot: dict[str, Any] | None = None,
    ) -> None:
        self.config = config
        self.account_ids: tuple[str, ...] = _normalize_account_ids(config.account_ids)
        self._account_id_set: frozenset[str] = frozenset(self.account_ids)
        self.has_trader: bool = bool(self.account_ids)
        self.capabilities: list[str] = (
            ["trader", "xtdata", "native"] if self.has_trader else ["xtdata", "native"]
        )
        self._passorder_fn = passorder_fn
        self._cancel_fn = cancel_fn
        self._get_trade_detail_data_fn = get_trade_detail_data_fn
        self._now_fn = now_fn or time.time
        self._mono_fn = mono_fn or time.monotonic
        self._datetime_fn = datetime_fn or datetime.datetime.now

        self.logger = (
            logger
            if logger is not None
            else AuditLogger(
                log_dir=config.audit_log_dir,
                enabled=config.enable_audit_log,
                echo=config.audit_echo,
            )
        )
        self.version = __version__
        self.started_mono = self._mono_fn()
        self.poll_count = 0
        self._last_poll_ms = 0.0
        self._max_poll_ms = 0.0
        self.closed = False

        self.bind_host, self.effective_allowed_ips, self.allow_all_ips = _resolve_ip_policy(
            config.allowed_ips
        )
        self.insecure_open: bool = self.allow_all_ips and not config.token
        self.native_active: bool = False
        self._native_ignored_accounts_logged: bool = False
        self.native_sse_conns: set[_Conn] = set()
        self.native_runner: NativeRunner | None = None
        self.trading_paused: bool = False
        self._order_timestamps_mono: collections.deque[float] = collections.deque()
        self._orders_today_count: int = 0
        self._risk_rejected_count: int = 0
        self._last_callback_ts: dict[str, float] = {}
        self._cancel_req_by_order: collections.OrderedDict[tuple[str, int], str] = (
            collections.OrderedDict()
        )
        self._cancel_req_by_sysid: collections.OrderedDict[tuple[str, str], str] = (
            collections.OrderedDict()
        )

        self.active_ctx: Any = None
        now_dt = self._datetime_fn()
        self.trading_date: datetime.date = now_dt.date()
        self.account_statuses: dict[str, int] = {
            aid: _xtconst.ACCOUNT_STATUS_INVALID for aid in self.account_ids
        }
        self.subscribed_accounts: set[str] = set()
        self._last_asset_sigs: dict[str, tuple[Any, ...]] = {}
        self._last_status_emitted: dict[str, int] = {}
        self._last_position_sigs: dict[tuple[str, str], tuple[Any, ...]] = {}
        self._last_recovery_check_mono: float = 0.0
        self.trader_active: bool = False
        self._data_used: bool = False
        self._shared_warned: bool = False

        self.registries: dict[str, OrderRegistry] = {
            aid: OrderRegistry(
                pending_cancel_timeout=config.pending_cancel_timeout,
                now_dt=now_dt,
            )
            for aid in self.account_ids
        }

        self.event_seq = 0
        self.sse_buffer: collections.deque[_SseEvent] = collections.deque(
            maxlen=config.sse_buffer_size
        )
        self.pending_http_acks: dict[tuple[str, int], list[_PendingHttpAck]] = {}
        self.conns: dict[int, _Conn] = {}
        self.sse_conns: set[_Conn] = set()

        # 远程 xtdata 异步请求与独立行情 SSE 连接状态
        self._data_req_seq = 0
        self.pending_data_conns: dict[int, tuple[_Conn, bool]] = {}
        self._pending_sub_clients: dict[int, str] = {}
        self.data_sse_conns: dict[str, _Conn] = {}
        self._data_client_disconnected_at: dict[str, float] = {}
        self.data_service = XtDataService(
            self.logger,
            max_queue_size=config.data_queue_size,
            xtdata_provider=xtdata_provider,
            now_fn=self._now_fn,
        )

        self.selector = selectors.DefaultSelector()
        self.listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock_opt = getattr(socket, "SO_EXCLUSIVEADDRUSE", socket.SO_REUSEADDR)
            self.listen_sock.setsockopt(socket.SOL_SOCKET, sock_opt, 1)
            self.listen_sock.bind((self.bind_host, config.port))
            self.listen_sock.listen(64)
            self.listen_sock.setblocking(False)
            self.selector.register(self.listen_sock, selectors.EVENT_READ, data=None)
        except Exception:
            with contextlib.suppress(Exception):
                self.listen_sock.close()
            with contextlib.suppress(Exception):
                self.selector.close()
            raise

        self.boot_id = f"{int(self._now_fn() * 1000)}-{self.bound_port}"
        self.native_runner = NativeRunner(
            boot_id=self.boot_id,
            instance_tag=str(self.bound_port),
            target_globals=target_globals if target_globals is not None else {},
            qmt_globals_snapshot=(qmt_globals_snapshot if qmt_globals_snapshot is not None else {}),
            read_only=config.read_only,
            logger=self.logger,
            log_buffer_size=config.native_log_buffer_size,
            now_fn=self._now_fn,
            on_log=self._broadcast_native_sse,
            debug_bind_host=self.bind_host,
            debug_allowed_ips=self.effective_allowed_ips,
            debug_allow_all_ips=self.allow_all_ips,
            has_live_accounts=self.has_trader,
        )
        if self.insecure_open:
            self.logger.warning(
                f"security warning: ALLOWED_IPS 包含 0.0.0.0 且未配置 API_TOKEN，"
                f"任意网络主机均可免鉴权访问本内核 ({self.bind_host}:{self.bound_port})，"
                "跨机实盘强烈建议配置 API_TOKEN 或限定 ALLOWED_IPS。"
            )
        if config.read_only:
            self.logger.info(f"kernel running in READ_ONLY mode (port={self.bound_port})")
        if not self.has_trader:
            # 未配置资金账号时在后台线程预热导入 xtquant.xtdata，避免首条查询等待冷启动
            self.data_service.prewarm()

    @property
    def bound_port(self) -> int:
        return int(self.listen_sock.getsockname()[1])

    @property
    def ready(self) -> bool:
        if not self.has_trader:
            return True
        return all(reg.ready for reg in self.registries.values())

    def set_context(self, ctx: Any) -> None:
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.set_context(ctx)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        if self.native_runner is not None:
            self.native_runner.close()
        self.native_sse_conns.clear()
        self.pending_http_acks.clear()
        self.pending_data_conns.clear()
        self._pending_sub_clients.clear()
        self.data_sse_conns.clear()
        self._data_client_disconnected_at.clear()
        self.data_service.close()
        for conn in list(self.conns.values()):
            self._close_conn(conn)
        with contextlib.suppress(Exception):
            self.selector.unregister(self.listen_sock)
        with contextlib.suppress(Exception):
            self.listen_sock.close()
        with contextlib.suppress(Exception):
            self.selector.close()
        self.logger.info(f"kernel closed boot_id={self.boot_id}")

    # ======================== 主循环与 I/O ========================

    def poll(self, ctx: Any) -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.set_context(ctx)
        self.poll_count += 1
        t0 = time.perf_counter()
        now_mono = self._mono_fn()

        try:
            if self.has_trader:
                self._check_day_rollover()
            self._drain_data_io()
            for key, mask in self.selector.select(timeout=0):
                if key.data is None:
                    self._accept_all()
                else:
                    conn: _Conn = key.data
                    if mask & selectors.EVENT_READ:
                        self._handle_read(conn)
                    if _is_conn_open(conn) and (mask & selectors.EVENT_WRITE):
                        self._flush_write(conn)
            self._drain_data_io()
            self._maintenance(now_mono)
        except Exception as exc:
            self.logger.error(f"poll error: {exc}")
        finally:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self._last_poll_ms = elapsed_ms
            if elapsed_ms > self._max_poll_ms:
                self._max_poll_ms = elapsed_ms

    def _accept_all(self) -> None:
        while True:
            try:
                client_sock, addr = self.listen_sock.accept()
            except (BlockingIOError, OSError):
                break

            peer_ip = str(addr[0])
            client_sock.setblocking(False)
            with contextlib.suppress(OSError):
                client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

            now_mono = self._mono_fn()
            rejected = not self.allow_all_ips and peer_ip not in self.effective_allowed_ips
            conn = _Conn(
                sock=client_sock,
                addr=(peer_ip, int(addr[1])),
                mode="reject" if rejected else "http",
                last_active=now_mono,
                last_ping=now_mono,
            )
            self.conns[client_sock.fileno()] = conn
            self.selector.register(client_sock, selectors.EVENT_READ, data=conn)
            if rejected:
                self._reject_ip(conn, peer_ip)

    def _reject_ip(self, conn: _Conn, peer_ip: str) -> None:
        self.logger.warning(f"rejected ip={peer_ip}")
        payload = self._err_payload("FORBIDDEN_IP", f"client IP {peer_ip} is not allowed")
        self._enqueue(conn, _build_json_response(403, payload, close=True))

    def _close_conn(self, conn: _Conn) -> None:
        self.sse_conns.discard(conn)
        self.native_sse_conns.discard(conn)
        if (
            conn.mode == "data_sse"
            and (cid := conn.data_client_id)
            and self.data_sse_conns.get(cid) is conn
        ):
            self.data_sse_conns.pop(cid, None)
            if not self.closed:
                self._data_client_disconnected_at[cid] = self._mono_fn()
        if (req_id := conn.waiting_data_req_id) is not None:
            self.pending_data_conns.pop(req_id, None)
            self.data_service.cancel(req_id)
            conn.waiting_data_req_id = None
        if (order_key := conn.waiting_order_key) is not None:
            if (waiters := self.pending_http_acks.get(order_key)) is not None:
                remaining = [w for w in waiters if w.conn is not conn]
                if remaining:
                    self.pending_http_acks[order_key] = remaining
                else:
                    self.pending_http_acks.pop(order_key, None)
            conn.waiting_order_key = None

        with contextlib.suppress(OSError):
            self.conns.pop(conn.sock.fileno(), None)
        with contextlib.suppress(Exception):
            self.selector.unregister(conn.sock)
        with contextlib.suppress(OSError):
            conn.sock.close()

    def _update_interest(self, conn: _Conn) -> None:
        if not _is_conn_open(conn):
            return
        events = selectors.EVENT_READ | (selectors.EVENT_WRITE if conn.send_buf else 0)
        try:
            self.selector.modify(conn.sock, events, data=conn)
        except Exception:
            self._close_conn(conn)

    def _enqueue(self, conn: _Conn, data: bytes) -> None:
        if not _is_conn_open(conn):
            return
        conn.send_buf.extend(data)
        self._flush_write(conn)

    def _flush_write(self, conn: _Conn) -> None:
        while conn.send_buf:
            try:
                sent = conn.sock.send(conn.send_buf)
            except BlockingIOError:
                break
            except OSError:
                self._close_conn(conn)
                return
            if sent == 0:
                self._close_conn(conn)
                return
            del conn.send_buf[:sent]
            conn.last_active = self._mono_fn()

        if not conn.send_buf:
            if conn.mode == "reject":
                with contextlib.suppress(OSError):
                    conn.sock.shutdown(socket.SHUT_WR)
                conn.mode = "reject_drain"
                conn.last_active = self._mono_fn()
            elif conn.close_after_send:
                self._close_conn(conn)
                return
        self._update_interest(conn)

    def _handle_read(self, conn: _Conn) -> None:
        try:
            chunk = conn.sock.recv(65536)
        except BlockingIOError:
            return
        except OSError:
            self._close_conn(conn)
            return

        if not chunk:
            self._close_conn(conn)
            return

        conn.last_active = self._mono_fn()
        if conn.mode in ("sse", "data_sse", "native_sse", "reject", "reject_drain"):
            return

        conn.recv_buf.extend(chunk)
        max_buf_body = max(self.config.max_body_bytes, self.config.native_max_body_bytes)
        if len(conn.recv_buf) > max_buf_body + MAX_HEADER_BYTES:
            self._send_err(conn, 413, "BODY_TOO_LARGE", "request body exceeds limit", close=True)
            return

        self._process_http_requests(conn)

    def _process_http_requests(self, conn: _Conn) -> None:
        while (
            conn.mode == "http"
            and not conn.close_after_send
            and conn.waiting_order_key is None
            and conn.waiting_data_req_id is None
            and _is_conn_open(conn)
        ):
            header_end = conn.recv_buf.find(b"\r\n\r\n")
            if header_end == -1:
                if len(conn.recv_buf) > MAX_HEADER_BYTES:
                    self._send_err(conn, 400, "INVALID_PARAM", "header too large", close=True)
                return

            lines = conn.recv_buf[:header_end].decode("iso-8859-1").split("\r\n")
            req_parts = lines[0].split(" ")
            if len(req_parts) != 3:
                self._send_err(conn, 400, "INVALID_PARAM", "malformed request line", close=True)
                return

            method, target, http_ver = req_parts[0].upper(), req_parts[1], req_parts[2].upper()
            headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()

            content_length = 0
            req_path = urllib.parse.urlsplit(target).path
            body_limit = (
                self.config.native_max_body_bytes
                if req_path.startswith("/v1/native/")
                else self.config.max_body_bytes
            )
            if "content-length" in headers:
                try:
                    content_length = int(headers["content-length"])
                except ValueError:
                    self._send_err(conn, 400, "INVALID_PARAM", "invalid content-length", close=True)
                    return
                if content_length < 0 or content_length > body_limit:
                    self._send_err(
                        conn, 413, "BODY_TOO_LARGE", "request body exceeds limit", close=True
                    )
                    return

            total_len = header_end + 4 + content_length
            if len(conn.recv_buf) < total_len:
                return

            body = bytes(conn.recv_buf[header_end + 4 : total_len])
            del conn.recv_buf[:total_len]

            conn_hdr = headers.get("connection", "").lower()
            keep_alive = (
                (conn_hdr != "close") if http_ver == "HTTP/1.1" else (conn_hdr == "keep-alive")
            )
            self._dispatch(conn, method, target, headers, body, close=not keep_alive)

    # ======================== 响应辅助 ========================

    def _err_payload(self, code: str, msg: str, data: Any = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"ok": False, "code": code, "msg": msg, "ts": self._now_fn()}
        if data is not None:
            payload["data"] = data
        return payload

    def _send_json(
        self, conn: _Conn, http_status: int, payload: dict[str, Any], close: bool
    ) -> None:
        conn.close_after_send = close
        self._enqueue(conn, _build_json_response(http_status, payload, close=close))

    def _send_ok(self, conn: _Conn, data: Any, *, close: bool) -> None:
        self._send_json(conn, 200, {"ok": True, "data": data, "ts": self._now_fn()}, close=close)

    def _send_err(
        self,
        conn: _Conn,
        http_status: int,
        code: str,
        msg: str,
        *,
        close: bool,
        data: Any = None,
    ) -> None:
        self._send_json(conn, http_status, self._err_payload(code, msg, data=data), close=close)

    def _parse_json_or_error(
        self, conn: _Conn, body: bytes, *, allow_empty: bool = False, close: bool
    ) -> dict[str, Any] | None:
        req, parse_err = _parse_json_object(body, allow_empty=allow_empty)
        if req is None:
            self._send_err(conn, 200, "INVALID_PARAM", parse_err or "", close=close)
            return None
        return req

    def _reject_if_read_only(self, conn: _Conn, *, close: bool) -> bool:
        if self.config.read_only:
            self._send_err(conn, 200, "READ_ONLY", "kernel is in read-only mode", close=close)
            return True
        return False

    def _validate_account_or_error(self, conn: _Conn, account_id: str, *, close: bool) -> bool:
        if err := self._check_account(account_id):
            self._send_err(conn, 200, "ACCOUNT_MISMATCH", err, close=close)
            return False
        return True

    def _get_order_record(self, account_id: str, order_id: int) -> Any:
        reg = self.registries.get(account_id)
        return reg.orders_by_id.get(order_id) if reg is not None and order_id > 0 else None

    # ======================== 鉴权与路由 ========================

    def _is_token_valid(self, headers: dict[str, str]) -> bool:
        if not self.config.token:
            return True
        provided = headers.get("x-bridge-token", "")
        return bool(provided) and hmac.compare_digest(provided, self.config.token)

    def _check_version(self, headers: dict[str, str]) -> bool:
        client_ver = headers.get("x-bridge-version", "")
        return bool(client_ver) and hmac.compare_digest(client_ver, self.version)

    def _check_account(self, account_id: str) -> str | None:
        if not account_id:
            return "account_id is required"
        if account_id not in self._account_id_set:
            return f"account_id {account_id!r} is not configured"
        return None

    def _mark_trader_used(self) -> None:
        if not self.trader_active:
            self.trader_active = True
            self._check_shared_usage()

    def _mark_data_used(self) -> None:
        if not self._data_used:
            self._data_used = True
            self._check_shared_usage()

    def _mark_native_used(self) -> None:
        if not self.native_active:
            self.native_active = True
            if (
                self.has_trader
                and not self.trader_active
                and not self._native_ignored_accounts_logged
            ):
                self._native_ignored_accounts_logged = True
                self.logger.info(
                    "kernel acting as native hot-reload runtime; "
                    f"ignoring configured ACCOUNT_IDS={list(self.account_ids)}"
                )

    @property
    def _trader_callbacks_active(self) -> bool:
        return self.has_trader and not (self.native_active and not self.trader_active)

    def _check_shared_usage(self) -> None:
        if self.has_trader and self.trader_active and self._data_used and not self._shared_warned:
            self._shared_warned = True
            self.logger.warning(
                "当前大 QMT 策略实例同时承接交易与远程 xtdata 行情服务 (boot_id="
                f"{self.boot_id})。批量行情查询/下载或重启升级可能影响交易稳定性，"
                "建议单独开启一个策略实例（留空 ACCOUNT_IDS、使用独立端口如 18767）"
                "专职承接 xtdata。"
            )

    def _check_host_and_origin(self, headers: dict[str, str]) -> tuple[str, str] | None:
        if headers.get("origin", "").strip():
            return "FORBIDDEN_ORIGIN", "browser cross-origin requests are forbidden"
        raw_host = headers.get("host", "")
        if raw_host:
            hostname = _extract_host_name(raw_host)
            if hostname is None:
                return "FORBIDDEN_HOST", f"invalid Host header: {raw_host!r}"
            if self.bind_host == "127.0.0.1" and hostname not in _LOOPBACK_HOSTS:
                return "FORBIDDEN_HOST", f"Host header {raw_host!r} is not allowed on loopback"
        return None

    def _dispatch(
        self,
        conn: _Conn,
        method: str,
        target: str,
        headers: dict[str, str],
        body: bytes,
        *,
        close: bool,
    ) -> None:
        if host_err := self._check_host_and_origin(headers):
            code, msg = host_err
            self.logger.warning(f"rejected request code={code} addr={conn.addr[0]} msg={msg}")
            self._send_err(conn, 403, code, msg, close=True)
            return

        parsed = urllib.parse.urlsplit(target)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        # /v1/ping 免鉴权与版本校验，始终返回 version
        if method == "GET" and path == "/v1/ping":
            self._handle_ping(conn, headers, close=close)
            return

        if not self._is_token_valid(headers):
            self._send_err(conn, 401, "UNAUTHORIZED", "missing or invalid token", close=True)
            return

        if not self._check_version(headers):
            client_ver = headers.get("x-bridge-version", "")
            self._send_err(
                conn,
                409,
                "VERSION_MISMATCH",
                f"version mismatch: kernel={self.version}, client={client_ver or '<missing>'}",
                close=close,
            )
            return

        if method == "GET" and path == "/v1/health":
            self._handle_health(conn, close=close)
            return

        if path.startswith("/v1/data/"):
            self._dispatch_data(conn, method, path, qs, headers, body, close=close)
            return

        if path.startswith("/v1/native/"):
            self._dispatch_native(conn, method, path, headers, body, close=close)
            return

        if not self.has_trader:
            self._send_err(
                conn,
                200,
                "TRADER_DISABLED",
                "this kernel instance has no account_ids configured (xtdata-only)",
                close=close,
            )
            return

        self._mark_trader_used()
        match (method, path):
            case ("GET", "/v1/events"):
                self._handle_sse(conn, qs, headers)
            case ("GET", "/v1/asset"):
                self._handle_asset(conn, qs, close=close)
            case ("GET", "/v1/positions"):
                self._handle_positions(conn, qs, close=close)
            case ("GET", "/v1/orders"):
                self._handle_orders_get(conn, qs, close=close)
            case ("GET", "/v1/trades"):
                self._handle_trades(conn, qs, close=close)
            case ("POST", "/v1/orders"):
                self._handle_order_post(conn, body, close=close)
            case ("POST", "/v1/orders/cancel"):
                self._handle_order_cancel(conn, body, close=close)
            case ("GET", "/v1/accounts"):
                self._handle_accounts(conn, close=close)
            case ("GET", "/v1/account/status"):
                self._handle_account_status(conn, close=close)
            case ("POST", "/v1/subscribe"):
                self._handle_subscribe(conn, body, close=close)
            case ("POST", "/v1/admin/pause"):
                self._handle_admin_pause(conn, body, close=close)
            case ("POST", "/v1/admin/cancel_all"):
                self._handle_admin_cancel_all(conn, body, close=close)
            case _:
                self._send_err(conn, 404, "NOT_FOUND", f"not found: {method} {path}", close=close)

    # ======================== 远程 xtdata 路由与回包 ========================

    def _dispatch_data(
        self,
        conn: _Conn,
        method: str,
        path: str,
        qs: dict[str, list[str]],
        headers: dict[str, str],
        body: bytes,
        *,
        close: bool,
    ) -> None:
        self._mark_data_used()

        if method == "GET" and path == "/v1/data/events":
            self._handle_data_sse(conn, qs)
            return

        accept_gzip = "gzip" in headers.get("accept-encoding", "").lower()
        if method == "GET" and path == "/v1/data/sector/list":
            action = "sector_list"
            params: dict[str, Any] = {}
        elif method == "POST" and (mapped_action := _DATA_POST_ACTIONS.get(path)) is not None:
            action = mapped_action
            req = self._parse_json_or_error(conn, body, allow_empty=True, close=close)
            if req is None:
                return
            params = req
        else:
            self._send_err(conn, 404, "NOT_FOUND", f"not found: {method} {path}", close=close)
            return

        sub_cid = ""
        if action == "subscribe" and bool(params.get("need_callback", True)):
            sub_cid = str(params.get("client_id", "")).strip()
            if sub_cid and sub_cid not in self.data_sse_conns:
                self._data_client_disconnected_at.setdefault(sub_cid, self._mono_fn())

        self._data_req_seq += 1
        req_id = self._data_req_seq
        task = DataTask(req_id=req_id, action=action, params=params, accept_gzip=accept_gzip)
        if not self.data_service.submit(task):
            self._send_err(conn, 503, "DATA_BUSY", "xtdata worker queue is full", close=close)
            return

        if sub_cid:
            self._pending_sub_clients[req_id] = sub_cid
        conn.waiting_data_req_id = req_id
        self.pending_data_conns[req_id] = (conn, close)

    def _handle_data_sse(self, conn: _Conn, qs: dict[str, list[str]]) -> None:
        client_id = qs.get("client_id", [""])[0].strip()
        if not client_id:
            self._send_err(
                conn, 400, "INVALID_PARAM", "client_id query param is required", close=True
            )
            return

        old_conn = self.data_sse_conns.get(client_id)
        if old_conn is not None and old_conn is not conn:
            old_conn.data_client_id = ""
            self._close_conn(old_conn)

        conn.mode = "data_sse"
        conn.data_client_id = client_id
        conn.close_after_send = False
        conn.last_ping = self._mono_fn()
        self.data_sse_conns[client_id] = conn
        self._data_client_disconnected_at.pop(client_id, None)

        hello_payload = {
            "version": self.version,
            "boot_id": self.boot_id,
            "client_id": client_id,
            "trader_active": self.trader_active,
        }
        self._enqueue(conn, _SSE_HEADERS + _format_sse_frame("hello", hello_payload))
        self.logger.info(
            f"data sse connected client_id={client_id} addr={conn.addr[0]}:{conn.addr[1]} "
            f"total={len(self.data_sse_conns)}"
        )

    def _deliver_data_result(self, res: DataResult) -> None:
        sub_cid = self._pending_sub_clients.pop(res.req_id, "")
        if sub_cid and not self.closed and sub_cid not in self.data_sse_conns:
            self._data_client_disconnected_at.setdefault(sub_cid, self._mono_fn())
        entry = self.pending_data_conns.pop(res.req_id, None)
        if entry is None:
            self.logger.warning(
                f"xtdata result dropped (client disconnected) req_id={res.req_id} "
                f"action={res.action} elapsed_ms={res.elapsed_ms}"
            )
            return
        conn, close = entry
        conn.waiting_data_req_id = None
        if not _is_conn_open(conn):
            self.logger.warning(
                f"xtdata result dropped (socket closed) req_id={res.req_id} "
                f"action={res.action} elapsed_ms={res.elapsed_ms}"
            )
            return
        conn.close_after_send = close
        raw_resp = _build_raw_response(
            res.http_status,
            res.content_type,
            res.body,
            close=close,
            gzipped=res.gzipped,
        )
        self._enqueue(conn, raw_resp)
        if _is_conn_open(conn) and not conn.close_after_send and conn.recv_buf:
            self._process_http_requests(conn)

    def _drain_data_io(self) -> None:
        for res in self.data_service.drain_results():
            self._deliver_data_result(res)
        self._drain_data_pushes()

    def _drain_data_pushes(self) -> None:
        max_buf = self.config.data_sse_max_send_buf
        for client_id, sub_id, kind, data in self.data_service.drain_pushes():
            conn = self.data_sse_conns.get(client_id)
            if conn is None or not _is_conn_open(conn):
                continue
            buf_len = len(conn.send_buf)
            if buf_len > max_buf * 2:
                self.logger.warning(
                    f"closing severely congested data sse client={client_id} buf={buf_len}"
                )
                self._close_conn(conn)
                continue
            if buf_len > max_buf:
                self.logger.warning(
                    f"dropping quote frame for slow data sse client={client_id} "
                    f"sub_id={sub_id} buf={buf_len}"
                )
                continue
            self._enqueue(conn, _format_sse_frame(kind, {"sub_id": sub_id, "data": data}))

    # ======================== 原生热重载路由与日志 SSE ========================

    def _broadcast_native_sse(self, item: dict[str, Any]) -> None:
        event_name = str(item.get("event", "log"))
        event_id = str(item.get("event_id", ""))
        payload = item.get("payload")
        if not isinstance(payload, dict):
            return
        frame = _format_sse_frame(event_name, payload, event_id=event_id)
        for conn in list(self.native_sse_conns):
            if len(conn.send_buf) > NATIVE_SSE_MAX_SEND_BUF_BYTES:
                self.logger.warning(f"closing slow native sse client {conn.addr[0]}:{conn.addr[1]}")
                self._close_conn(conn)
                continue
            self._enqueue(conn, frame)

    def _dispatch_native(
        self,
        conn: _Conn,
        method: str,
        path: str,
        headers: dict[str, str],
        body: bytes,
        *,
        close: bool,
    ) -> None:
        assert self.native_runner is not None
        match (method, path):
            case ("GET", "/v1/native/status"):
                self._send_ok(conn, self.native_runner.status(), close=close)
            case ("GET", "/v1/native/logs"):
                self._handle_native_logs_sse(conn, headers)
            case ("POST", "/v1/native/deploy"):
                self._mark_native_used()
                self._handle_native_deploy(conn, body, close=close)
            case ("POST", "/v1/native/exec"):
                self._mark_native_used()
                self._handle_native_exec(conn, body, close=close)
            case ("POST", "/v1/native/invoke"):
                self._mark_native_used()
                self._handle_native_invoke(conn, body, close=close)
            case ("POST", "/v1/native/reset"):
                self._send_ok(conn, self.native_runner.reset(), close=close)
            case ("POST", "/v1/native/debug/start"):
                self._mark_native_used()
                self._handle_native_debug_start(conn, body, close=close)
            case ("POST", "/v1/native/debug/breakpoints"):
                self._handle_native_debug_breakpoints(conn, body, close=close)
            case ("POST", "/v1/native/debug/stop"):
                self._send_ok(conn, self.native_runner.stop_debug(), close=close)
            case ("GET", "/v1/native/debug/status"):
                self._send_ok(conn, self.native_runner.debug_status(), close=close)
            case _:
                self._send_err(conn, 404, "NOT_FOUND", f"not found: {method} {path}", close=close)

    def _handle_native_debug_start(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        assert self.native_runner is not None
        if (req := self._parse_json_or_error(conn, body, allow_empty=True, close=close)) is None:
            return
        mode = str(req.get("mode", "pdb")).strip().lower() or "pdb"
        raw_bps = req.get("breakpoints")
        bps = list(raw_bps) if isinstance(raw_bps, list) else []
        try:
            timeout = float(req.get("timeout", 60.0))
            port = int(req.get("port", 0))
            info = self.native_runner.start_debug(
                mode=mode,
                breakpoints=bps,
                timeout=timeout,
                port=port,
            )
        except (ValueError, OSError) as exc:
            self._send_err(conn, 200, "NATIVE_DEBUG_ERROR", str(exc), close=close)
            return
        self._send_ok(conn, info, close=close)

    def _handle_native_debug_breakpoints(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        assert self.native_runner is not None
        if (req := self._parse_json_or_error(conn, body, allow_empty=True, close=close)) is None:
            return
        raw_bps = req.get("breakpoints")
        bps = list(raw_bps) if isinstance(raw_bps, list) else []
        try:
            res = self.native_runner.set_debug_breakpoints(bps)
        except RuntimeError as exc:
            self._send_err(conn, 200, "NATIVE_DEBUG_ERROR", str(exc), close=close)
            return
        self._send_ok(conn, {"breakpoints": res}, close=close)

    def _handle_native_logs_sse(self, conn: _Conn, headers: dict[str, str]) -> None:
        assert self.native_runner is not None
        conn.mode = "native_sse"
        conn.close_after_send = False
        conn.last_ping = self._mono_fn()
        self.native_sse_conns.add(conn)

        last_event_id = headers.get("last-event-id", "").strip()
        gap, replay = self.native_runner.compute_log_replay(last_event_id)
        hello_payload = {
            "version": self.version,
            "boot_id": self.boot_id,
            "gap": gap,
            "status": self.native_runner.status(),
        }
        chunks = [
            _SSE_HEADERS,
            _format_sse_frame("hello", hello_payload),
            *(_format_sse_frame("log", rec.payload, event_id=rec.event_id) for rec in replay),
        ]
        self._enqueue(conn, b"".join(chunks))
        self.logger.info(
            f"native sse connected addr={conn.addr[0]}:{conn.addr[1]} "
            f"gap={gap} replayed={len(replay)} total={len(self.native_sse_conns)}"
        )

    def _handle_native_deploy(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        assert self.native_runner is not None
        if (req := self._parse_json_or_error(conn, body, close=close)) is None:
            return
        raw_files = req.get("files")
        if not isinstance(raw_files, dict) or not raw_files:
            self._send_err(
                conn, 200, "INVALID_PARAM", "files must be a non-empty object", close=close
            )
            return
        entry = str(req.get("entry", ""))
        mode = str(req.get("mode", "hot")).strip().lower() or "hot"
        raw_run_init = req.get("run_init")
        run_init = None if raw_run_init is None else bool(raw_run_init)
        try:
            result = self.native_runner.deploy(
                raw_files,
                entry=entry,
                mode=mode,
                run_init=run_init,
            )
        except ValueError as exc:
            self._send_err(conn, 200, "INVALID_PARAM", str(exc), close=close)
            return
        except SyntaxError as exc:
            tb = "".join(traceback.format_exception(exc))
            self._send_err(conn, 200, "NATIVE_SYNTAX_ERROR", tb.rstrip(), close=close)
            return
        except Exception as exc:
            tb = "".join(traceback.format_exception(exc))
            self._send_err(conn, 200, "NATIVE_DEPLOY_ERROR", tb.rstrip(), close=close)
            return
        self._send_ok(conn, result, close=close)

    def _handle_native_exec(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        assert self.native_runner is not None
        if (req := self._parse_json_or_error(conn, body, close=close)) is None:
            return
        code = req.get("code")
        if not isinstance(code, str) or not code.strip():
            self._send_err(
                conn, 200, "INVALID_PARAM", "code must be a non-empty string", close=close
            )
            return
        filename = str(req.get("filename") or "<native-eval>")
        self._send_ok(conn, self.native_runner.eval_code(code, filename=filename), close=close)

    def _handle_native_invoke(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        assert self.native_runner is not None
        if (req := self._parse_json_or_error(conn, body, close=close)) is None:
            return
        func_name = str(req.get("func", "")).strip()
        if not func_name:
            self._send_err(conn, 200, "INVALID_PARAM", "func is required", close=close)
            return
        try:
            res = self.native_runner.invoke(func_name)
        except (ValueError, RuntimeError, AttributeError) as exc:
            self._send_err(conn, 200, "NATIVE_INVOKE_ERROR", str(exc), close=close)
            return
        self._send_ok(conn, res, close=close)

    # ======================== 端点实现 ========================

    def _handle_ping(self, conn: _Conn, headers: dict[str, str], *, close: bool) -> None:
        data: dict[str, Any] = {"version": self.version}
        if self._is_token_valid(headers):
            data.update(
                {
                    "boot_id": self.boot_id,
                    "account_ids": list(self.account_ids),
                    "accounts_ready": {aid: reg.ready for aid, reg in self.registries.items()},
                    "account_statuses": dict(self.account_statuses),
                    "capabilities": list(self.capabilities),
                    "bind_host": self.bind_host,
                    "insecure_open": self.insecure_open,
                    "read_only": self.config.read_only,
                    "native_active": self.native_active,
                    "trading_paused": self.trading_paused,
                    "trader_active": self.trader_active,
                    "ready": self.ready,
                    "data_ready": self.data_service.ready,
                    "uptime": round(max(0.0, self._mono_fn() - self.started_mono), 3),
                    "poll_count": self.poll_count,
                    "sse_clients": len(self.sse_conns),
                    "data_sse_clients": len(self.data_sse_conns),
                    "data_subscriptions": self.data_service.subscription_count,
                    "last_seq": self.event_seq,
                }
            )
        self._send_ok(conn, data, close=close)

    def _prune_order_minute_window(self, now_mono: float) -> int:
        cutoff = now_mono - 60.0
        while self._order_timestamps_mono and self._order_timestamps_mono[0] <= cutoff:
            self._order_timestamps_mono.popleft()
        return len(self._order_timestamps_mono)

    def _handle_health(self, conn: _Conn, *, close: bool) -> None:
        now_mono = self._mono_fn()
        trader_info: dict[str, Any] | None = None
        if self.has_trader:
            orders_last_min = self._prune_order_minute_window(now_mono)
            accounts_detail = {
                aid: {
                    "status": self.account_statuses[aid],
                    "ready": reg.ready,
                    "tracked_orders": len(reg.orders_by_id),
                    "pending_cancels": len(reg.pending_cancels),
                }
                for aid, reg in self.registries.items()
            }
            trader_info = {
                "account_ids": list(self.account_ids),
                "ready": self.ready,
                "trading_date": self.trading_date.isoformat(),
                "accounts": accounts_detail,
                "sse_clients": len(self.sse_conns),
                "sse_buffer_len": len(self.sse_buffer),
                "last_seq": self.event_seq,
                "tracked_orders": sum(len(reg.orders_by_id) for reg in self.registries.values()),
                "pending_http_acks": sum(len(v) for v in self.pending_http_acks.values()),
                "pending_cancels": sum(
                    len(reg.pending_cancels) for reg in self.registries.values()
                ),
                "last_callbacks": dict(self._last_callback_ts),
                "risk": {
                    "max_order_value": self.config.max_order_value,
                    "max_order_volume": self.config.max_order_volume,
                    "max_orders_per_minute": self.config.max_orders_per_minute,
                    "max_orders_per_day": self.config.max_orders_per_day,
                    "orders_today": self._orders_today_count,
                    "orders_last_minute": orders_last_min,
                    "rejected_count": self._risk_rejected_count,
                },
            }
        data = {
            "version": self.version,
            "boot_id": self.boot_id,
            "uptime": round(max(0.0, now_mono - self.started_mono), 3),
            "capabilities": list(self.capabilities),
            "bind_host": self.bind_host,
            "port": self.bound_port,
            "insecure_open": self.insecure_open,
            "read_only": self.config.read_only,
            "trader_active": self.trader_active,
            "native_active": self.native_active,
            "trading_paused": self.trading_paused,
            "shared_warning": self._shared_warned,
            "poll": {
                "count": self.poll_count,
                "last_ms": round(self._last_poll_ms, 3),
                "max_ms": round(self._max_poll_ms, 3),
            },
            "trader": trader_info,
            "xtdata": {
                "ready": self.data_service.ready,
                "queue_depth": self.data_service.queue_depth,
                "queue_max": self.data_service.max_queue_size,
                "active_subscriptions": self.data_service.subscription_count,
                "data_sse_clients": len(self.data_sse_conns),
                "grace_clients": len(self._data_client_disconnected_at),
            },
            "native": (
                {
                    **self.native_runner.status(),
                    "log_sse_clients": len(self.native_sse_conns),
                }
                if self.native_runner is not None
                else None
            ),
        }
        self._send_ok(conn, data, close=close)

    def _compute_sse_replay(
        self,
        last_event_id: str,
        account_filter: frozenset[str],
    ) -> tuple[bool, list[_SseEvent]]:
        if not last_event_id:
            return False, []
        req_boot_id, sep, raw_seq = last_event_id.rpartition("-")
        if not sep or req_boot_id != self.boot_id or not raw_seq.isdigit():
            return True, []
        seq_num = int(raw_seq)
        if seq_num > self.event_seq:
            return True, []
        if seq_num == self.event_seq:
            return False, []
        if self.sse_buffer and seq_num < self.sse_buffer[0].seq - 1:
            return True, []
        replayed = [
            ev
            for ev in self.sse_buffer
            if ev.seq > seq_num
            and (not account_filter or not ev.account_id or ev.account_id in account_filter)
        ]
        return False, replayed

    def _parse_sse_account_filter(
        self, qs: dict[str, list[str]]
    ) -> tuple[frozenset[str] | None, str | None]:
        requested = [
            cleaned
            for item in qs.get("account_id", [])
            for part in item.split(",")
            if (cleaned := part.strip())
        ]
        for aid in requested:
            if err := self._check_account(aid):
                return None, err
        return frozenset(requested), None

    def _handle_sse(self, conn: _Conn, qs: dict[str, list[str]], headers: dict[str, str]) -> None:
        acct_filter, acct_err = self._parse_sse_account_filter(qs)
        if acct_filter is None:
            self._send_err(conn, 400, "ACCOUNT_MISMATCH", acct_err or "", close=True)
            return

        conn.mode = "sse"
        conn.sse_account_ids = acct_filter
        conn.close_after_send = False
        conn.last_ping = self._mono_fn()
        self.sse_conns.add(conn)

        last_event_id = headers.get("last-event-id", "").strip()
        gap, replay = self._compute_sse_replay(last_event_id, acct_filter)
        subscribed_ids = (
            [aid for aid in self.account_ids if aid in acct_filter]
            if acct_filter
            else list(self.account_ids)
        )
        accounts_ready = {aid: self.registries[aid].ready for aid in subscribed_ids}

        hello_payload = {
            "version": self.version,
            "boot_id": self.boot_id,
            "last_seq": self.event_seq,
            "gap": gap,
            "account_ids": list(self.account_ids),
            "subscribed_account_ids": subscribed_ids,
            "ready": all(accounts_ready.values()) if accounts_ready else True,
            "accounts_ready": accounts_ready,
            "trading_date": self.trading_date.isoformat(),
        }
        chunks = [
            _SSE_HEADERS,
            _format_sse_frame("hello", hello_payload),
            *(ev.frame for ev in replay),
        ]
        self._enqueue(conn, b"".join(chunks))
        self.logger.info(
            f"sse connected addr={conn.addr[0]}:{conn.addr[1]} accounts={subscribed_ids} "
            f"gap={gap} replayed={len(replay)} total={len(self.sse_conns)}"
        )

    def _call_detail(self, account_id: str, dtype: str) -> tuple[list[Any], str | None]:
        fn = self._get_trade_detail_data_fn
        if fn is None:
            return [], "get_trade_detail_data unavailable"
        try:
            items = fn(account_id, "STOCK", dtype) or []
            return list(items), None
        except Exception as exc:
            return [], str(exc)

    def _ensure_recovered(self, account_id: str, force: bool = False) -> bool:
        reg = self.registries.get(account_id)
        if reg is None:
            return False
        if reg.ready and not force:
            return True
        accounts, err = self._call_detail(account_id, "account")
        if err is not None:
            self.logger.warning(f"recovery account query failed account={account_id}: {err}")
            return False
        if not accounts:
            return False

        status_info = mapper.map_account_status(accounts[0])
        self.account_statuses[account_id] = status_info["status"]
        if self.account_statuses[account_id] != _xtconst.ACCOUNT_STATUS_OK:
            return False

        raw_orders, ord_err = self._call_detail(account_id, "order")
        if ord_err is not None:
            self.logger.warning(f"recovery order query failed account={account_id}: {ord_err}")
            return False

        recovered = reg.recover_from_orders(raw_orders)
        self.logger.info(
            f"recovery complete account={account_id} own_orders={recovered} "
            f"next_order_id={reg.next_order_id}"
        )
        return True

    def _ensure_all_recovered(self) -> None:
        for aid in self.registries:
            self._ensure_recovered(aid)

    def _validate_query_account(
        self, conn: _Conn, qs: dict[str, list[str]], *, close: bool
    ) -> str | None:
        raw = qs.get("account_id", [""])[0].strip()
        if not raw and len(self.account_ids) == 1:
            raw = self.account_ids[0]
        return raw if self._validate_account_or_error(conn, raw, close=close) else None

    def _query_detail_or_error(
        self, conn: _Conn, account_id: str, dtype: str, *, close: bool
    ) -> list[Any] | None:
        items, api_err = self._call_detail(account_id, dtype)
        if api_err is not None:
            self._send_err(conn, 200, "QMT_API_ERROR", api_err, close=close)
            return None
        return items

    def _handle_asset(self, conn: _Conn, qs: dict[str, list[str]], *, close: bool) -> None:
        if (account_id := self._validate_query_account(conn, qs, close=close)) is None:
            return
        if (
            accounts := self._query_detail_or_error(conn, account_id, "account", close=close)
        ) is None:
            return
        self._send_ok(conn, mapper.map_asset(accounts[0]) if accounts else None, close=close)

    def _handle_positions(self, conn: _Conn, qs: dict[str, list[str]], *, close: bool) -> None:
        if (account_id := self._validate_query_account(conn, qs, close=close)) is None:
            return
        if (
            raw_positions := self._query_detail_or_error(conn, account_id, "position", close=close)
        ) is None:
            return
        stock_code = qs.get("stock_code", [""])[0].strip().upper()
        mapped = [mapper.map_position(p) for p in raw_positions]
        if stock_code:
            mapped = [p for p in mapped if p["stock_code"].upper() == stock_code]
        self._send_ok(conn, mapped, close=close)

    def _handle_orders_get(self, conn: _Conn, qs: dict[str, list[str]], *, close: bool) -> None:
        if (account_id := self._validate_query_account(conn, qs, close=close)) is None:
            return
        order_id: int | None = None
        if raw_order_id := qs.get("order_id", [""])[0].strip():
            order_id = _parse_int(raw_order_id)
            if order_id is None:
                self._send_err(conn, 200, "INVALID_PARAM", "invalid order_id", close=close)
                return
        cancelable_only = qs.get("cancelable_only", ["0"])[0].strip().lower() in (
            "1",
            "true",
            "yes",
        )

        self._ensure_recovered(account_id)
        if (
            raw_orders := self._query_detail_or_error(conn, account_id, "order", close=close)
        ) is None:
            return
        result = self.registries[account_id].merge_orders_with_pending(
            raw_orders,
            order_id=order_id,
            cancelable_only=cancelable_only,
        )
        self._send_ok(conn, result, close=close)

    def _handle_trades(self, conn: _Conn, qs: dict[str, list[str]], *, close: bool) -> None:
        if (account_id := self._validate_query_account(conn, qs, close=close)) is None:
            return
        self._ensure_recovered(account_id)
        if (
            raw_deals := self._query_detail_or_error(conn, account_id, "deal", close=close)
        ) is None:
            return
        reg = self.registries[account_id]
        result = sorted(
            (reg.map_trade(d) for d in raw_deals),
            key=lambda item: (item["traded_time"], item["traded_id"]),
        )
        self._send_ok(conn, result, close=close)

    def _handle_accounts(self, conn: _Conn, *, close: bool) -> None:
        infos: list[dict[str, Any]] = []
        for aid in self.account_ids:
            accounts, api_err = self._call_detail(aid, "account")
            acct = None if (api_err is not None or not accounts) else accounts[0]
            info = mapper.map_account_info(
                acct,
                account_id=aid,
                fallback_status=self.account_statuses[aid],
            )
            if acct is not None:
                self.account_statuses[aid] = info["login_status"]
            infos.append(info)
        self._send_ok(conn, infos, close=close)

    def _handle_account_status(self, conn: _Conn, *, close: bool) -> None:
        statuses: list[dict[str, Any]] = []
        for aid in self.account_ids:
            if (accounts := self._query_detail_or_error(conn, aid, "account", close=close)) is None:
                return
            if accounts:
                status_info = mapper.map_account_status(accounts[0])
                self.account_statuses[aid] = status_info["status"]
            else:
                status_info = {
                    "account_id": aid,
                    "account_type": _xtconst.SECURITY_ACCOUNT,
                    "status": self.account_statuses[aid],
                }
            statuses.append(status_info)
        self._send_ok(conn, statuses, close=close)

    def _handle_subscribe(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        if (req := self._parse_json_or_error(conn, body, allow_empty=True, close=close)) is None:
            return
        account_id = str(req.get("account_id", ""))
        action = str(req.get("action", "subscribe")).lower()
        if not self._validate_account_or_error(conn, account_id, close=close):
            return
        if action == "unsubscribe":
            self.subscribed_accounts.discard(account_id)
        else:
            self.subscribed_accounts.add(account_id)
        self._send_ok(conn, {"result": 0}, close=close)

    def _parse_order_request(
        self, body: bytes
    ) -> tuple[dict[str, Any] | None, str | None, str | None]:
        req, parse_err = _parse_json_object(body)
        if req is None:
            return None, "INVALID_PARAM", parse_err

        expected_boot_id = req.get("expected_boot_id")
        if expected_boot_id is not None and str(expected_boot_id) != self.boot_id:
            return (
                None,
                "BOOT_ID_MISMATCH",
                f"expected boot_id={expected_boot_id}, current={self.boot_id}",
            )

        account_id = str(req.get("account_id", "")).strip()
        if err := self._check_account(account_id):
            return None, "ACCOUNT_MISMATCH", err

        stock_code = str(req.get("stock_code", "")).strip().upper()
        if not mapper.is_valid_stock_code(stock_code):
            return None, "INVALID_PARAM", f"invalid stock_code: {stock_code!r}"

        order_type = _parse_int(req.get("order_type"))
        if order_type is None:
            return None, "INVALID_PARAM", "order_type must be an integer (23 or 24)"
        if order_type not in (_xtconst.STOCK_BUY, _xtconst.STOCK_SELL):
            return None, "INVALID_PARAM", f"unsupported order_type for STOCK: {order_type}"

        order_volume = _parse_int(req.get("order_volume"), reject_bool=True)
        if order_volume is None or order_volume <= 0:
            return None, "INVALID_PARAM", "order_volume must be a positive integer"

        price_type = _parse_int(req.get("price_type"))
        if price_type is None:
            return None, "INVALID_PARAM", "price_type must be an integer"
        if price_type not in mapper.SUPPORTED_STOCK_PRICE_TYPES:
            return None, "INVALID_PARAM", f"unsupported price_type for STOCK: {price_type}"

        raw_price = req.get("price", 0.0)
        if isinstance(raw_price, bool):
            return None, "INVALID_PARAM", "price must be a number"
        try:
            price = float(raw_price)
        except (TypeError, ValueError):
            return None, "INVALID_PARAM", "price must be a number"
        if not math.isfinite(price):
            return None, "INVALID_PARAM", "price must be finite"
        if price_type == _xtconst.FIX_PRICE and price <= 0:
            return None, "INVALID_PARAM", "price must > 0 for FIX_PRICE"

        raw_wait = _parse_int(req.get("wait_ms", 0))
        if raw_wait is None:
            return None, "INVALID_PARAM", "wait_ms must be an integer"
        wait_ms = max(0, min(MAX_WAIT_MS, raw_wait))

        return (
            {
                "client_req_id": str(req.get("client_req_id", "")).strip(),
                "account_id": account_id,
                "stock_code": stock_code,
                "order_type": order_type,
                "order_volume": order_volume,
                "price_type": price_type,
                "price": price,
                "strategy_name": str(req.get("strategy_name", "")),
                "order_remark": str(req.get("order_remark", "")),
                "wait_ms": wait_ms,
            },
            None,
            None,
        )

    def _register_http_ack(
        self,
        conn: _Conn,
        account_id: str,
        order_id: int,
        client_req_id: str,
        wait_ms: int,
        *,
        close: bool,
    ) -> None:
        key = (account_id, order_id)
        conn.waiting_order_key = key
        ack = _PendingHttpAck(
            conn=conn,
            close=close,
            deadline_mono=self._mono_fn() + wait_ms / 1000.0,
            client_req_id=client_req_id,
            account_id=account_id,
            order_id=order_id,
        )
        self.pending_http_acks.setdefault(key, []).append(ack)

    def _record_idempotency_accepted(
        self,
        account_id: str,
        client_req_id: str,
        order_id: int,
        payload: dict[str, Any],
    ) -> None:
        if client_req_id and (reg := self.registries.get(account_id)) is not None:
            reg.set_idempotency(
                client_req_id,
                IdempotencyEntry(order_id=order_id, state="accepted", payload=dict(payload)),
            )

    def _record_idempotency_rejected(
        self,
        account_id: str,
        client_req_id: str,
        order_id: int,
        code: str,
        msg: str,
    ) -> None:
        if client_req_id and (reg := self.registries.get(account_id)) is not None:
            reg.set_idempotency(
                client_req_id,
                IdempotencyEntry(
                    order_id=order_id,
                    state="rejected",
                    error_code=code,
                    error_msg=msg,
                ),
            )

    def _send_order_junk_error(
        self,
        conn: _Conn,
        account_id: str,
        order_id: int,
        client_req_id: str,
        status_msg: str,
        *,
        close: bool,
    ) -> None:
        err_text = status_msg or "order rejected (ORDER_JUNK)"
        self._record_idempotency_rejected(
            account_id, client_req_id, order_id, "ORDER_REJECTED", err_text
        )
        self._send_err(
            conn,
            200,
            "ORDER_REJECTED",
            err_text,
            close=close,
            data=_order_error_data("ORDER_REJECTED", order_id),
        )

    def _handle_idempotent_order(
        self,
        conn: _Conn,
        account_id: str,
        client_req_id: str,
        wait_ms: int,
        *,
        close: bool,
    ) -> bool:
        reg = self.registries[account_id]
        cached = reg.get_idempotency(client_req_id) if client_req_id else None
        if cached is None:
            return False

        if cached.state == "waiting":
            rec = reg.orders_by_id.get(cached.order_id)
            if rec is not None and rec.order_status == _xtconst.ORDER_JUNK:
                self._send_order_junk_error(
                    conn, account_id, cached.order_id, client_req_id, rec.status_msg, close=close
                )
                return True
            if rec is not None and _is_order_reported(rec.order_status, rec.order_sysid):
                settled = _order_ack_payload(rec.order_id, rec.order_sysid, rec.order_status)
                self._record_idempotency_accepted(account_id, client_req_id, rec.order_id, settled)
                self._send_ok(conn, {**settled, "duplicated": True}, close=close)
                return True
            self._register_http_ack(
                conn, account_id, cached.order_id, client_req_id, max(wait_ms, 1000), close=close
            )
            return True

        if cached.state == "accepted" and cached.payload is not None:
            self._send_ok(conn, {**cached.payload, "duplicated": True}, close=close)
            return True

        err_code = cached.error_code or "ORDER_REJECTED"
        self._send_err(
            conn,
            200,
            err_code,
            cached.error_msg or "order rejected",
            close=close,
            data=_order_error_data(err_code, cached.order_id),
        )
        return True

    def _get_instrument_detail_fast(self, stock_code: str) -> dict[str, Any] | None:
        sources = (
            (self.active_ctx, "get_instrumentdetail"),
            (sys.modules.get("xtquant.xtdata"), "get_instrument_detail"),
        )
        for obj, attr in sources:
            fn = getattr(obj, attr, None)
            if callable(fn):
                with contextlib.suppress(Exception):
                    res = fn(stock_code)
                    if isinstance(res, dict) and res:
                        return res
        return None

    def _resolve_order_price(
        self,
        stock_code: str,
        order_type: int,
        price_type: int,
        price: float,
    ) -> tuple[float, float]:
        """预热市价行情并补齐沪/北市价单保护限价，返回 ``(effective_price, ref_price)``。"""
        if price_type == _xtconst.FIX_PRICE:
            return price, price

        tick_price = 0.0
        get_tick = getattr(self.active_ctx, "get_full_tick", None)
        if callable(get_tick):
            with contextlib.suppress(Exception):
                tick_map = get_tick([stock_code])
                if isinstance(tick_map, dict) and isinstance(tick_map.get(stock_code), dict):
                    tick_price = mapper.clean_float(tick_map[stock_code].get("lastPrice"))

        detail = self._get_instrument_detail_fast(stock_code)
        effective = price
        if (
            price <= 0.0
            and price_type in _SH_BJ_PROTECTION_PRICE_TYPES
            and stock_code.endswith((".SH", ".BJ"))
            and detail is not None
        ):
            stop_key = "UpStopPrice" if order_type == _xtconst.STOCK_BUY else "DownStopPrice"
            stop_price = mapper.clean_float(detail.get(stop_key))
            if stop_price > 0.0:
                effective = round(stop_price, 4)

        ref_price = effective if effective > 0.0 else tick_price
        if ref_price <= 0.0 and detail is not None:
            ref_price = mapper.clean_float(detail.get("PreClose"))
        return effective, ref_price

    def _check_order_risk(
        self,
        req: dict[str, Any],
        ref_price: float,
        now_mono: float,
    ) -> tuple[str, str] | None:
        cfg = self.config
        if cfg.read_only:
            return "READ_ONLY", "kernel is in read-only mode"
        if self.trading_paused:
            return "TRADING_PAUSED", "trading is paused by admin"

        stock_code: str = req["stock_code"]
        volume: int = req["order_volume"]
        if cfg.max_order_volume > 0 and volume > cfg.max_order_volume:
            return (
                "RISK_REJECTED",
                f"order_volume {volume} exceeds max_order_volume {cfg.max_order_volume}",
            )
        if cfg.max_order_value > 0.0:
            if ref_price <= 0.0:
                return (
                    "RISK_REJECTED",
                    f"unable to estimate order value for {stock_code} under max_order_value",
                )
            est_value = ref_price * volume
            if est_value > cfg.max_order_value:
                return (
                    "RISK_REJECTED",
                    f"estimated order value {est_value:.2f} exceeds "
                    f"max_order_value {cfg.max_order_value:.2f}",
                )
        if cfg.max_orders_per_minute > 0:
            recent = self._prune_order_minute_window(now_mono)
            if recent >= cfg.max_orders_per_minute:
                return (
                    "RISK_REJECTED",
                    f"order rate limit exceeded ({recent}/{cfg.max_orders_per_minute} per minute)",
                )
        if cfg.max_orders_per_day > 0 and self._orders_today_count >= cfg.max_orders_per_day:
            return (
                "RISK_REJECTED",
                f"daily order limit exceeded ({self._orders_today_count}/{cfg.max_orders_per_day})",
            )
        return None

    def _handle_order_post(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        req, err_code, err_msg = self._parse_order_request(body)
        if req is None:
            self._send_err(conn, 200, err_code or "INVALID_PARAM", err_msg or "", close=close)
            return

        account_id: str = req["account_id"]
        reg = self.registries[account_id]
        client_req_id: str = req["client_req_id"]
        wait_ms: int = req["wait_ms"]
        if self._handle_idempotent_order(conn, account_id, client_req_id, wait_ms, close=close):
            return

        if not self._ensure_recovered(account_id):
            self._send_err(
                conn,
                200,
                "ACCOUNT_NOT_READY",
                f"account {account_id} not ready or recovering "
                f"(status={self.account_statuses[account_id]})",
                close=close,
            )
            return

        if self._passorder_fn is None or self.active_ctx is None:
            self._send_err(
                conn, 200, "QMT_API_ERROR", "passorder or ContextInfo unavailable", close=close
            )
            return

        effective_price, ref_price = self._resolve_order_price(
            req["stock_code"],
            req["order_type"],
            req["price_type"],
            req["price"],
        )

        now_mono = self._mono_fn()
        if risk_err := self._check_order_risk(req, ref_price, now_mono):
            r_code, r_msg = risk_err
            self._risk_rejected_count += 1
            self.logger.warning(
                f"order blocked by guard account={account_id} code={r_code} "
                f"stock={req['stock_code']} vol={req['order_volume']} msg={r_msg}"
            )
            self._record_idempotency_rejected(account_id, client_req_id, -1, r_code, r_msg)
            self._send_err(conn, 200, r_code, r_msg, close=close)
            return

        rec = reg.allocate_order(
            account_id=account_id,
            stock_code=req["stock_code"],
            order_type=req["order_type"],
            order_volume=req["order_volume"],
            price_type=req["price_type"],
            price=effective_price,
            strategy_name=req["strategy_name"],
            order_remark=req["order_remark"],
            client_req_id=client_req_id,
            now_ts=self._now_fn(),
        )
        encoded_remark = mapper.encode_remark(rec.order_id, req["order_remark"])

        if client_req_id:
            reg.set_idempotency(
                client_req_id,
                IdempotencyEntry(order_id=rec.order_id, state="waiting"),
            )

        if wait_ms > 0:
            # 在调用 passorder 前登记等待项，兼容同步触发回调的仿真/宿主实现
            self._register_http_ack(
                conn, account_id, rec.order_id, client_req_id, wait_ms, close=close
            )

        t0 = time.perf_counter()
        try:
            ret = self._passorder_fn(
                req["order_type"],
                1101,
                account_id,
                req["stock_code"],
                req["price_type"],
                effective_price,
                req["order_volume"],
                req["strategy_name"],
                2,
                encoded_remark,
                self.active_ctx,
            )
        except Exception as exc:
            self.logger.error(
                f"passorder exception account={account_id} order_id={rec.order_id}: {exc}"
            )
            self._resolve_http_acks_error(account_id, rec.order_id, "QMT_API_ERROR", str(exc))
            reg.orders_by_id.pop(rec.order_id, None)
            if wait_ms == 0:
                self._send_err(conn, 200, "QMT_API_ERROR", str(exc), close=close)
            return

        self._orders_today_count += 1
        self._order_timestamps_mono.append(now_mono)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        price_note = (
            f"{effective_price} (raw={req['price']})"
            if effective_price != req["price"]
            else f"{effective_price}"
        )
        self.logger.info(
            f"order submitted account={account_id} id={rec.order_id} code={req['stock_code']} "
            f"type={req['order_type']} vol={req['order_volume']} "
            f"pt={req['price_type']} price={price_note} ret={ret} ms={elapsed_ms}"
        )

        if wait_ms > 0:
            return
        if rec.order_status == _xtconst.ORDER_JUNK:
            self._send_order_junk_error(
                conn, account_id, rec.order_id, client_req_id, rec.status_msg, close=close
            )
            return
        payload = _order_ack_payload(rec.order_id, rec.order_sysid, rec.order_status)
        self._record_idempotency_accepted(account_id, client_req_id, rec.order_id, payload)
        self._send_ok(conn, payload, close=close)

    def _handle_order_cancel(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        if self._reject_if_read_only(conn, close=close):
            return
        if (req := self._parse_json_or_error(conn, body, close=close)) is None:
            return

        account_id = str(req.get("account_id", "")).strip()
        if not self._validate_account_or_error(conn, account_id, close=close):
            return

        reg = self.registries[account_id]
        client_req_id = str(req.get("client_req_id", "")).strip()
        raw_order_id = req.get("order_id")
        order_sysid = str(req.get("order_sysid", "")).strip()
        order_id = -1
        if raw_order_id is not None and str(raw_order_id).strip():
            parsed_oid = _parse_int(raw_order_id)
            if parsed_oid is None:
                self._send_err(conn, 200, "INVALID_PARAM", "invalid order_id", close=close)
                return
            order_id = parsed_oid

        self._ensure_recovered(account_id)

        if not order_sysid and order_id > 0:
            order_sysid = reg.get_sysid(order_id)
        if order_id <= 0 and order_sysid:
            order_id = reg.get_order_id_by_sysid(order_sysid)

        rec = reg.orders_by_id.get(order_id) if order_id > 0 else None
        if rec is not None and rec.order_status in mapper.TERMINAL_ORDER_STATUSES:
            msg = f"order_id {order_id} already terminal (status={rec.order_status})"
            self._emit_cancel_error(
                account_id,
                order_id,
                mapper.market_from_stock_code(rec.stock_code),
                order_sysid or rec.order_sysid,
                msg,
                client_req_id=client_req_id,
            )
            self._send_err(conn, 200, "INVALID_PARAM", msg, close=close)
            return

        if not order_sysid:
            if order_id <= 0:
                self._send_err(
                    conn, 200, "INVALID_PARAM", "order_id or order_sysid required", close=close
                )
                return
            if rec is None:
                msg = f"order_id {order_id} not found"
                self._emit_cancel_error(
                    account_id, order_id, -1, "", msg, client_req_id=client_req_id
                )
                self._send_err(conn, 200, "INVALID_PARAM", msg, close=close)
                return
            reg.enqueue_pending_cancel(order_id, self._mono_fn(), client_req_id=client_req_id)
            self.logger.info(
                f"cancel queued (pending sysid) account={account_id} order_id={order_id}"
            )
            self._send_ok(
                conn,
                {"order_id": order_id, "order_sysid": "", "queued": True},
                close=close,
            )
            return

        market_int = mapper.parse_market(req.get("market"))
        if market_int < 0 and rec is not None:
            market_int = mapper.market_from_stock_code(rec.stock_code)

        ok, msg = self._invoke_cancel(
            account_id, order_id, market_int, order_sysid, client_req_id=client_req_id
        )
        if not ok:
            self._send_err(conn, 200, "QMT_API_ERROR", msg, close=close)
            return
        self._send_ok(
            conn,
            {"order_id": order_id, "order_sysid": order_sysid, "queued": False},
            close=close,
        )

    def _handle_admin_pause(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        if (req := self._parse_json_or_error(conn, body, allow_empty=True, close=close)) is None:
            return
        paused = bool(req.get("paused", True))
        self.trading_paused = paused
        self.logger.warning(f"admin trading_paused set to {paused}")
        self._send_ok(conn, {"trading_paused": self.trading_paused}, close=close)

    def _cancel_all_for_account(
        self, account_id: str, now_mono: float
    ) -> tuple[_AccountCancelSummary | None, str | None]:
        self._ensure_recovered(account_id)
        raw_orders, api_err = self._call_detail(account_id, "order")
        if api_err is not None:
            return None, api_err

        reg = self.registries[account_id]
        cancelable = reg.merge_orders_with_pending(raw_orders, cancelable_only=True)
        acct_cancelled: list[int] = []
        acct_queued: list[int] = []
        acct_failed: list[dict[str, Any]] = []
        for item in cancelable:
            oid = int(item["order_id"])
            sysid = str(item.get("order_sysid", "")).strip()
            market = mapper.market_from_stock_code(str(item.get("stock_code", "")))
            if sysid:
                ok, err_msg = self._invoke_cancel(account_id, oid, market, sysid)
                if ok:
                    acct_cancelled.append(oid)
                else:
                    acct_failed.append(
                        {
                            "account_id": account_id,
                            "order_id": oid,
                            "order_sysid": sysid,
                            "msg": err_msg,
                        }
                    )
            elif oid > 0 and oid in reg.orders_by_id:
                reg.enqueue_pending_cancel(oid, now_mono)
                acct_queued.append(oid)

        return {
            "total": len(cancelable),
            "cancelled": acct_cancelled,
            "queued": acct_queued,
            "failed": acct_failed,
        }, None

    def _handle_admin_cancel_all(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        if self._reject_if_read_only(conn, close=close):
            return
        if (req := self._parse_json_or_error(conn, body, allow_empty=True, close=close)) is None:
            return

        req_account = str(req.get("account_id", "")).strip()
        if req_account:
            if not self._validate_account_or_error(conn, req_account, close=close):
                return
            target_accounts = (req_account,)
        else:
            target_accounts = self.account_ids

        total = 0
        cancelled: list[int] = []
        queued: list[int] = []
        failed: list[dict[str, Any]] = []
        by_account: dict[str, _AccountCancelSummary] = {}
        now_mono = self._mono_fn()

        for aid in target_accounts:
            summary, api_err = self._cancel_all_for_account(aid, now_mono)
            if summary is None:
                if len(target_accounts) == 1:
                    self._send_err(conn, 200, "QMT_API_ERROR", api_err or "", close=close)
                    return
                err_item: dict[str, Any] = {
                    "account_id": aid,
                    "order_id": -1,
                    "order_sysid": "",
                    "msg": api_err or "",
                }
                summary = _AccountCancelSummary(total=0, cancelled=[], queued=[], failed=[err_item])
            total += summary["total"]
            cancelled.extend(summary["cancelled"])
            queued.extend(summary["queued"])
            failed.extend(summary["failed"])
            by_account[aid] = summary

        self.logger.warning(
            f"admin cancel_all executed accounts={list(target_accounts)} total={total} "
            f"cancelled={len(cancelled)} queued={len(queued)} failed={len(failed)}"
        )
        self._send_ok(
            conn,
            {
                "total": total,
                "cancelled": cancelled,
                "queued": queued,
                "failed": failed,
                "by_account": by_account,
            },
            close=close,
        )

    def _remember_cancel_req(
        self, account_id: str, order_id: int, order_sysid: str, client_req_id: str
    ) -> None:
        if not client_req_id:
            return
        if order_id > 0:
            _lru_put(
                self._cancel_req_by_order,
                (account_id, order_id),
                client_req_id,
                MAX_CANCEL_REQ_CACHE,
            )
        if order_sysid:
            _lru_put(
                self._cancel_req_by_sysid,
                (account_id, order_sysid),
                client_req_id,
                MAX_CANCEL_REQ_CACHE,
            )

    def _pop_cancel_req(self, account_id: str, order_id: int, order_sysid: str) -> str:
        cid = self._cancel_req_by_order.pop((account_id, order_id), "") if order_id > 0 else ""
        if order_sysid:
            cid2 = self._cancel_req_by_sysid.pop((account_id, order_sysid), "")
            cid = cid or cid2
        return cid

    def _invoke_cancel(
        self,
        account_id: str,
        order_id: int,
        market: int,
        order_sysid: str,
        *,
        client_req_id: str = "",
    ) -> tuple[bool, str]:
        def _fail(msg: str) -> tuple[bool, str]:
            self._emit_cancel_error(
                account_id, order_id, market, order_sysid, msg, client_req_id=client_req_id
            )
            return False, msg

        if self._cancel_fn is None or self.active_ctx is None:
            return _fail("cancel or ContextInfo unavailable")
        self._remember_cancel_req(account_id, order_id, order_sysid, client_req_id)
        t0 = time.perf_counter()
        try:
            ret = self._cancel_fn(order_sysid, account_id, "STOCK", self.active_ctx)
        except Exception as exc:
            self._pop_cancel_req(account_id, order_id, order_sysid)
            msg = f"cancel exception: {exc}"
            self.logger.error(
                f"cancel failed account={account_id} id={order_id} sysid={order_sysid}: {msg}"
            )
            return _fail(msg)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        if ret is False or (isinstance(ret, int) and not isinstance(ret, bool) and ret < 0):
            self._pop_cancel_req(account_id, order_id, order_sysid)
            msg = f"cancel returned {ret!r}"
            self.logger.warning(
                f"cancel rejected account={account_id} id={order_id} sysid={order_sysid}: {msg}"
            )
            return _fail(msg)
        self.logger.info(
            f"cancel sent account={account_id} id={order_id} sysid={order_sysid} "
            f"ret={ret!r} ms={elapsed_ms}"
        )
        return True, ""

    # ======================== 延迟 HTTP 回包 ========================

    def _resolve_http_acks_ok(
        self,
        account_id: str,
        order_id: int,
        payload: dict[str, Any],
    ) -> None:
        if (rec := self._get_order_record(account_id, order_id)) is not None:
            self._record_idempotency_accepted(account_id, rec.client_req_id, order_id, payload)
        waiters = self.pending_http_acks.pop((account_id, order_id), None)
        if not waiters:
            return
        for idx, waiter in enumerate(waiters):
            waiter.conn.waiting_order_key = None
            resp = {**payload, "duplicated": True} if idx > 0 else dict(payload)
            self._record_idempotency_accepted(account_id, waiter.client_req_id, order_id, payload)
            self._send_ok(waiter.conn, resp, close=waiter.close)

    def _resolve_http_acks_error(self, account_id: str, order_id: int, code: str, msg: str) -> None:
        if (rec := self._get_order_record(account_id, order_id)) is not None:
            self._record_idempotency_rejected(account_id, rec.client_req_id, order_id, code, msg)
        waiters = self.pending_http_acks.pop((account_id, order_id), None)
        if not waiters:
            return
        err_data = _order_error_data(code, order_id)
        for waiter in waiters:
            waiter.conn.waiting_order_key = None
            self._record_idempotency_rejected(account_id, waiter.client_req_id, order_id, code, msg)
            self._send_err(waiter.conn, 200, code, msg, close=waiter.close, data=err_data)

    # ======================== SSE 广播与维护 ========================

    def broadcast_sse(self, event_name: str, payload: dict[str, Any]) -> int:
        self.event_seq += 1
        event_id = f"{self.boot_id}-{self.event_seq}"
        acct_id = str(payload.get("account_id", "")).strip()
        frame = _format_sse_frame(event_name, payload, event_id=event_id)
        self.sse_buffer.append(
            _SseEvent(seq=self.event_seq, event_id=event_id, frame=frame, account_id=acct_id)
        )
        for conn in list(self.sse_conns):
            if conn.sse_account_ids and acct_id and acct_id not in conn.sse_account_ids:
                continue
            if len(conn.send_buf) > self.config.sse_max_send_buf:
                self.logger.warning(f"closing slow sse client {conn.addr[0]}:{conn.addr[1]}")
                self._close_conn(conn)
                continue
            self._enqueue(conn, frame)
        return self.event_seq

    def _emit_cancel_error(
        self,
        account_id: str,
        order_id: int,
        market: int,
        order_sysid: str,
        msg: str,
        *,
        client_req_id: str = "",
    ) -> None:
        self.broadcast_sse(
            "cancel_error",
            mapper.map_cancel_error(
                account_id=account_id,
                order_id=order_id,
                market=market,
                order_sysid=order_sysid,
                error_msg=msg,
                client_req_id=client_req_id,
            ),
        )

    def _check_day_rollover(self) -> None:
        now_dt = self._datetime_fn()
        today = now_dt.date()
        if today == self.trading_date:
            return
        self.logger.info(f"day rollover detected: {self.trading_date} -> {today}")
        self.trading_date = today
        for reg in self.registries.values():
            reg.reset_for_new_day(today, now_dt=now_dt)
        ts_ms = int(self._now_fn() * 1000)
        new_boot_id = f"{ts_ms}-{self.bound_port}"
        if new_boot_id == self.boot_id:
            new_boot_id = f"{ts_ms + 1}-{self.bound_port}"
        self.boot_id = new_boot_id
        self.event_seq = 0
        self.sse_buffer.clear()
        self._last_asset_sigs.clear()
        self._last_status_emitted.clear()
        self._last_position_sigs.clear()
        self._last_recovery_check_mono = 0.0
        self._orders_today_count = 0
        self._order_timestamps_mono.clear()
        self._risk_rejected_count = 0
        self._cancel_req_by_order.clear()
        self._cancel_req_by_sysid.clear()
        for aid, order_id in list(self.pending_http_acks):
            self._resolve_http_acks_error(
                aid, order_id, "BOOT_ID_MISMATCH", "trading day rolled over"
            )
        # 断开旧 SSE 连接，促使客户端带新 boot_id 重连并自动重置本地基线
        for conn in list(self.sse_conns):
            self._close_conn(conn)

    def _expire_http_acks(self, now_mono: float) -> None:
        for order_key, waiters in list(self.pending_http_acks.items()):
            account_id, order_id = order_key
            still_waiting: list[_PendingHttpAck] = []
            for waiter in waiters:
                if now_mono < waiter.deadline_mono:
                    still_waiting.append(waiter)
                    continue
                waiter.conn.waiting_order_key = None
                rec = self._get_order_record(account_id, order_id)
                if rec is not None and rec.order_status == _xtconst.ORDER_JUNK:
                    self._send_order_junk_error(
                        waiter.conn,
                        account_id,
                        order_id,
                        waiter.client_req_id,
                        rec.status_msg,
                        close=waiter.close,
                    )
                else:
                    payload = _order_ack_payload(
                        order_id,
                        rec.order_sysid if rec else "",
                        rec.order_status if rec else _xtconst.ORDER_WAIT_REPORTING,
                        wait_timeout=True,
                    )
                    self._record_idempotency_accepted(
                        account_id, waiter.client_req_id, order_id, payload
                    )
                    self._send_ok(waiter.conn, payload, close=waiter.close)
            if still_waiting:
                self.pending_http_acks[order_key] = still_waiting
            else:
                self.pending_http_acks.pop(order_key, None)

    def _maintain_connections(self, now_mono: float) -> None:
        for conn in list(self.conns.values()):
            if conn.mode in ("sse", "data_sse", "native_sse"):
                if now_mono - conn.last_ping >= self.config.sse_heartbeat_sec:
                    conn.last_ping = now_mono
                    self._enqueue(conn, f": ping {int(self._now_fn())}\n\n".encode("ascii"))
            elif conn.mode in ("reject", "reject_drain"):
                if now_mono - conn.last_active >= 0.05:
                    self._close_conn(conn)
            elif (
                conn.waiting_order_key is None
                and conn.waiting_data_req_id is None
                and now_mono - conn.last_active >= self.config.http_idle_timeout
            ):
                self._close_conn(conn)

    def _reap_stale_data_clients(self, now_mono: float) -> None:
        grace = self.config.data_sub_grace_sec
        for cid, disconnected_at in list(self._data_client_disconnected_at.items()):
            if cid in self.data_sse_conns:
                self._data_client_disconnected_at.pop(cid, None)
                continue
            if now_mono - disconnected_at >= grace and self.data_service.cleanup_client(cid):
                self._data_client_disconnected_at.pop(cid, None)

    def _maintenance(self, now_mono: float) -> None:
        if (
            self._trader_callbacks_active
            and not self.ready
            and now_mono - self._last_recovery_check_mono >= RECOVERY_CHECK_INTERVAL
        ):
            self._last_recovery_check_mono = now_mono
            self._ensure_all_recovered()

        self._expire_http_acks(now_mono)

        for reg in self.registries.values():
            for pc in reg.expire_pending_cancels(now_mono):
                msg = (
                    f"pending cancel timed out waiting for order_sysid "
                    f"(account={pc.account_id}, order_id={pc.order_id})"
                )
                self.logger.warning(msg)
                self._emit_cancel_error(
                    pc.account_id,
                    pc.order_id,
                    pc.market,
                    "",
                    msg,
                    client_req_id=pc.client_req_id,
                )

        self._reap_stale_data_clients(now_mono)
        self._maintain_connections(now_mono)

    # ======================== 大 QMT 原生回调入口 ========================

    def _resolve_callback_account(self, raw_account_id: str) -> str | None:
        cleaned = raw_account_id.strip()
        if cleaned:
            return cleaned if cleaned in self._account_id_set else None
        if len(self.account_ids) == 1:
            return self.account_ids[0]
        return None

    def _resolve_obj_account(self, obj: Any) -> str | None:
        return self._resolve_callback_account(
            mapper.clean_str(mapper.safe_getattr(obj, "m_strAccountID"))
        )

    def on_after_init(self, ctx: Any) -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.dispatch_after_init(ctx)

    def on_handlebar(self, ctx: Any) -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.dispatch_handlebar(ctx)

    def on_account_callback(self, ctx: Any, account_info: Any) -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.dispatch_callback("account_callback", ctx, account_info)
        if not self._trader_callbacks_active:
            return
        try:
            acct_id = self._resolve_obj_account(account_info)
            if acct_id is None:
                return
            self._last_callback_ts["account"] = self._now_fn()

            status_info = mapper.map_account_status(account_info)
            if not status_info["account_id"]:
                status_info["account_id"] = acct_id
            status_val = status_info["status"]
            self.account_statuses[acct_id] = status_val
            if status_val == _xtconst.ACCOUNT_STATUS_INVALID:
                raw_status = mapper.clean_str(mapper.safe_getattr(account_info, "m_strStatus"))
                if raw_status:
                    self.logger.warning(
                        f"unrecognized account status account={acct_id}: {raw_status!r}"
                    )

            if status_val == _xtconst.ACCOUNT_STATUS_OK:
                self._ensure_recovered(acct_id)

            if self._last_status_emitted.get(acct_id) != status_val:
                self._last_status_emitted[acct_id] = status_val
                self.broadcast_sse("account_status", status_info)

            asset = mapper.map_asset(account_info)
            if not asset["account_id"]:
                asset["account_id"] = acct_id
            sig = tuple(asset[k] for k in _ASSET_SIG_KEYS)
            if sig != self._last_asset_sigs.get(acct_id):
                self._last_asset_sigs[acct_id] = sig
                self.broadcast_sse("stock_asset", asset)
        except Exception as exc:
            self.logger.error(f"on_account_callback error: {exc}")

    def on_order_callback(self, ctx: Any, order_info: Any) -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.dispatch_callback("order_callback", ctx, order_info)
        if not self._trader_callbacks_active:
            return
        try:
            acct_id = self._resolve_obj_account(order_info)
            if acct_id is None:
                return
            self._last_callback_ts["order"] = self._now_fn()

            reg = self.registries[acct_id]
            mapped = reg.map_and_record_order(order_info)
            if mapped is None:
                return
            if not mapped["account_id"]:
                mapped["account_id"] = acct_id

            order_id: int = mapped["order_id"]
            order_sysid: str = mapped["order_sysid"]
            order_status: int = mapped["order_status"]

            # 处理提前撤单队列（避免对终态废单的合成 xt... sysid 发起无效 cancel）
            if order_status in mapper.TERMINAL_ORDER_STATUSES:
                if (pc := reg.pop_pending_cancel(order_id)) is not None:
                    self._emit_cancel_error(
                        pc.account_id,
                        order_id,
                        pc.market,
                        order_sysid,
                        f"order reached terminal status {order_status} before cancel",
                        client_req_id=pc.client_req_id,
                    )
            elif order_sysid and (pc := reg.pop_pending_cancel(order_id)) is not None:
                self._invoke_cancel(
                    pc.account_id,
                    order_id,
                    pc.market,
                    order_sysid,
                    client_req_id=pc.client_req_id,
                )

            # 唤醒延迟 HTTP 回包并同步推进幂等状态（含客户端已断连场景）
            rec = reg.orders_by_id.get(order_id)
            cached_idem = (
                reg.get_idempotency(rec.client_req_id)
                if rec is not None and rec.client_req_id
                else None
            )
            order_key = (acct_id, order_id)
            needs_ack_resolution = order_key in self.pending_http_acks or (
                cached_idem is not None and cached_idem.state == "waiting"
            )
            if needs_ack_resolution:
                if order_status == _xtconst.ORDER_JUNK:
                    self._resolve_http_acks_error(
                        acct_id,
                        order_id,
                        "ORDER_REJECTED",
                        mapped["status_msg"] or "order rejected (ORDER_JUNK)",
                    )
                elif _is_order_reported(order_status, order_sysid):
                    self._resolve_http_acks_ok(
                        acct_id,
                        order_id,
                        _order_ack_payload(order_id, order_sysid, order_status),
                    )

            self.broadcast_sse("stock_order", _with_client_req_id(mapped, rec))
        except Exception as exc:
            self.logger.error(f"on_order_callback error: {exc}")

    def on_deal_callback(self, ctx: Any, deal_info: Any) -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.dispatch_callback("deal_callback", ctx, deal_info)
        if not self._trader_callbacks_active:
            return
        try:
            acct_id = self._resolve_obj_account(deal_info)
            if acct_id is None:
                return
            self._last_callback_ts["deal"] = self._now_fn()
            reg = self.registries[acct_id]
            mapped = reg.map_trade(deal_info)
            if not mapped["account_id"]:
                mapped["account_id"] = acct_id
            oid = mapped["order_id"]
            rec = reg.orders_by_id.get(oid) if oid > 0 else None
            self.broadcast_sse("stock_trade", _with_client_req_id(mapped, rec))
        except Exception as exc:
            self.logger.error(f"on_deal_callback error: {exc}")

    def on_position_callback(self, ctx: Any, position_info: Any) -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.dispatch_callback("position_callback", ctx, position_info)
        if not self._trader_callbacks_active:
            return
        try:
            acct_id = self._resolve_obj_account(position_info)
            if acct_id is None:
                return
            self._last_callback_ts["position"] = self._now_fn()
            mapped = mapper.map_position(position_info)
            if not mapped["account_id"]:
                mapped["account_id"] = acct_id
            code = mapped["stock_code"]
            sig = tuple(mapped[k] for k in _POSITION_SIG_KEYS)
            pos_key = (acct_id, code)
            if self._last_position_sigs.get(pos_key) != sig:
                self._last_position_sigs[pos_key] = sig
                self.broadcast_sse("stock_position", mapped)
        except Exception as exc:
            self.logger.error(f"on_position_callback error: {exc}")

    def on_order_error_callback(self, ctx: Any, pass_order_info: Any, msg: str = "") -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.dispatch_callback("orderError_callback", ctx, pass_order_info, msg)
        if not self._trader_callbacks_active:
            return
        try:
            raw_acct_id, parsed_id, remark, stock_code = mapper.extract_order_error_identity(
                pass_order_info
            )
            acct_id = self._resolve_callback_account(raw_acct_id)
            if acct_id is None:
                return
            self._last_callback_ts["order_error"] = self._now_fn()

            reg = self.registries[acct_id]
            order_id = parsed_id if parsed_id is not None else -1
            rec = reg.orders_by_id.get(order_id) if order_id > 0 else None
            strategy_name = rec.strategy_name if rec is not None else ""
            orig_remark = rec.order_remark if rec is not None else remark
            err_msg = str(msg)

            if rec is not None:
                rec.order_status = _xtconst.ORDER_JUNK
                rec.status_msg = err_msg
                rec.reported = True

            self.logger.warning(
                f"orderError account={acct_id} id={order_id} code={stock_code} msg={err_msg}"
            )

            order_key = (acct_id, order_id)
            if order_id > 0 and (
                order_key in self.pending_http_acks or (rec is not None and bool(rec.client_req_id))
            ):
                self._resolve_http_acks_error(acct_id, order_id, "ORDER_REJECTED", err_msg)

            if order_id > 0 and (pc := reg.pop_pending_cancel(order_id)) is not None:
                self._emit_cancel_error(
                    pc.account_id,
                    order_id,
                    pc.market,
                    "",
                    f"order rejected: {err_msg}",
                    client_req_id=pc.client_req_id,
                )

            err_payload = mapper.map_order_error(
                account_id=acct_id,
                order_id=order_id,
                error_msg=err_msg,
                strategy_name=strategy_name,
                order_remark=orig_remark,
                client_req_id=rec.client_req_id if rec is not None else "",
            )
            self.broadcast_sse("order_error", err_payload)
        except Exception as exc:
            self.logger.error(f"on_order_error_callback error: {exc}")

    def _find_account_for_cancel_error(
        self,
        raw_acct_id: str,
        parsed_id: int | None,
        order_sysid: str,
    ) -> str | None:
        if raw_acct_id.strip():
            return self._resolve_callback_account(raw_acct_id)
        if len(self.account_ids) == 1:
            return self.account_ids[0]
        if order_sysid:
            sysid_matches = [
                aid
                for aid, reg in self.registries.items()
                if reg.get_order_id_by_sysid(order_sysid) > 0
            ]
            handled, acct = _disambiguate_matches(
                sysid_matches, lambda aid: (aid, order_sysid) in self._cancel_req_by_sysid
            )
            if handled:
                return acct
        if parsed_id is not None and parsed_id > 0:
            id_matches = [
                aid for aid, reg in self.registries.items() if parsed_id in reg.orders_by_id
            ]
            handled, acct = _disambiguate_matches(
                id_matches, lambda aid: (aid, parsed_id) in self._cancel_req_by_order
            )
            if handled:
                return acct
        return None

    def on_cancel_error_callback(self, ctx: Any, cancel_info: Any, msg: str = "") -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        if self.native_runner is not None:
            self.native_runner.dispatch_callback("cancelError_callback", ctx, cancel_info, msg)
        if not self._trader_callbacks_active:
            return
        try:
            raw_acct_id, parsed_id, order_sysid, market = mapper.extract_cancel_error_identity(
                cancel_info
            )
            acct_id = self._find_account_for_cancel_error(raw_acct_id, parsed_id, order_sysid)
            if acct_id is None:
                return
            self._last_callback_ts["cancel_error"] = self._now_fn()

            reg = self.registries[acct_id]
            order_id = parsed_id if parsed_id is not None else -1
            if order_id <= 0 and order_sysid:
                order_id = reg.get_order_id_by_sysid(order_sysid)
            rec = reg.orders_by_id.get(order_id) if order_id > 0 else None
            if not order_sysid and rec is not None:
                order_sysid = rec.order_sysid
            if market < 0 and rec is not None:
                market = mapper.market_from_stock_code(rec.stock_code)

            err_msg = str(msg) or "cancel rejected"
            client_req_id = self._pop_cancel_req(acct_id, order_id, order_sysid)
            self.logger.warning(
                f"cancelError account={acct_id} id={order_id} sysid={order_sysid} msg={err_msg}"
            )
            self._emit_cancel_error(
                acct_id,
                order_id,
                market,
                order_sysid,
                err_msg,
                client_req_id=client_req_id,
            )
        except Exception as exc:
            self.logger.error(f"on_cancel_error_callback error: {exc}")

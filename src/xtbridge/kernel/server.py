"""纯主线程 ``selectors`` 非阻塞 HTTP/1.1 + SSE 交易内核引擎。"""

from __future__ import annotations

import collections
import contextlib
import datetime
import hmac
import selectors
import socket
import time
import traceback
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from .. import __version__
from .. import xtconstant as _xtconst
from ._http import (
    DEFAULT_ALLOWED_IPS,
    LOOPBACK_HOSTS,
    SSE_HEADERS,
    build_json_response,
    build_raw_response,
    compute_replay,
    create_listen_socket,
    extract_host_name,
    format_sse_frame,
    normalize_account_ids,
    normalize_allowed_ips,
    parse_json_object,
    resolve_ip_policy,
)
from ._trader import _TraderMixin
from .audit import AuditLogger
from .data_service import DEFAULT_DATA_QUEUE_SIZE, DataResult, DataTask, XtDataService
from .native_runner import DEFAULT_LOG_BUFFER_SIZE, NativeRunner
from .registry import OrderRegistry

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
RECOVERY_CHECK_INTERVAL = 0.5

type ConnMode = Literal["http", "sse", "data_sse", "native_sse", "reject", "reject_drain"]
type QueryParams = dict[str, list[str]]
type Headers = dict[str, str]
type OrderKey = tuple[str, int]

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

_normalize_account_ids = normalize_account_ids
_normalize_allowed_ips = normalize_allowed_ips


@dataclass(frozen=True)
class KernelConfig:
    """内核运行时配置。"""

    account_ids: tuple[str, ...] = ()
    port: int = 18766
    token: str = ""
    allowed_ips: frozenset[str] = DEFAULT_ALLOWED_IPS
    read_only: bool = False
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


def _is_conn_open(conn: _Conn) -> bool:
    try:
        return conn.sock.fileno() != -1
    except OSError:
        return False


class KernelServer(_TraderMixin):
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
        self.account_ids: tuple[str, ...] = normalize_account_ids(config.account_ids)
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

        self.bind_host, self.effective_allowed_ips, self.allow_all_ips = resolve_ip_policy(
            config.allowed_ips
        )
        self.insecure_open: bool = self.allow_all_ips and not config.token
        self.native_active: bool = False
        self._native_ignored_accounts_logged: bool = False
        self.native_sse_conns: set[_Conn] = set()
        self.trading_paused: bool = False
        self._last_callback_ts: dict[str, float] = {}
        self._cancel_req_by_order: collections.OrderedDict[OrderKey, str] = (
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
        self._last_asset_sigs: dict[str, tuple[Any, ...]] = {}
        self._last_status_emitted: dict[str, int] = {}
        self._last_position_sigs: dict[tuple[str, str], tuple[Any, ...]] = {}
        self._last_recovery_check_mono: float = 0.0
        self.trader_active: bool = False
        self._data_used: bool = False
        self._shared_warned: bool = False

        self.registries: dict[str, OrderRegistry] = {
            aid: OrderRegistry(pending_cancel_timeout=config.pending_cancel_timeout, now_dt=now_dt)
            for aid in self.account_ids
        }

        self.event_seq = 0
        self.sse_buffer: collections.deque[_SseEvent] = collections.deque(
            maxlen=config.sse_buffer_size
        )
        self.pending_http_acks: dict[OrderKey, list[_PendingHttpAck]] = {}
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

        self.selector, self.listen_sock = self._init_listener_socket()
        self.boot_id = f"{int(self._now_fn() * 1000)}-{self.bound_port}"
        self.native_runner: NativeRunner = NativeRunner(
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
        self._log_startup_notices()

    def _init_listener_socket(self) -> tuple[selectors.BaseSelector, socket.socket]:
        selector = selectors.DefaultSelector()
        try:
            listen_sock, _ = create_listen_socket(
                self.bind_host, self.config.port, backlog=64, blocking=False
            )
            try:
                selector.register(listen_sock, selectors.EVENT_READ, data=None)
            except Exception:
                with contextlib.suppress(OSError):
                    listen_sock.close()
                raise
            return selector, listen_sock
        except Exception:
            with contextlib.suppress(Exception):
                selector.close()
            raise

    def _log_startup_notices(self) -> None:
        if self.insecure_open:
            self.logger.warning(
                f"security warning: ALLOWED_IPS 包含 0.0.0.0 且未配置 API_TOKEN，"
                f"任意网络主机均可免鉴权访问本内核 ({self.bind_host}:{self.bound_port})，"
                "跨机实盘强烈建议配置 API_TOKEN 或限定 ALLOWED_IPS。"
            )
        if self.config.read_only:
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
        self.native_runner.set_context(ctx)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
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
        self._enqueue(conn, build_json_response(403, payload, close=True))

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
        if conn.mode != "http":
            return

        conn.recv_buf.extend(chunk)
        max_buf_body = max(self.config.max_body_bytes, self.config.native_max_body_bytes)
        if len(conn.recv_buf) > max_buf_body + MAX_HEADER_BYTES:
            self._send_err(conn, 413, "BODY_TOO_LARGE", "request body exceeds limit", close=True)
            return

        self._process_http_requests(conn)

    def _parse_http_head(
        self, conn: _Conn, header_end: int
    ) -> tuple[str, str, str, Headers, int] | None:
        lines = conn.recv_buf[:header_end].decode("iso-8859-1").split("\r\n")
        req_parts = lines[0].split(" ")
        if len(req_parts) != 3:
            self._send_err(conn, 400, "INVALID_PARAM", "malformed request line", close=True)
            return None

        method, target, http_ver = req_parts[0].upper(), req_parts[1], req_parts[2].upper()
        headers: Headers = {}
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
                return None
            if content_length < 0 or content_length > body_limit:
                self._send_err(
                    conn, 413, "BODY_TOO_LARGE", "request body exceeds limit", close=True
                )
                return None
        return method, target, http_ver, headers, content_length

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

            parsed_head = self._parse_http_head(conn, header_end)
            if parsed_head is None:
                return
            method, target, http_ver, headers, content_length = parsed_head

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
        self._enqueue(conn, build_json_response(http_status, payload, close=close))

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
        req, parse_err = parse_json_object(body, allow_empty=allow_empty)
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

    # ======================== 鉴权与路由 ========================

    def _is_token_valid(self, headers: Headers) -> bool:
        if not self.config.token:
            return True
        provided = headers.get("x-bridge-token", "")
        return bool(provided) and hmac.compare_digest(provided, self.config.token)

    def _check_version(self, headers: Headers) -> bool:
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

    def _check_host_and_origin(self, headers: Headers) -> tuple[str, str] | None:
        if headers.get("origin", "").strip():
            return "FORBIDDEN_ORIGIN", "browser cross-origin requests are forbidden"
        raw_host = headers.get("host", "")
        if raw_host:
            hostname = extract_host_name(raw_host)
            if hostname is None:
                return "FORBIDDEN_HOST", f"invalid Host header: {raw_host!r}"
            if self.bind_host == "127.0.0.1" and hostname not in LOOPBACK_HOSTS:
                return "FORBIDDEN_HOST", f"Host header {raw_host!r} is not allowed on loopback"
        return None

    def _dispatch_trader(
        self,
        conn: _Conn,
        method: str,
        path: str,
        qs: QueryParams,
        headers: Headers,
        body: bytes,
        *,
        close: bool,
    ) -> None:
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

    def _dispatch(
        self,
        conn: _Conn,
        method: str,
        target: str,
        headers: Headers,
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
        self._dispatch_trader(conn, method, path, qs, headers, body, close=close)

    # ======================== 远程 xtdata 路由与回包 ========================

    def _dispatch_data(
        self,
        conn: _Conn,
        method: str,
        path: str,
        qs: QueryParams,
        headers: Headers,
        body: bytes,
        *,
        close: bool,
    ) -> None:
        self._mark_data_used()
        accept_gzip = "gzip" in headers.get("accept-encoding", "").lower()

        match (method, path):
            case ("GET", "/v1/data/events"):
                self._handle_data_sse(conn, qs)
                return
            case ("GET", "/v1/data/sector/list"):
                action, params = "sector_list", {}
            case ("POST", _) if (mapped_action := _DATA_POST_ACTIONS.get(path)) is not None:
                req = self._parse_json_or_error(conn, body, allow_empty=True, close=close)
                if req is None:
                    return
                action, params = mapped_action, req
            case _:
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

    def _handle_data_sse(self, conn: _Conn, qs: QueryParams) -> None:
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
        self._enqueue(conn, SSE_HEADERS + format_sse_frame("hello", hello_payload))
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
        raw_resp = build_raw_response(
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
            self._enqueue(conn, format_sse_frame(kind, {"sub_id": sub_id, "data": data}))

    # ======================== SSE 广播、原生热重载路由与维护 ========================

    def _broadcast_to_conns(
        self,
        conns: set[_Conn],
        frame: bytes,
        *,
        max_buf: int,
        label: str,
        predicate: Callable[[_Conn], bool] | None = None,
    ) -> None:
        for conn in list(conns):
            if predicate is not None and not predicate(conn):
                continue
            if len(conn.send_buf) > max_buf:
                self.logger.warning(f"closing slow {label} client {conn.addr[0]}:{conn.addr[1]}")
                self._close_conn(conn)
                continue
            self._enqueue(conn, frame)

    def broadcast_sse(self, event_name: str, payload: dict[str, Any]) -> int:
        self.event_seq += 1
        event_id = f"{self.boot_id}-{self.event_seq}"
        acct_id = str(payload.get("account_id", "")).strip()
        frame = format_sse_frame(event_name, payload, event_id=event_id)
        self.sse_buffer.append(
            _SseEvent(seq=self.event_seq, event_id=event_id, frame=frame, account_id=acct_id)
        )
        self._broadcast_to_conns(
            self.sse_conns,
            frame,
            max_buf=self.config.sse_max_send_buf,
            label="sse",
            predicate=(
                lambda conn: (
                    not (conn.sse_account_ids and acct_id and acct_id not in conn.sse_account_ids)
                )
            ),
        )
        return self.event_seq

    def _broadcast_native_sse(self, item: dict[str, Any]) -> None:
        event_name = str(item.get("event", "log"))
        event_id = str(item.get("event_id", ""))
        payload = item.get("payload")
        if not isinstance(payload, dict):
            return
        frame = format_sse_frame(event_name, payload, event_id=event_id)
        self._broadcast_to_conns(
            self.native_sse_conns,
            frame,
            max_buf=NATIVE_SSE_MAX_SEND_BUF_BYTES,
            label="native sse",
        )

    def _dispatch_native(
        self,
        conn: _Conn,
        method: str,
        path: str,
        headers: Headers,
        body: bytes,
        *,
        close: bool,
    ) -> None:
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
        if (req := self._parse_json_or_error(conn, body, allow_empty=True, close=close)) is None:
            return
        mode = str(req.get("mode", "pdb")).strip().lower() or "pdb"
        raw_bps = req.get("breakpoints")
        bps = list(raw_bps) if isinstance(raw_bps, list) else []
        try:
            info = self.native_runner.start_debug(
                mode=mode,
                breakpoints=bps,
                timeout=float(req.get("timeout", 60.0)),
                port=int(req.get("port", 0)),
            )
        except (ValueError, OSError) as exc:
            self._send_err(conn, 200, "NATIVE_DEBUG_ERROR", str(exc), close=close)
            return
        self._send_ok(conn, info, close=close)

    def _handle_native_debug_breakpoints(self, conn: _Conn, body: bytes, *, close: bool) -> None:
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

    def _handle_native_logs_sse(self, conn: _Conn, headers: Headers) -> None:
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
            SSE_HEADERS,
            format_sse_frame("hello", hello_payload),
            *(format_sse_frame("log", rec.payload, event_id=rec.event_id) for rec in replay),
        ]
        self._enqueue(conn, b"".join(chunks))
        self.logger.info(
            f"native sse connected addr={conn.addr[0]}:{conn.addr[1]} "
            f"gap={gap} replayed={len(replay)} total={len(self.native_sse_conns)}"
        )

    def _handle_native_deploy(self, conn: _Conn, body: bytes, *, close: bool) -> None:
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
            result = self.native_runner.deploy(raw_files, entry=entry, mode=mode, run_init=run_init)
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

    # ======================== 健康检查与交易 SSE ========================

    def _handle_ping(self, conn: _Conn, headers: Headers, *, close: bool) -> None:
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

    def _handle_health(self, conn: _Conn, *, close: bool) -> None:
        now_mono = self._mono_fn()
        trader_info: dict[str, Any] | None = None
        if self.has_trader:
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
            "native": {
                **self.native_runner.status(),
                "log_sse_clients": len(self.native_sse_conns),
            },
        }
        self._send_ok(conn, data, close=close)

    def _compute_sse_replay(
        self,
        last_event_id: str,
        account_filter: frozenset[str],
    ) -> tuple[bool, list[_SseEvent]]:
        return compute_replay(
            last_event_id,
            boot_id=self.boot_id,
            sep="-",
            cur_seq=self.event_seq,
            buffer=self.sse_buffer,
            seq_of=lambda ev: ev.seq,
            predicate=(
                (lambda ev: not ev.account_id or ev.account_id in account_filter)
                if account_filter
                else None
            ),
        )

    def _parse_sse_account_filter(
        self, qs: QueryParams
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

    def _handle_sse(self, conn: _Conn, qs: QueryParams, headers: Headers) -> None:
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
            SSE_HEADERS,
            format_sse_frame("hello", hello_payload),
            *(ev.frame for ev in replay),
        ]
        self._enqueue(conn, b"".join(chunks))
        self.logger.info(
            f"sse connected addr={conn.addr[0]}:{conn.addr[1]} accounts={subscribed_ids} "
            f"gap={gap} replayed={len(replay)} total={len(self.sse_conns)}"
        )

    # ======================== 周期维护与非交易生命周期入口 ========================

    def _maintain_connections(self, now_mono: float) -> None:
        for conn in list(self.conns.values()):
            match conn.mode:
                case "sse" | "data_sse" | "native_sse":
                    if now_mono - conn.last_ping >= self.config.sse_heartbeat_sec:
                        conn.last_ping = now_mono
                        self._enqueue(conn, f": ping {int(self._now_fn())}\n\n".encode("ascii"))
                case "reject" | "reject_drain":
                    if now_mono - conn.last_active >= 0.05:
                        self._close_conn(conn)
                case "http":
                    if (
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

    def on_after_init(self, ctx: Any) -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        self.native_runner.dispatch_after_init(ctx)

    def on_handlebar(self, ctx: Any) -> None:
        if self.closed:
            return
        self.active_ctx = ctx
        self.native_runner.dispatch_handlebar(ctx)

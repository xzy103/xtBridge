"""SSE 后台消费线程、心跳超时检测、断线重连与 ``gap=true`` 自动对账补发。"""

from __future__ import annotations

import contextlib
import datetime
import http.client
import json
import logging
import socket
import threading
import urllib.parse
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import Any

from . import __version__
from . import xtconstant as _xtconst
from ._common import normalize_account_ids
from .client import BridgeError, BridgeHttpClient, open_nodelay_connection
from .xttype import (
    XtAccountStatus,
    XtAsset,
    XtCancelError,
    XtOrder,
    XtOrderError,
    XtPosition,
    XtTrade,
)

logger = logging.getLogger("xtbridge.sse")

DEFAULT_SSE_READ_TIMEOUT = 25.0
DEFAULT_RECONNECT_DELAYS: tuple[float, ...] = (0.5, 1.0, 2.0, 5.0)
RECONCILE_RETRY_DELAY = 0.2
RECONCILE_MAX_ATTEMPTS = 15

type OrderStateSig = tuple[int, int, str, str]


@dataclass(frozen=True, slots=True)
class SseFrame:
    """解析后的单条 SSE 事件帧。"""

    event: str
    data: str
    event_id: str | None = None


def build_sse_headers(token: str = "", *, last_event_id: str | None = None) -> dict[str, str]:
    """构造标准 SSE 订阅请求头。"""
    headers = {
        "Accept": "text/event-stream",
        "Cache-Control": "no-cache",
        "X-Bridge-Version": __version__,
    }
    if token:
        headers["X-Bridge-Token"] = token
    if last_event_id:
        headers["Last-Event-ID"] = last_event_id
    return headers


def iter_sse_frames(
    resp: http.client.HTTPResponse,
    stop_event: threading.Event,
) -> Iterator[SseFrame]:
    """按 SSE 规范逐行读取响应流并产出完整事件帧。"""
    event_id: str | None = None
    event_name = "message"
    data_lines: list[str] = []

    while not stop_event.is_set():
        raw_line = resp.readline()
        if not raw_line:
            break
        line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
        if not line:
            if data_lines:
                yield SseFrame(event=event_name, data="\n".join(data_lines), event_id=event_id)
            event_id = None
            event_name = "message"
            data_lines = []
            continue
        if line.startswith(":"):
            continue
        field, sep, value = line.partition(":")
        if sep and value.startswith(" "):
            value = value[1:]
        match field:
            case "id":
                event_id = value
            case "event":
                event_name = value
            case "data":
                data_lines.append(value)


class SseStreamConnection:
    """线程安全的单连接 SSE HTTP 传输封装，供交易、行情与 Native 日志流共用。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._conn: http.client.HTTPConnection | None = None
        self._sock: socket.socket | None = None
        self._resp: http.client.HTTPResponse | None = None

    def abort(self) -> None:
        """强制关闭当前活跃套接字与 HTTP 响应以解除阻塞读。"""
        with self._lock:
            conn, sock, resp = self._conn, self._sock, self._resp
            self._conn = self._sock = self._resp = None
        if sock is None and conn is not None:
            sock = conn.sock
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                sock.close()
        for resource in (resp, conn):
            if resource is not None:
                with contextlib.suppress(OSError):
                    resource.close()

    def stream(
        self,
        *,
        scheme: str,
        host: str,
        port: int,
        target: str,
        headers: dict[str, str],
        read_timeout: float,
        stop_event: threading.Event,
        reject_label: str = "sse",
        require_event_stream: bool = False,
    ) -> Iterator[SseFrame]:
        """建立一次 SSE 连接并逐帧迭代，退出时自动清理底层资源。"""
        conn = open_nodelay_connection(scheme, host, port, read_timeout)
        with self._lock:
            if stop_event.is_set():
                conn.close()
                return
            self._conn = conn
        try:
            conn.request("GET", target, headers=headers)
            with self._lock:
                if self._conn is conn:
                    self._sock = conn.sock
            resp = conn.getresponse()
            with self._lock:
                if self._conn is conn:
                    self._resp = resp
            if resp.status != 200:
                body = resp.read().decode("utf-8", errors="replace")
                raise BridgeError(
                    f"HTTP_{resp.status}",
                    f"{reject_label} rejected (status={resp.status}): {body[:200]}",
                    status=resp.status,
                )
            if require_event_stream:
                ctype = (resp.getheader("Content-Type") or "").lower()
                if "text/event-stream" not in ctype:
                    raise BridgeError("BAD_RESPONSE", f"{reject_label} content-type={ctype!r}")
            yield from iter_sse_frames(resp, stop_event)
        finally:
            self.abort()


_SIMPLE_EVENT_MODELS: dict[str, type[Any]] = {
    "stock_asset": XtAsset,
    "stock_position": XtPosition,
}
_ERROR_EVENT_MODELS: dict[str, type[Any]] = {
    "order_error": XtOrderError,
    "cancel_error": XtCancelError,
}


def _order_sig(item: dict[str, Any]) -> OrderStateSig:
    return (
        int(item.get("order_status", -1)),
        int(item.get("traded_volume", 0)),
        str(item.get("order_sysid", "")),
        str(item.get("status_msg", "")),
    )


def _is_account_ready(
    payload: dict[str, Any],
    account_id: str,
    *,
    missing_uses_global: bool = False,
) -> bool:
    ready_map = payload.get("accounts_ready")
    fallback = bool(payload.get("ready", False))
    if not isinstance(ready_map, dict):
        return fallback
    return bool(ready_map.get(account_id, fallback if missing_uses_global else False))


def _partition_ready_accounts(
    targets: tuple[str, ...],
    payload: dict[str, Any],
    *,
    missing_uses_global: bool = False,
) -> tuple[list[str], list[str]]:
    ready: list[str] = []
    unready: list[str] = []
    for aid in targets:
        if _is_account_ready(payload, aid, missing_uses_global=missing_uses_global):
            ready.append(aid)
        else:
            unready.append(aid)
    return ready, unready


class SseEventConsumer:
    """消费内核 ``GET /v1/events`` 的后台线程与本地对账基线。"""

    def __init__(
        self,
        client: BridgeHttpClient,
        dispatch_fn: Callable[[str, Any, str], None],
        *,
        account_ids: str | Iterable[str] | None = None,
        read_timeout: float = DEFAULT_SSE_READ_TIMEOUT,
        reconnect_delays: tuple[float, ...] = DEFAULT_RECONNECT_DELAYS,
        reconcile_retry_delay: float = RECONCILE_RETRY_DELAY,
        reconcile_max_attempts: int = RECONCILE_MAX_ATTEMPTS,
    ) -> None:
        self.client = client
        self._dispatch = dispatch_fn
        self.read_timeout = read_timeout
        self.reconnect_delays = reconnect_delays or DEFAULT_RECONNECT_DELAYS
        self.reconcile_retry_delay = reconcile_retry_delay
        self.reconcile_max_attempts = reconcile_max_attempts

        self._stop_event = threading.Event()
        self._state_lock = threading.Lock()
        self._stream = SseStreamConnection()
        self._thread: threading.Thread | None = None

        self._last_event_id: str | None = None
        self._baseline_date: datetime.date = datetime.date.today()
        self._kernel_trading_date: str = ""
        self._initialized_accounts: set[str] = set()
        self._pending_gap_accounts: set[str] = set()
        self._known_orders: dict[tuple[str, int], OrderStateSig] = {}
        self._known_trades: set[tuple[str, str]] = set()
        self._connected = False
        self._filter_account_ids: tuple[str, ...] = normalize_account_ids(account_ids)
        self._account_ids: tuple[str, ...] = self._filter_account_ids

    @property
    def filter_account_ids(self) -> tuple[str, ...]:
        return self._filter_account_ids

    def start(self, account_ids: str | Iterable[str] | None = None) -> None:
        if not self._filter_account_ids and (accts := normalize_account_ids(account_ids)):
            self._account_ids = accts
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="xtbridge-sse",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 3.0) -> None:
        self._stop_event.set()
        self._stream.abort()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        self._thread = None

    def abort_connection(self) -> None:
        """主动断开当前 SSE 连接（测试或重连辅助）。"""
        self._stream.abort()

    def record_submitted_order(self, account_id: str, order_id: int) -> None:
        """在 ``order_stock`` 返回后登记未回报基线，避免 ``sync_wait_ms > 0`` 吞掉已报回调。"""
        if order_id <= 0 or not account_id:
            return
        key = (account_id, order_id)
        with self._state_lock:
            self._maybe_reset_baseline_unlocked()
            if key not in self._known_orders:
                self._known_orders[key] = (_xtconst.ORDER_WAIT_REPORTING, 0, "", "")

    @property
    def last_event_id(self) -> str | None:
        with self._state_lock:
            return self._last_event_id

    @property
    def is_connected(self) -> bool:
        return self._connected

    def _clear_baseline_unlocked(self) -> None:
        self._initialized_accounts.clear()
        self._pending_gap_accounts.clear()
        self._known_orders.clear()
        self._known_trades.clear()

    def _maybe_reset_baseline_unlocked(self) -> None:
        if self._kernel_trading_date:
            return
        today = datetime.date.today()
        if today != self._baseline_date:
            self._baseline_date = today
            self._clear_baseline_unlocked()

    def _run_loop(self) -> None:
        backoff_idx = 0
        while not self._stop_event.is_set():
            was_connected = False
            try:
                was_connected = self._stream_once()
            except Exception as exc:
                if not self._stop_event.is_set():
                    logger.warning("sse connection error: %s", exc)

            if was_connected or self._connected:
                self._connected = False
                if not self._stop_event.is_set():
                    self._dispatch("disconnected", None, "")
                backoff_idx = 0

            if self._stop_event.is_set():
                break

            delay = self.reconnect_delays[min(backoff_idx, len(self.reconnect_delays) - 1)]
            backoff_idx += 1
            self._stop_event.wait(delay)

    def _stream_once(self) -> bool:
        target = f"{self.client.base_path}/v1/events"
        if self._filter_account_ids:
            query = urllib.parse.urlencode({"account_id": ",".join(self._filter_account_ids)})
            target = f"{target}?{query}"
        headers = build_sse_headers(self.client.token, last_event_id=self.last_event_id)
        connected_fired = False
        for frame in self._stream.stream(
            scheme=self.client.scheme,
            host=self.client.host,
            port=self.client.port,
            target=target,
            headers=headers,
            read_timeout=self.read_timeout,
            stop_event=self._stop_event,
            reject_label="sse",
        ):
            connected_fired = (
                self._handle_frame(frame.event, frame.data, frame.event_id) or connected_fired
            )
        return connected_fired

    def _target_accounts(self) -> tuple[str, ...]:
        if self._filter_account_ids:
            return self._filter_account_ids
        return self._account_ids or self.client.account_ids

    def _sync_hello_metadata(self, payload: dict[str, Any]) -> str:
        boot_id = str(payload.get("boot_id", ""))
        if boot_id:
            self.client.set_boot_id(boot_id)
        if not self._filter_account_ids:
            raw_sub = payload.get("subscribed_account_ids") or payload.get("account_ids")
            if isinstance(raw_sub, list) and (accts := normalize_account_ids(raw_sub)):
                self._account_ids = accts
        if trading_date := str(payload.get("trading_date", "")).strip():
            with self._state_lock:
                if self._kernel_trading_date and trading_date != self._kernel_trading_date:
                    self._clear_baseline_unlocked()
                with contextlib.suppress(ValueError):
                    self._baseline_date = datetime.date.fromisoformat(trading_date)
                self._kernel_trading_date = trading_date
        return boot_id

    def _handle_hello(self, payload: dict[str, Any]) -> bool:
        hello_ver = str(payload.get("version", ""))
        if hello_ver and hello_ver != __version__:
            logger.error("sse version mismatch: client=%s kernel=%s", __version__, hello_ver)
            raise BridgeError("VERSION_MISMATCH", f"sse kernel version {hello_ver}")

        boot_id = self._sync_hello_metadata(payload)
        last_seq = int(payload.get("last_seq", 0))
        gap = bool(payload.get("gap", False))

        targets = self._target_accounts()
        ready_targets, unready_targets = _partition_ready_accounts(
            targets, payload, missing_uses_global=True
        )
        if gap:
            if not self._reconcile_gap_on_hello(targets, ready_targets, unready_targets):
                if self._stop_event.is_set():
                    return False
                raise BridgeError(
                    "RECONCILE_FAILED",
                    "gap reconciliation incomplete, retrying sse connection",
                )
        else:
            self._reconcile_ready_on_hello(ready_targets)

        if boot_id and (gap or not self._last_event_id):
            with self._state_lock:
                self._last_event_id = f"{boot_id}-{last_seq}"

        self._connected = True
        self._dispatch("connected", None, "")
        return True

    def _handle_order_event(self, payload: dict[str, Any]) -> None:
        sig = _order_sig(payload)
        acct_id = str(payload.get("account_id", "")).strip()
        self._reconcile_pending_gap_account(acct_id)
        oid = int(payload.get("order_id", -1))
        key = (acct_id, oid)
        with self._state_lock:
            self._maybe_reset_baseline_unlocked()
            if oid > 0:
                if self._known_orders.get(key) == sig:
                    # 对账补发后到达的相同实时事件，跳过重复回调
                    return
                self._known_orders[key] = sig
        client_req_id = str(payload.get("client_req_id", "")).strip()
        self._dispatch("stock_order", XtOrder.from_dict(payload), client_req_id)

    def _handle_trade_event(self, payload: dict[str, Any]) -> None:
        acct_id = str(payload.get("account_id", "")).strip()
        self._reconcile_pending_gap_account(acct_id)
        tid = str(payload.get("traded_id", ""))
        tkey = (acct_id, tid)
        with self._state_lock:
            self._maybe_reset_baseline_unlocked()
            if tid:
                if tkey in self._known_trades:
                    return
                self._known_trades.add(tkey)
        client_req_id = str(payload.get("client_req_id", "")).strip()
        self._dispatch("stock_trade", XtTrade.from_dict(payload), client_req_id)

    def _handle_account_status_event(self, payload: dict[str, Any]) -> None:
        status_obj = XtAccountStatus.from_dict(payload)
        acct_id = status_obj.account_id
        if status_obj.status == _xtconst.ACCOUNT_STATUS_OK and acct_id:
            with self._state_lock:
                needs_gap = acct_id in self._pending_gap_accounts
                needs_init = acct_id not in self._initialized_accounts
            if (needs_gap or needs_init) and self._reconcile(
                emit_missing=needs_gap, target_accounts=(acct_id,)
            ):
                with self._state_lock:
                    self._pending_gap_accounts.discard(acct_id)
        self._dispatch("account_status", status_obj, "")

    def _handle_frame(self, event_name: str, raw_data: str, event_id: str | None) -> bool:
        try:
            payload = json.loads(raw_data)
        except Exception as exc:
            logger.warning("invalid sse json event=%s err=%s", event_name, exc)
            return False
        if not isinstance(payload, dict):
            return False

        if event_name == "hello":
            return self._handle_hello(payload)

        if event_id:
            with self._state_lock:
                self._last_event_id = event_id

        match event_name:
            case "stock_order":
                self._handle_order_event(payload)
            case "stock_trade":
                self._handle_trade_event(payload)
            case "account_status":
                self._handle_account_status_event(payload)
            case _ if (err_cls := _ERROR_EVENT_MODELS.get(event_name)) is not None:
                client_req_id = str(payload.get("client_req_id", "")).strip()
                self._dispatch(event_name, err_cls.from_dict(payload), client_req_id)
            case _ if (model_cls := _SIMPLE_EVENT_MODELS.get(event_name)) is not None:
                self._dispatch(event_name, model_cls.from_dict(payload), "")
        return False

    def _reconcile_pending_gap_account(self, account_id: str) -> None:
        if not account_id:
            return
        with self._state_lock:
            if account_id not in self._pending_gap_accounts:
                return
        if self._reconcile(emit_missing=True, target_accounts=(account_id,)):
            with self._state_lock:
                self._pending_gap_accounts.discard(account_id)

    def _reconcile_ready_on_hello(self, ready_targets: list[str]) -> None:
        if not ready_targets:
            return
        with self._state_lock:
            pending_gap = [aid for aid in ready_targets if aid in self._pending_gap_accounts]
            ready_uninit = [
                aid
                for aid in ready_targets
                if aid not in self._initialized_accounts and aid not in self._pending_gap_accounts
            ]
        if pending_gap and self._reconcile(emit_missing=True, target_accounts=pending_gap):
            with self._state_lock:
                self._pending_gap_accounts.difference_update(pending_gap)
        if ready_uninit:
            self._reconcile(emit_missing=False, target_accounts=ready_uninit)

    def _wait_any_ready_accounts(
        self,
        targets: tuple[str, ...],
    ) -> tuple[list[str], list[str]] | None:
        for attempt in range(self.reconcile_max_attempts):
            if self._stop_event.is_set():
                return None
            try:
                ping = self.client.request_json("GET", "/v1/ping")
            except BridgeError as exc:
                logger.warning("gap ready poll failed: %s", exc)
                return None
            ping_data = ping.get("data") or {}
            ready_accts, unready_accts = _partition_ready_accounts(targets, ping_data)
            if ready_accts:
                return ready_accts, unready_accts
            if attempt + 1 < self.reconcile_max_attempts:
                self._stop_event.wait(self.reconcile_retry_delay)
        return [], list(targets)

    def _reconcile_gap_on_hello(
        self,
        targets: tuple[str, ...],
        ready_targets: list[str],
        unready_targets: list[str],
    ) -> bool:
        if not targets:
            return False
        if not ready_targets:
            polled = self._wait_any_ready_accounts(targets)
            if not polled or not polled[0]:
                return False
            ready_targets, unready_targets = polled

        if not self._reconcile(emit_missing=True, target_accounts=ready_targets):
            return False
        with self._state_lock:
            self._pending_gap_accounts.difference_update(ready_targets)
            self._pending_gap_accounts.update(unready_targets)
        return True

    def _fetch_reconcile_snapshot(
        self,
        account_id: str,
        *,
        require_ready: bool,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]] | None:
        for attempt in range(self.reconcile_max_attempts):
            if self._stop_event.is_set():
                return None
            try:
                ping = self.client.request_json("GET", "/v1/ping")
                ping_data = ping.get("data") or {}
                if require_ready and not _is_account_ready(ping_data, account_id):
                    self._stop_event.wait(self.reconcile_retry_delay)
                    continue
                orders_resp = self.client.request_json(
                    "GET", "/v1/orders", params={"account_id": account_id}
                )
                trades_resp = self.client.request_json(
                    "GET", "/v1/trades", params={"account_id": account_id}
                )
                return list(orders_resp.get("data") or []), list(trades_resp.get("data") or [])
            except BridgeError as exc:
                if exc.code == "ACCOUNT_NOT_READY" and attempt + 1 < self.reconcile_max_attempts:
                    self._stop_event.wait(self.reconcile_retry_delay)
                    continue
                logger.warning(
                    "reconcile failed account=%s (emit=%s): %s", account_id, require_ready, exc
                )
                return None
        return None

    def _merge_reconcile_orders_unlocked(
        self,
        account_id: str,
        orders_sorted: list[dict[str, Any]],
        *,
        emit_missing: bool,
    ) -> list[XtOrder]:
        orders_to_emit: list[XtOrder] = []
        for item in orders_sorted:
            oid = int(item.get("order_id", -1))
            if oid <= 0:
                continue
            acct = str(item.get("account_id", "")).strip() or account_id
            sig = _order_sig(item)
            key = (acct, oid)
            if emit_missing and self._known_orders.get(key) != sig:
                orders_to_emit.append(XtOrder.from_dict(item))
            self._known_orders[key] = sig
        return orders_to_emit

    def _merge_reconcile_trades_unlocked(
        self,
        account_id: str,
        trades_sorted: list[dict[str, Any]],
        *,
        emit_missing: bool,
    ) -> list[XtTrade]:
        trades_to_emit: list[XtTrade] = []
        for item in trades_sorted:
            tid = str(item.get("traded_id", ""))
            if not tid:
                continue
            acct = str(item.get("account_id", "")).strip() or account_id
            tkey = (acct, tid)
            if emit_missing and tkey not in self._known_trades:
                trades_to_emit.append(XtTrade.from_dict(item))
            self._known_trades.add(tkey)
        return trades_to_emit

    def _reconcile_account(self, account_id: str, *, emit_missing: bool) -> bool:
        snapshot = self._fetch_reconcile_snapshot(account_id, require_ready=emit_missing)
        if snapshot is None:
            return False
        orders_data, trades_data = snapshot

        orders_sorted = sorted(
            orders_data,
            key=lambda item: (int(item.get("order_time", 0)), int(item.get("order_id", -1))),
        )
        trades_sorted = sorted(
            trades_data,
            key=lambda item: (int(item.get("traded_time", 0)), str(item.get("traded_id", ""))),
        )

        with self._state_lock:
            self._maybe_reset_baseline_unlocked()
            orders_to_emit = self._merge_reconcile_orders_unlocked(
                account_id, orders_sorted, emit_missing=emit_missing
            )
            trades_to_emit = self._merge_reconcile_trades_unlocked(
                account_id, trades_sorted, emit_missing=emit_missing
            )
            self._initialized_accounts.add(account_id)

        for order in orders_to_emit:
            self._dispatch("stock_order", order, "")
        for trade in trades_to_emit:
            self._dispatch("stock_trade", trade, "")
        return True

    def _reconcile(
        self,
        *,
        emit_missing: bool,
        target_accounts: Iterable[str] | None = None,
    ) -> bool:
        accounts = (
            normalize_account_ids(target_accounts)
            if target_accounts is not None
            else self._target_accounts()
        )
        if not accounts:
            return False

        all_ok = True
        for account_id in accounts:
            if not self._reconcile_account(account_id, emit_missing=emit_missing):
                all_ok = False
        return all_ok

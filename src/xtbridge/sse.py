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
from collections.abc import Callable, Iterable
from typing import Any

from . import __version__
from . import xtconstant as _xtconst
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

OrderStateSig = tuple[int, int, str, str]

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


def _normalize_accounts(account_ids: str | Iterable[str] | None) -> tuple[str, ...]:
    if account_ids is None:
        return ()
    if isinstance(account_ids, str):
        cleaned = account_ids.strip()
        return (cleaned,) if cleaned else ()
    return tuple(dict.fromkeys(s for item in account_ids if (s := str(item).strip())))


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
        self._conn_lock = threading.Lock()
        self._active_conn: http.client.HTTPConnection | None = None
        self._active_sock: socket.socket | None = None
        self._active_resp: http.client.HTTPResponse | None = None
        self._thread: threading.Thread | None = None

        self._last_event_id: str | None = None
        self._baseline_date: datetime.date = datetime.date.today()
        self._kernel_trading_date: str = ""
        self._initialized_accounts: set[str] = set()
        self._pending_gap_accounts: set[str] = set()
        self._known_orders: dict[tuple[str, int], OrderStateSig] = {}
        self._known_trades: set[tuple[str, str]] = set()
        self._connected = False
        self._filter_account_ids: tuple[str, ...] = _normalize_accounts(account_ids)
        self._account_ids: tuple[str, ...] = self._filter_account_ids

    @property
    def filter_account_ids(self) -> tuple[str, ...]:
        return self._filter_account_ids

    def start(self, account_ids: str | Iterable[str] | None = None) -> None:
        if not self._filter_account_ids and (accts := _normalize_accounts(account_ids)):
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
        self._abort_active_conn()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        self._thread = None

    def abort_connection(self) -> None:
        """主动断开当前 SSE 连接（测试或重连辅助）。"""
        self._abort_active_conn()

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

    def _abort_active_conn(self) -> None:
        with self._conn_lock:
            conn = self._active_conn
            sock = self._active_sock
            resp = self._active_resp
            self._active_conn = None
            self._active_sock = None
            self._active_resp = None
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

    def _build_sse_headers(self) -> dict[str, str]:
        headers = {
            "Accept": "text/event-stream",
            "Cache-Control": "no-cache",
            "X-Bridge-Version": __version__,
        }
        if self.client.token:
            headers["X-Bridge-Token"] = self.client.token
        if last_id := self.last_event_id:
            headers["Last-Event-ID"] = last_id
        return headers

    def _consume_stream(self, resp: http.client.HTTPResponse) -> bool:
        event_id: str | None = None
        event_name = "message"
        data_lines: list[str] = []
        connected_fired = False

        while not self._stop_event.is_set():
            raw_line = resp.readline()
            if not raw_line:
                break

            line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
            if not line:
                if data_lines:
                    connected_fired = (
                        self._handle_frame(event_name, "\n".join(data_lines), event_id)
                        or connected_fired
                    )
                event_id = None
                event_name = "message"
                data_lines = []
                continue

            if line.startswith(":"):
                continue

            field, sep, value = line.partition(":")
            if sep and value.startswith(" "):
                value = value[1:]

            if field == "id":
                event_id = value
            elif field == "event":
                event_name = value
            elif field == "data":
                data_lines.append(value)

        return connected_fired

    def _stream_once(self) -> bool:
        conn = open_nodelay_connection(
            self.client.scheme,
            self.client.host,
            self.client.port,
            self.read_timeout,
        )
        with self._conn_lock:
            if self._stop_event.is_set():
                conn.close()
                return False
            self._active_conn = conn

        target = f"{self.client.base_path}/v1/events"
        if self._filter_account_ids:
            query = urllib.parse.urlencode({"account_id": ",".join(self._filter_account_ids)})
            target = f"{target}?{query}"
        try:
            conn.request(
                "GET",
                target,
                headers=self._build_sse_headers(),
            )
            with self._conn_lock:
                if self._active_conn is conn:
                    self._active_sock = conn.sock
            resp = conn.getresponse()
            with self._conn_lock:
                if self._active_conn is conn:
                    self._active_resp = resp
            if resp.status != 200:
                body = resp.read().decode("utf-8", errors="replace")
                raise BridgeError(
                    f"HTTP_{resp.status}",
                    f"sse rejected (status={resp.status}): {body[:200]}",
                    status=resp.status,
                )
            return self._consume_stream(resp)
        finally:
            self._abort_active_conn()

    def _target_accounts(self) -> tuple[str, ...]:
        if self._filter_account_ids:
            return self._filter_account_ids
        return self._account_ids or self.client.account_ids

    def _handle_hello(self, payload: dict[str, Any]) -> bool:
        hello_ver = str(payload.get("version", ""))
        if hello_ver and hello_ver != __version__:
            logger.error(
                "sse version mismatch: client=%s kernel=%s",
                __version__,
                hello_ver,
            )
            raise BridgeError("VERSION_MISMATCH", f"sse kernel version {hello_ver}")

        boot_id = str(payload.get("boot_id", ""))
        if boot_id:
            self.client.set_boot_id(boot_id)
        if not self._filter_account_ids:
            raw_sub = payload.get("subscribed_account_ids") or payload.get("account_ids")
            if isinstance(raw_sub, list) and (accts := _normalize_accounts(raw_sub)):
                self._account_ids = accts
        last_seq = int(payload.get("last_seq", 0))
        gap = bool(payload.get("gap", False))
        raw_ready_map = payload.get("accounts_ready")
        accounts_ready = raw_ready_map if isinstance(raw_ready_map, dict) else {}
        ready = bool(payload.get("ready", False))
        trading_date = str(payload.get("trading_date", "")).strip()
        if trading_date:
            with self._state_lock:
                if self._kernel_trading_date and trading_date != self._kernel_trading_date:
                    self._clear_baseline_unlocked()
                with contextlib.suppress(ValueError):
                    self._baseline_date = datetime.date.fromisoformat(trading_date)
                self._kernel_trading_date = trading_date

        targets = self._target_accounts()
        if gap:
            if not self._reconcile_gap_on_hello(targets, accounts_ready, ready):
                if self._stop_event.is_set():
                    return False
                raise BridgeError(
                    "RECONCILE_FAILED",
                    "gap reconciliation incomplete, retrying sse connection",
                )
        else:
            with self._state_lock:
                pending_gap = [
                    aid
                    for aid in targets
                    if aid in self._pending_gap_accounts and accounts_ready.get(aid, ready)
                ]
                ready_uninit = [
                    aid
                    for aid in targets
                    if aid not in self._initialized_accounts
                    and aid not in self._pending_gap_accounts
                    and accounts_ready.get(aid, ready)
                ]
            if pending_gap and self._reconcile(emit_missing=True, target_accounts=pending_gap):
                with self._state_lock:
                    self._pending_gap_accounts.difference_update(pending_gap)
            if ready_uninit:
                self._reconcile(emit_missing=False, target_accounts=ready_uninit)

        if boot_id and (gap or not self._last_event_id):
            with self._state_lock:
                self._last_event_id = f"{boot_id}-{last_seq}"

        self._connected = True
        self._dispatch("connected", None, "")
        return True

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

        if event_name == "stock_order":
            sig = _order_sig(payload)
            acct_id = str(payload.get("account_id", "")).strip()
            self._reconcile_pending_gap_account(acct_id)
            oid = int(payload.get("order_id", -1))
            key = (acct_id, oid)
            with self._state_lock:
                self._maybe_reset_baseline_unlocked()
                if oid > 0 and self._known_orders.get(key) == sig:
                    # 对账补发后到达的相同实时事件，跳过重复回调
                    return False
                if oid > 0:
                    self._known_orders[key] = sig
            client_req_id = str(payload.get("client_req_id", "")).strip()
            self._dispatch("stock_order", XtOrder.from_dict(payload), client_req_id)
        elif event_name == "stock_trade":
            acct_id = str(payload.get("account_id", "")).strip()
            self._reconcile_pending_gap_account(acct_id)
            tid = str(payload.get("traded_id", ""))
            tkey = (acct_id, tid)
            with self._state_lock:
                self._maybe_reset_baseline_unlocked()
                if tid and tkey in self._known_trades:
                    return False
                if tid:
                    self._known_trades.add(tkey)
            client_req_id = str(payload.get("client_req_id", "")).strip()
            self._dispatch("stock_trade", XtTrade.from_dict(payload), client_req_id)
        elif event_name == "account_status":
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
        elif (err_cls := _ERROR_EVENT_MODELS.get(event_name)) is not None:
            client_req_id = str(payload.get("client_req_id", "")).strip()
            self._dispatch(event_name, err_cls.from_dict(payload), client_req_id)
        elif (model_cls := _SIMPLE_EVENT_MODELS.get(event_name)) is not None:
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
            ready_map = ping_data.get("accounts_ready")
            fallback_ready = bool(ping_data.get("ready", False))
            if isinstance(ready_map, dict):
                ready_accts = [aid for aid in targets if bool(ready_map.get(aid, False))]
            else:
                ready_accts = list(targets) if fallback_ready else []
            if ready_accts:
                ready_set = set(ready_accts)
                return ready_accts, [aid for aid in targets if aid not in ready_set]
            if attempt + 1 < self.reconcile_max_attempts:
                self._stop_event.wait(self.reconcile_retry_delay)
        return [], list(targets)

    def _reconcile_gap_on_hello(
        self,
        targets: tuple[str, ...],
        accounts_ready: dict[str, Any],
        ready: bool,
    ) -> bool:
        if not targets:
            return False
        ready_targets = [aid for aid in targets if bool(accounts_ready.get(aid, ready))]
        unready_targets = [aid for aid in targets if not bool(accounts_ready.get(aid, ready))]
        if not ready_targets:
            polled = self._wait_any_ready_accounts(targets)
            if not polled or not polled[0]:
                return False
            ready_targets, unready_targets = polled

        if ready_targets:
            if not self._reconcile(emit_missing=True, target_accounts=ready_targets):
                return False
            with self._state_lock:
                self._pending_gap_accounts.difference_update(ready_targets)
        if unready_targets:
            with self._state_lock:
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
                ready_map = ping_data.get("accounts_ready")
                acct_ready = (
                    bool(ready_map.get(account_id, False))
                    if isinstance(ready_map, dict)
                    else bool(ping_data.get("ready", False))
                )
                if require_ready and not acct_ready:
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

    def _reconcile(
        self,
        *,
        emit_missing: bool,
        target_accounts: Iterable[str] | None = None,
    ) -> bool:
        accounts = (
            _normalize_accounts(target_accounts)
            if target_accounts is not None
            else self._target_accounts()
        )
        if not accounts:
            return False

        all_ok = True
        for account_id in accounts:
            snapshot = self._fetch_reconcile_snapshot(account_id, require_ready=emit_missing)
            if snapshot is None:
                all_ok = False
                continue
            orders_data, trades_data = snapshot

            orders_to_emit: list[XtOrder] = []
            trades_to_emit: list[XtTrade] = []

            with self._state_lock:
                self._maybe_reset_baseline_unlocked()
                orders_sorted = sorted(
                    orders_data,
                    key=lambda item: (
                        int(item.get("order_time", 0)),
                        int(item.get("order_id", -1)),
                    ),
                )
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

                trades_sorted = sorted(
                    trades_data,
                    key=lambda item: (
                        int(item.get("traded_time", 0)),
                        str(item.get("traded_id", "")),
                    ),
                )
                for item in trades_sorted:
                    tid = str(item.get("traded_id", ""))
                    if not tid:
                        continue
                    acct = str(item.get("account_id", "")).strip() or account_id
                    tkey = (acct, tid)
                    if emit_missing and tkey not in self._known_trades:
                        trades_to_emit.append(XtTrade.from_dict(item))
                    self._known_trades.add(tkey)

                self._initialized_accounts.add(account_id)

            for order in orders_to_emit:
                self._dispatch("stock_order", order, "")
            for trade in trades_to_emit:
                self._dispatch("stock_trade", trade, "")
        return all_ok

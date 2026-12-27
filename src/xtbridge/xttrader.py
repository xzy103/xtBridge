"""兼容 ``xtquant.xttrader`` 的外部适配层（股票同步/异步与回调）。"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
import uuid
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from ._config import resolve_trade_endpoint
from ._state import register_trader_instance, unregister_trader_instance
from .client import BridgeError, BridgeHttpClient, normalize_account_ids
from .sse import DEFAULT_RECONNECT_DELAYS, DEFAULT_SSE_READ_TIMEOUT, SseEventConsumer
from .xttype import (
    StockAccount,
    XtAccountInfo,
    XtAccountStatus,
    XtAsset,
    XtCancelError,
    XtCancelOrderResponse,
    XtOrder,
    XtOrderError,
    XtOrderResponse,
    XtPosition,
    XtTrade,
)

logger = logging.getLogger("xtbridge.xttrader")

DEFAULT_ASYNC_IO_WORKERS = 4

_NO_ARG_CALLBACKS: dict[str, str] = {
    "connected": "on_connected",
    "disconnected": "on_disconnected",
}
_ARG_CALLBACKS: dict[str, str] = {
    "stock_order": "on_stock_order",
    "stock_trade": "on_stock_trade",
    "order_error": "on_order_error",
    "cancel_error": "on_cancel_error",
    "stock_asset": "on_stock_asset",
    "stock_position": "on_stock_position",
    "account_status": "on_account_status",
}


class XtQuantTraderCallback:
    """交易回调基类，1:1 对齐 ``xtquant.xttrader.XtQuantTraderCallback``。"""

    def on_connected(self) -> None:
        pass

    def on_disconnected(self) -> None:
        pass

    def on_account_status(self, status: XtAccountStatus) -> None:
        pass

    def on_stock_asset(self, asset: XtAsset) -> None:
        pass

    def on_stock_order(self, order: XtOrder) -> None:
        pass

    def on_stock_trade(self, trade: XtTrade) -> None:
        pass

    def on_stock_position(self, position: XtPosition) -> None:
        pass

    def on_order_error(self, order_error: XtOrderError) -> None:
        pass

    def on_cancel_error(self, cancel_error: XtCancelError) -> None:
        pass

    def on_order_stock_async_response(self, response: XtOrderResponse) -> None:
        pass

    def on_cancel_order_stock_async_response(self, response: XtCancelOrderResponse) -> None:
        pass

    def on_smt_appointment_async_response(self, response: Any) -> None:
        pass

    def on_bank_transfer_async_response(self, response: Any) -> None:
        pass

    def on_ctp_internal_transfer_async_response(self, response: Any) -> None:
        pass

    def on_smart_algo_order_async_response(self, response: Any) -> None:
        pass

    def on_operate_smart_task_async_response(self, response: Any) -> None:
        pass


class XtQuantTrader:
    """桥接大 QMT 交易内核的 ``XtQuantTrader`` 兼容客户端。"""

    def __init__(
        self,
        path: str = "",
        session: int = 0,
        callback: XtQuantTraderCallback | None = None,
        *,
        account_ids: str | Iterable[str] | None = None,
        sync_wait_ms: int = 0,
        sse_read_timeout: float = DEFAULT_SSE_READ_TIMEOUT,
        reconnect_delays: tuple[float, ...] = DEFAULT_RECONNECT_DELAYS,
    ) -> None:
        self.path = path
        self.session = session
        self.callback = callback
        self.sync_wait_ms = max(0, int(sync_wait_ms))
        self.connected = False
        self._registered_boot_id: str | None = None

        gateway_url, eff_token = resolve_trade_endpoint()
        self.client = BridgeHttpClient(gateway_url, token=eff_token)

        self.executor: ThreadPoolExecutor | None = None
        self.relaxed_resp_executor: ThreadPoolExecutor | None = None
        self.resp_executor: ThreadPoolExecutor | None = None
        self.relaxed_resp_order_enabled = False
        self._async_io_executor: ThreadPoolExecutor | None = None

        self._seq_lock = threading.Lock()
        self._seq = 0

        self._async_order_lock = threading.Lock()
        self._pending_async_orders: set[str] = set()
        self._queued_order_events: dict[str, list[tuple[str, Any]]] = {}
        self._pending_async_cancels: set[str] = set()
        self._queued_cancel_errors: dict[str, list[tuple[str, Any]]] = {}

        self.sse_consumer = SseEventConsumer(
            self.client,
            self._dispatch_event,
            account_ids=account_ids,
            read_timeout=sse_read_timeout,
            reconnect_delays=reconnect_delays,
        )

    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def register_callback(self, callback: XtQuantTraderCallback) -> None:
        self.callback = callback

    def set_timeout(self, timeout: float = 0) -> None:
        if timeout > 0:
            self.client.set_timeout(float(timeout))

    def set_relaxed_response_order_enabled(self, enabled: bool) -> None:
        self.relaxed_resp_order_enabled = bool(enabled)
        self.resp_executor = (
            self.relaxed_resp_executor if self.relaxed_resp_order_enabled else self.executor
        )

    def start(self) -> None:
        if self.executor is None:
            self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="xtbridge-cb")
        if self.relaxed_resp_executor is None:
            self.relaxed_resp_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="xtbridge-resp"
            )
        if self._async_io_executor is None:
            self._async_io_executor = ThreadPoolExecutor(
                max_workers=DEFAULT_ASYNC_IO_WORKERS, thread_name_prefix="xtbridge-io"
            )
        self.resp_executor = (
            self.relaxed_resp_executor if self.relaxed_resp_order_enabled else self.executor
        )

    def stop(self) -> None:
        self.connected = False
        self.sse_consumer.stop()
        self.client.close()
        unregister_trader_instance(self._registered_boot_id)
        self._registered_boot_id = None

        executors = (self._async_io_executor, self.executor, self.relaxed_resp_executor)
        self._async_io_executor = None
        self.executor = None
        self.relaxed_resp_executor = None
        self.resp_executor = None
        for ex in executors:
            if ex is not None:
                ex.shutdown(wait=True)

        with self._async_order_lock:
            self._pending_async_orders.clear()
            self._queued_order_events.clear()
            self._pending_async_cancels.clear()
            self._queued_cancel_errors.clear()

    def _ensure_client_endpoint(self) -> None:
        gateway_url, eff_token = resolve_trade_endpoint()
        if self.client.base_url == gateway_url and self.client.token == eff_token:
            return
        old_client = self.client
        old_client.close()
        self.client = BridgeHttpClient(
            gateway_url,
            token=eff_token,
            query_timeout=old_client.query_timeout,
            order_timeout=old_client.order_timeout,
        )
        self.sse_consumer.client = self.client

    def _validate_connect_ping(self, ping_data: dict[str, Any]) -> tuple[str, ...] | None:
        caps = ping_data.get("capabilities")
        if isinstance(caps, list) and "trader" not in caps:
            logger.error(
                "connect failed: 目标内核未配置 ACCOUNT_IDS，仅提供 xtdata 服务 (capabilities=%s)",
                caps,
            )
            return None

        kernel_accounts = ping_data.get("account_ids")
        kernel_account_ids = (
            normalize_account_ids(kernel_accounts) if isinstance(kernel_accounts, list) else ()
        )
        if filter_ids := self.sse_consumer.filter_account_ids:
            missing = [aid for aid in filter_ids if aid not in kernel_account_ids]
            if missing:
                logger.error(
                    "connect failed: 指定的 account_ids %s 未在目标内核配置 (kernel=%s)",
                    missing,
                    list(kernel_account_ids),
                )
                return None
        return kernel_account_ids

    def connect(self) -> int:
        if self.executor is None:
            self.start()
        self._ensure_client_endpoint()
        try:
            ping_data = self.client.ping()
        except BridgeError as exc:
            logger.error("connect failed: %s", exc)
            self.connected = False
            return -1

        kernel_account_ids = self._validate_connect_ping(ping_data)
        if kernel_account_ids is None:
            self.connected = False
            return -1

        self._sync_boot_id(str(ping_data.get("boot_id", "")))
        self.connected = True
        self.sse_consumer.start(account_ids=kernel_account_ids)
        return 0

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def run_forever(self) -> None:
        try:
            while True:
                time.sleep(2)
        except KeyboardInterrupt:
            pass

    def _set_subscription(self, account: StockAccount, action: str) -> int:
        try:
            self.client.request_json(
                "POST",
                "/v1/subscribe",
                json_body={"account_id": account.account_id, "action": action},
            )
            return 0
        except BridgeError as exc:
            logger.error("%s failed: %s", action, exc)
            return -1

    def subscribe(self, account: StockAccount) -> int:
        return self._set_subscription(account, "subscribe")

    def unsubscribe(self, account: StockAccount) -> int:
        return self._set_subscription(account, "unsubscribe")

    # ======================== 同步查询 ========================

    def _get_data(self, path: str, params: dict[str, Any] | None, op_name: str) -> Any:
        try:
            resp = self.client.request_json("GET", path, params=params)
        except BridgeError as exc:
            logger.error("%s failed: %s", op_name, exc)
            return None
        return resp.get("data")

    def _query_list[T](
        self,
        path: str,
        params: dict[str, Any] | None,
        op_name: str,
        factory: Callable[[Any], T],
    ) -> list[T]:
        items = self._get_data(path, params, op_name) or []
        return [factory(item) for item in items]

    def _query_first[T](
        self,
        path: str,
        params: dict[str, Any] | None,
        op_name: str,
        factory: Callable[[Any], T],
    ) -> T | None:
        items = self._get_data(path, params, op_name) or []
        return factory(items[0]) if items else None

    def query_account_infos(self) -> list[XtAccountInfo]:
        return self._query_list(
            "/v1/accounts", None, "query_account_infos", XtAccountInfo.from_dict
        )

    query_account_info = query_account_infos

    def query_account_status(self) -> list[XtAccountStatus]:
        return self._query_list(
            "/v1/account/status", None, "query_account_status", XtAccountStatus.from_dict
        )

    def query_stock_asset(self, account: StockAccount) -> XtAsset | None:
        data = self._get_data("/v1/asset", {"account_id": account.account_id}, "query_stock_asset")
        return XtAsset.from_dict(data) if data else None

    def query_stock_positions(self, account: StockAccount) -> list[XtPosition]:
        return self._query_list(
            "/v1/positions",
            {"account_id": account.account_id},
            "query_stock_positions",
            XtPosition.from_dict,
        )

    def query_stock_position(self, account: StockAccount, stock_code: str) -> XtPosition | None:
        return self._query_first(
            "/v1/positions",
            {"account_id": account.account_id, "stock_code": stock_code},
            "query_stock_position",
            XtPosition.from_dict,
        )

    def query_stock_orders(
        self,
        account: StockAccount,
        cancelable_only: bool = False,
    ) -> list[XtOrder]:
        return self._query_list(
            "/v1/orders",
            {
                "account_id": account.account_id,
                "cancelable_only": "1" if cancelable_only else "0",
            },
            "query_stock_orders",
            XtOrder.from_dict,
        )

    def query_stock_order(self, account: StockAccount, order_id: int) -> XtOrder | None:
        return self._query_first(
            "/v1/orders",
            {"account_id": account.account_id, "order_id": order_id},
            "query_stock_order",
            XtOrder.from_dict,
        )

    def query_stock_trades(self, account: StockAccount) -> list[XtTrade]:
        return self._query_list(
            "/v1/trades",
            {"account_id": account.account_id},
            "query_stock_trades",
            XtTrade.from_dict,
        )

    # ======================== 异步查询 ========================

    def _submit_async_query(
        self,
        query_fn: Callable[[], Any],
        callback: Callable[[Any], None] | None,
        label: str,
    ) -> int:
        io_exec = self._async_io_executor
        if not self.connected or io_exec is None:
            return -1
        seq = self._next_seq()

        def _worker() -> None:
            try:
                result = query_fn()
            except Exception:
                logger.exception("async query %s raised an exception", label)
                return
            if callback is not None:
                self._submit_cb(self.resp_executor, callback, result, label=label)

        try:
            io_exec.submit(_worker)
        except RuntimeError:
            return -1
        return seq

    def query_account_infos_async(self, callback: Callable[[list[XtAccountInfo]], None]) -> int:
        return self._submit_async_query(
            self.query_account_infos, callback, "query_account_infos_async"
        )

    def query_account_status_async(self, callback: Callable[[list[XtAccountStatus]], None]) -> int:
        return self._submit_async_query(
            self.query_account_status, callback, "query_account_status_async"
        )

    def query_stock_asset_async(
        self,
        account: StockAccount,
        callback: Callable[[XtAsset | None], None],
    ) -> int:
        return self._submit_async_query(
            lambda: self.query_stock_asset(account), callback, "query_stock_asset_async"
        )

    def query_stock_positions_async(
        self,
        account: StockAccount,
        callback: Callable[[list[XtPosition]], None],
    ) -> int:
        return self._submit_async_query(
            lambda: self.query_stock_positions(account), callback, "query_stock_positions_async"
        )

    def query_stock_orders_async(
        self,
        account: StockAccount,
        callback: Callable[[list[XtOrder]], None],
        cancelable_only: bool = False,
    ) -> int:
        return self._submit_async_query(
            lambda: self.query_stock_orders(account, cancelable_only=cancelable_only),
            callback,
            "query_stock_orders_async",
        )

    def query_stock_trades_async(
        self,
        account: StockAccount,
        callback: Callable[[list[XtTrade]], None],
    ) -> int:
        return self._submit_async_query(
            lambda: self.query_stock_trades(account), callback, "query_stock_trades_async"
        )

    # ======================== 同步报撤单 ========================

    def _resolve_sync_wait_ms(self, sync_wait_ms: int | None) -> int:
        return self.sync_wait_ms if sync_wait_ms is None else max(0, int(sync_wait_ms))

    def _build_order_payload(
        self,
        account: StockAccount,
        stock_code: str,
        order_type: int,
        order_volume: int,
        price_type: int,
        price: float,
        strategy_name: str,
        order_remark: str,
    ) -> dict[str, Any]:
        return {
            "account_id": account.account_id,
            "stock_code": stock_code,
            "order_type": int(order_type),
            "order_volume": int(order_volume),
            "price_type": int(price_type),
            "price": float(price),
            "strategy_name": strategy_name,
            "order_remark": order_remark,
        }

    def _post_cancel(self, body: dict[str, Any], op_name: str, detail: str) -> int:
        try:
            self.client.request_json(
                "POST",
                "/v1/orders/cancel",
                json_body=body,
                timeout=self.client.order_timeout,
            )
            return 0
        except BridgeError as exc:
            logger.warning("%s failed %s: %s", op_name, detail, exc)
            return -1

    def order_stock(
        self,
        account: StockAccount,
        stock_code: str,
        order_type: int,
        order_volume: int,
        price_type: int,
        price: float,
        strategy_name: str = "",
        order_remark: str = "",
        *,
        sync_wait_ms: int | None = None,
    ) -> int:
        payload = self._build_order_payload(
            account,
            stock_code,
            order_type,
            order_volume,
            price_type,
            price,
            strategy_name,
            order_remark,
        )
        try:
            data = self.client.place_order(
                payload, wait_ms=self._resolve_sync_wait_ms(sync_wait_ms)
            )
        except BridgeError as exc:
            logger.warning("order_stock rejected/failed: %s", exc)
            return -1

        order_id = int(data.get("order_id", -1))
        if order_id > 0:
            self.sse_consumer.record_submitted_order(account.account_id, order_id)
        return order_id

    def cancel_order_stock(self, account: StockAccount, order_id: int) -> int:
        return self._post_cancel(
            {"account_id": account.account_id, "order_id": int(order_id)},
            "cancel_order_stock",
            f"order_id={order_id}",
        )

    def cancel_order_stock_sysid(
        self,
        account: StockAccount,
        market: int | str,
        sysid: str,
    ) -> int:
        return self._post_cancel(
            {"account_id": account.account_id, "market": market, "order_sysid": str(sysid)},
            "cancel_order_stock_sysid",
            f"sysid={sysid}",
        )

    # ======================== 异步报撤单 ========================

    def _submit_async_op(
        self,
        work_fn: Callable[[int, str], Any],
        *,
        cb_method: str,
        pending: set[str],
        queued_map: dict[str, list[tuple[str, Any]]],
    ) -> int:
        io_exec = self._async_io_executor
        if not self.connected or io_exec is None:
            return -1

        seq = self._next_seq()
        client_req_id = uuid.uuid4().hex
        with self._async_order_lock:
            pending.add(client_req_id)

        def _worker() -> None:
            try:
                resp = work_fn(seq, client_req_id)
            except Exception:
                logger.exception("async worker for %s raised unexpectedly", cb_method)
                self._clear_pending(pending, queued_map, client_req_id)
                return
            self._dispatch_async_response(
                resp,
                client_req_id,
                cb_method=cb_method,
                pending=pending,
                queued_map=queued_map,
            )

        try:
            io_exec.submit(_worker)
        except RuntimeError:
            self._clear_pending(pending, queued_map, client_req_id)
            return -1
        return seq

    def order_stock_async(
        self,
        account: StockAccount,
        stock_code: str,
        order_type: int,
        order_volume: int,
        price_type: int,
        price: float,
        strategy_name: str = "",
        order_remark: str = "",
        *,
        sync_wait_ms: int | None = None,
    ) -> int:
        eff_wait_ms = self._resolve_sync_wait_ms(sync_wait_ms)
        base_payload = self._build_order_payload(
            account,
            stock_code,
            order_type,
            order_volume,
            price_type,
            price,
            strategy_name,
            order_remark,
        )

        def _run(seq: int, client_req_id: str) -> XtOrderResponse:
            payload = {"client_req_id": client_req_id, **base_payload}
            try:
                data = self.client.place_order(payload, wait_ms=eff_wait_ms)
                order_id = int(data.get("order_id", -1))
                if order_id > 0:
                    self.sse_consumer.record_submitted_order(account.account_id, order_id)
                err_msg = ""
            except BridgeError as exc:
                logger.warning("order_stock_async rejected/failed seq=%s: %s", seq, exc)
                raw_oid = exc.data.get("order_id") if isinstance(exc.data, dict) else None
                order_id = (
                    raw_oid
                    if isinstance(raw_oid, int) and not isinstance(raw_oid, bool) and raw_oid > 0
                    else -1
                )
                err_msg = exc.message
            except Exception as exc:
                logger.exception("order_stock_async unexpected error seq=%s", seq)
                order_id = -1
                err_msg = str(exc)

            resp = XtOrderResponse(
                account.account_id,
                order_id,
                strategy_name,
                order_remark,
                err_msg,
                seq,
            )
            resp.account_type = account.account_type
            return resp

        return self._submit_async_op(
            _run,
            cb_method="on_order_stock_async_response",
            pending=self._pending_async_orders,
            queued_map=self._queued_order_events,
        )

    def _submit_cancel_async(
        self,
        account: StockAccount,
        body: dict[str, Any],
        *,
        fallback_order_id: int,
        fallback_sysid: str,
        op_name: str,
    ) -> int:
        def _run(seq: int, client_req_id: str) -> XtCancelOrderResponse:
            try:
                resp_json = self.client.request_json(
                    "POST",
                    "/v1/orders/cancel",
                    json_body={**body, "client_req_id": client_req_id},
                    timeout=self.client.order_timeout,
                )
                data = resp_json.get("data") or {}
                cancel_result = 0
                order_id = int(data.get("order_id", fallback_order_id))
                order_sysid = str(data.get("order_sysid", fallback_sysid))
                err_msg = ""
            except BridgeError as exc:
                logger.warning("%s failed seq=%s: %s", op_name, seq, exc)
                cancel_result = -1
                order_id = fallback_order_id
                order_sysid = fallback_sysid
                err_msg = exc.message
            except Exception as exc:
                logger.exception("%s unexpected error seq=%s", op_name, seq)
                cancel_result = -1
                order_id = fallback_order_id
                order_sysid = fallback_sysid
                err_msg = str(exc)

            resp = XtCancelOrderResponse(
                account.account_id,
                cancel_result,
                order_id,
                order_sysid,
                seq,
                err_msg,
            )
            resp.account_type = account.account_type
            return resp

        return self._submit_async_op(
            _run,
            cb_method="on_cancel_order_stock_async_response",
            pending=self._pending_async_cancels,
            queued_map=self._queued_cancel_errors,
        )

    def cancel_order_stock_async(self, account: StockAccount, order_id: int) -> int:
        oid = int(order_id)
        return self._submit_cancel_async(
            account,
            {"account_id": account.account_id, "order_id": oid},
            fallback_order_id=oid,
            fallback_sysid="",
            op_name="cancel_order_stock_async",
        )

    def cancel_order_stock_sysid_async(
        self,
        account: StockAccount,
        market: int | str,
        sysid: str,
    ) -> int:
        sysid_str = str(sysid)
        return self._submit_cancel_async(
            account,
            {"account_id": account.account_id, "market": market, "order_sysid": sysid_str},
            fallback_order_id=-1,
            fallback_sysid=sysid_str,
            op_name="cancel_order_stock_sysid_async",
        )

    # ======================== 回调派发与保序 ========================

    def _sync_boot_id(self, boot_id: str) -> None:
        if boot_id != self._registered_boot_id:
            unregister_trader_instance(self._registered_boot_id)
            self._registered_boot_id = boot_id
            register_trader_instance(boot_id)

    def _invoke_cb_safe(self, handler: Callable[..., Any], *args: Any, label: str) -> None:
        try:
            handler(*args)
        except Exception:
            logger.exception("callback %s raised an exception", label)

    def _clear_pending(
        self,
        pending: set[str],
        queued_map: dict[str, list[tuple[str, Any]]],
        client_req_id: str,
    ) -> None:
        with self._async_order_lock:
            pending.discard(client_req_id)
            queued_map.pop(client_req_id, None)

    def _submit_cb(
        self,
        executor: ThreadPoolExecutor | None,
        handler: Callable[..., Any],
        *args: Any,
        label: str,
    ) -> None:
        if executor is None:
            return
        with contextlib.suppress(RuntimeError):
            executor.submit(self._invoke_cb_safe, handler, *args, label=label)

    def _dispatch_async_response(
        self,
        response: Any,
        client_req_id: str,
        *,
        cb_method: str,
        pending: set[str],
        queued_map: dict[str, list[tuple[str, Any]]],
    ) -> None:
        resp_exec = self.resp_executor
        if resp_exec is None:
            self._clear_pending(pending, queued_map, client_req_id)
            return

        def _deliver() -> None:
            cb = self.callback
            if cb is not None:
                self._invoke_cb_safe(getattr(cb, cb_method), response, label=cb_method)

            inline_events: list[tuple[str, Any]] = []
            with self._async_order_lock:
                pending.discard(client_req_id)
                queued = queued_map.pop(client_req_id, [])
                if queued and cb is not None:
                    if resp_exec is self.executor:
                        inline_events = queued
                    else:
                        for ev_name, ev_data in queued:
                            self._submit_cb(
                                self.executor,
                                getattr(cb, _ARG_CALLBACKS[ev_name]),
                                ev_data,
                                label=ev_name,
                            )

            if inline_events and cb is not None:
                for ev_name, ev_data in inline_events:
                    self._invoke_cb_safe(
                        getattr(cb, _ARG_CALLBACKS[ev_name]), ev_data, label=ev_name
                    )

        try:
            resp_exec.submit(_deliver)
        except RuntimeError:
            self._clear_pending(pending, queued_map, client_req_id)

    def _try_queue_async_event(self, event_name: str, data: Any, client_req_id: str) -> bool:
        if not client_req_id:
            return False
        if event_name in ("order_error", "stock_order", "stock_trade"):
            pending, queued_map = self._pending_async_orders, self._queued_order_events
        elif event_name == "cancel_error":
            pending, queued_map = self._pending_async_cancels, self._queued_cancel_errors
        else:
            return False

        with self._async_order_lock:
            if client_req_id not in pending:
                return False
            queued_map.setdefault(client_req_id, []).append((event_name, data))
            return True

    def _dispatch_event(self, event_name: str, data: Any, client_req_id: str = "") -> None:
        if event_name == "connected" and (cur_boot_id := self.client.boot_id):
            self._sync_boot_id(cur_boot_id)
        if self._try_queue_async_event(event_name, data, client_req_id):
            return

        cb = self.callback
        executor = self.executor
        if cb is None or executor is None:
            return

        if method_name := _NO_ARG_CALLBACKS.get(event_name):
            self._submit_cb(executor, getattr(cb, method_name), label=event_name)
        elif method_name := _ARG_CALLBACKS.get(event_name):
            self._submit_cb(executor, getattr(cb, method_name), data, label=event_name)

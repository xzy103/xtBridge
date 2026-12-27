"""大 QMT 内核交易域处理混入：REST 查询、报撤单、延迟回包、换日恢复与交易回调。"""

from __future__ import annotations

import collections
import contextlib
import datetime
import math
import sys
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, TypedDict

from .. import xtconstant as _xtconst
from . import mapper
from ._http import _PendingHttpAck, lru_put, parse_int, parse_json_object
from .registry import IdempotencyEntry, OrderRecord, OrderRegistry

if TYPE_CHECKING:
    from ._http import _Conn, _SseEvent
    from .audit import AuditLogger
    from .native_runner import NativeRunner
    from .server import KernelConfig

MAX_WAIT_MS = 5000
MAX_CANCEL_REQ_CACHE = 4096

_SH_BJ_PROTECTION_PRICE_TYPES: frozenset[int] = frozenset(
    {
        _xtconst.MARKET_SH_CONVERT_5_CANCEL,
        _xtconst.MARKET_SH_CONVERT_5_LIMIT,
        _xtconst.MARKET_PEER_PRICE_FIRST,
        _xtconst.MARKET_MINE_PRICE_FIRST,
    }
)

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


class _ParsedOrderRequest(TypedDict):
    client_req_id: str
    account_id: str
    stock_code: str
    order_type: int
    order_volume: int
    price_type: int
    price: float
    strategy_name: str
    order_remark: str
    wait_ms: int


class _AccountCancelSummary(TypedDict):
    total: int
    cancelled: list[int]
    queued: list[int]
    failed: list[dict[str, Any]]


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


def _with_client_req_id(mapped: Mapping[str, Any], rec: OrderRecord | None) -> dict[str, Any]:
    if rec is not None and rec.client_req_id:
        return {**mapped, "client_req_id": rec.client_req_id}
    return dict(mapped)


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


class _TraderMixin:
    """挂入 ``KernelServer`` 的股票交易域逻辑，与 HTTP/SSE 传输层职责解耦。"""

    if TYPE_CHECKING:
        config: KernelConfig
        account_ids: tuple[str, ...]
        _account_id_set: frozenset[str]
        _passorder_fn: Callable[..., Any] | None
        _cancel_fn: Callable[..., Any] | None
        _get_trade_detail_data_fn: Callable[..., Any] | None
        _now_fn: Callable[[], float]
        _mono_fn: Callable[[], float]
        _datetime_fn: Callable[[], datetime.datetime]
        logger: AuditLogger
        closed: bool
        boot_id: str
        active_ctx: Any
        trading_date: datetime.date
        trading_paused: bool
        native_runner: NativeRunner
        account_statuses: dict[str, int]
        registries: dict[str, OrderRegistry]
        event_seq: int
        sse_buffer: collections.deque[_SseEvent]
        sse_conns: set[_Conn]
        pending_http_acks: dict[tuple[str, int], list[_PendingHttpAck]]
        _last_callback_ts: dict[str, float]
        _last_asset_sigs: dict[str, tuple[Any, ...]]
        _last_status_emitted: dict[str, int]
        _last_position_sigs: dict[tuple[str, str], tuple[Any, ...]]
        _last_recovery_check_mono: float
        _cancel_req_by_order: collections.OrderedDict[tuple[str, int], str]
        _cancel_req_by_sysid: collections.OrderedDict[tuple[str, str], str]

        @property
        def bound_port(self) -> int: ...

        @property
        def _trader_callbacks_active(self) -> bool: ...

        def _send_ok(self, conn: _Conn, data: Any, *, close: bool) -> None: ...
        def _send_err(
            self,
            conn: _Conn,
            http_status: int,
            code: str,
            msg: str,
            *,
            close: bool,
            data: Any = None,
        ) -> None: ...
        def _parse_json_or_error(
            self, conn: _Conn, body: bytes, *, allow_empty: bool = False, close: bool
        ) -> dict[str, Any] | None: ...
        def _reject_if_read_only(self, conn: _Conn, *, close: bool) -> bool: ...
        def _check_account(self, account_id: str) -> str | None: ...
        def _validate_account_or_error(
            self, conn: _Conn, account_id: str, *, close: bool
        ) -> bool: ...
        def _close_conn(self, conn: _Conn) -> None: ...
        def broadcast_sse(self, event_name: str, payload: dict[str, Any]) -> int: ...

    # ======================== 交易查询与恢复 ========================

    def _get_order_record(self, account_id: str, order_id: int) -> OrderRecord | None:
        reg = self.registries.get(account_id)
        return reg.orders_by_id.get(order_id) if reg is not None and order_id > 0 else None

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
            order_id = parse_int(raw_order_id)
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
        if not self._validate_account_or_error(conn, account_id, close=close):
            return
        self._send_ok(conn, {"result": 0}, close=close)

    # ======================== 报单、撤单与风控管理 ========================

    @staticmethod
    def _parse_order_price(raw_price: Any, price_type: int) -> tuple[float | None, str | None]:
        if isinstance(raw_price, bool):
            return None, "price must be a number"
        try:
            price = float(raw_price)
        except (TypeError, ValueError):
            return None, "price must be a number"
        if not math.isfinite(price):
            return None, "price must be finite"
        if price_type == _xtconst.FIX_PRICE and price <= 0:
            return None, "price must > 0 for FIX_PRICE"
        return price, None

    @staticmethod
    def _parse_order_fields(
        req: dict[str, Any],
    ) -> tuple[tuple[str, int, int, int, float, int] | None, str | None]:
        stock_code = str(req.get("stock_code", "")).strip().upper()
        if not mapper.is_valid_stock_code(stock_code):
            return None, f"invalid stock_code: {stock_code!r}"

        order_type = parse_int(req.get("order_type"))
        if order_type is None:
            return None, "order_type must be an integer (23 or 24)"
        if order_type not in (_xtconst.STOCK_BUY, _xtconst.STOCK_SELL):
            return None, f"unsupported order_type for STOCK: {order_type}"

        order_volume = parse_int(req.get("order_volume"), reject_bool=True)
        if order_volume is None or order_volume <= 0:
            return None, "order_volume must be a positive integer"

        price_type = parse_int(req.get("price_type"))
        if price_type is None:
            return None, "price_type must be an integer"
        if price_type not in mapper.SUPPORTED_STOCK_PRICE_TYPES:
            return None, f"unsupported price_type for STOCK: {price_type}"

        price, price_err = _TraderMixin._parse_order_price(req.get("price", 0.0), price_type)
        if price is None:
            return None, price_err

        raw_wait = parse_int(req.get("wait_ms", 0))
        if raw_wait is None:
            return None, "wait_ms must be an integer"
        wait_ms = max(0, min(MAX_WAIT_MS, raw_wait))
        return (stock_code, order_type, order_volume, price_type, price, wait_ms), None

    def _parse_order_request(
        self, body: bytes
    ) -> tuple[_ParsedOrderRequest | None, str | None, str | None]:
        req, parse_err = parse_json_object(body)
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

        parsed, field_err = self._parse_order_fields(req)
        if parsed is None:
            return None, "INVALID_PARAM", field_err
        stock_code, order_type, order_volume, price_type, price, wait_ms = parsed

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
    ) -> float:
        """预热市价行情并补齐沪/北市价单保护限价，返回最终委托价。"""
        if price_type == _xtconst.FIX_PRICE:
            return price

        get_tick = getattr(self.active_ctx, "get_full_tick", None)
        if callable(get_tick):
            with contextlib.suppress(Exception):
                get_tick([stock_code])

        detail = self._get_instrument_detail_fast(stock_code)
        if (
            price <= 0.0
            and price_type in _SH_BJ_PROTECTION_PRICE_TYPES
            and stock_code.endswith((".SH", ".BJ"))
            and detail is not None
        ):
            stop_key = "UpStopPrice" if order_type == _xtconst.STOCK_BUY else "DownStopPrice"
            stop_price = mapper.clean_float(detail.get(stop_key))
            if stop_price > 0.0:
                return round(stop_price, 4)
        return price

    def _check_order_guard(self) -> tuple[str, str] | None:
        if self.config.read_only:
            return "READ_ONLY", "kernel is in read-only mode"
        if self.trading_paused:
            return "TRADING_PAUSED", "trading is paused by admin"
        return None

    def _check_order_preconditions(
        self, conn: _Conn, req: _ParsedOrderRequest, *, close: bool
    ) -> float | None:
        account_id = req["account_id"]
        if not self._ensure_recovered(account_id):
            self._send_err(
                conn,
                200,
                "ACCOUNT_NOT_READY",
                f"account {account_id} not ready or recovering "
                f"(status={self.account_statuses[account_id]})",
                close=close,
            )
            return None

        if self._passorder_fn is None or self.active_ctx is None:
            self._send_err(
                conn, 200, "QMT_API_ERROR", "passorder or ContextInfo unavailable", close=close
            )
            return None

        effective_price = self._resolve_order_price(
            req["stock_code"], req["order_type"], req["price_type"], req["price"]
        )
        if guard_err := self._check_order_guard():
            g_code, g_msg = guard_err
            self.logger.warning(
                f"order blocked by guard account={account_id} code={g_code} "
                f"stock={req['stock_code']} vol={req['order_volume']} msg={g_msg}"
            )
            self._record_idempotency_rejected(account_id, req["client_req_id"], -1, g_code, g_msg)
            self._send_err(conn, 200, g_code, g_msg, close=close)
            return None
        return effective_price

    def _handle_order_post(self, conn: _Conn, body: bytes, *, close: bool) -> None:
        req, err_code, err_msg = self._parse_order_request(body)
        if req is None:
            self._send_err(conn, 200, err_code or "INVALID_PARAM", err_msg or "", close=close)
            return

        account_id = req["account_id"]
        client_req_id = req["client_req_id"]
        wait_ms = req["wait_ms"]
        if self._handle_idempotent_order(conn, account_id, client_req_id, wait_ms, close=close):
            return

        effective_price = self._check_order_preconditions(conn, req, close=close)
        if effective_price is None:
            return

        reg = self.registries[account_id]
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

        assert self._passorder_fn is not None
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

    def _queue_cancel_without_sysid(
        self,
        conn: _Conn,
        account_id: str,
        reg: OrderRegistry,
        order_id: int,
        rec: OrderRecord | None,
        *,
        client_req_id: str,
        close: bool,
    ) -> None:
        if order_id <= 0:
            self._send_err(
                conn, 200, "INVALID_PARAM", "order_id or order_sysid required", close=close
            )
            return
        if rec is None:
            msg = f"order_id {order_id} not found"
            self._emit_cancel_error(account_id, order_id, -1, "", msg, client_req_id=client_req_id)
            self._send_err(conn, 200, "INVALID_PARAM", msg, close=close)
            return
        reg.enqueue_pending_cancel(order_id, self._mono_fn(), client_req_id=client_req_id)
        self.logger.info(f"cancel queued (pending sysid) account={account_id} order_id={order_id}")
        self._send_ok(conn, {"order_id": order_id, "order_sysid": "", "queued": True}, close=close)

    @staticmethod
    def _parse_cancel_order_id(raw_order_id: Any) -> tuple[int, bool]:
        if raw_order_id is None or not str(raw_order_id).strip():
            return -1, True
        parsed_oid = parse_int(raw_order_id)
        if parsed_oid is None:
            return -1, False
        return parsed_oid, True

    @staticmethod
    def _resolve_cancel_target(
        reg: OrderRegistry,
        order_id: int,
        order_sysid: str,
    ) -> tuple[int, str, OrderRecord | None]:
        if not order_sysid and order_id > 0:
            order_sysid = reg.get_sysid(order_id)
        if order_id <= 0 and order_sysid:
            order_id = reg.get_order_id_by_sysid(order_sysid)
        rec = reg.orders_by_id.get(order_id) if order_id > 0 else None
        return order_id, order_sysid, rec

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
        order_sysid = str(req.get("order_sysid", "")).strip()
        order_id, valid_oid = self._parse_cancel_order_id(req.get("order_id"))
        if not valid_oid:
            self._send_err(conn, 200, "INVALID_PARAM", "invalid order_id", close=close)
            return

        self._ensure_recovered(account_id)
        order_id, order_sysid, rec = self._resolve_cancel_target(reg, order_id, order_sysid)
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
            self._queue_cancel_without_sysid(
                conn, account_id, reg, order_id, rec, client_req_id=client_req_id, close=close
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
            lru_put(
                self._cancel_req_by_order,
                (account_id, order_id),
                client_req_id,
                MAX_CANCEL_REQ_CACHE,
            )
        if order_sysid:
            lru_put(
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

    # ======================== 延迟 HTTP 回包与换日重置 ========================

    def _resolve_http_acks_ok(
        self, account_id: str, order_id: int, payload: dict[str, Any]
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
        self._cancel_req_by_order.clear()
        self._cancel_req_by_sysid.clear()
        for aid, order_id in list(self.pending_http_acks):
            self._resolve_http_acks_error(
                aid, order_id, "BOOT_ID_MISMATCH", "trading day rolled over"
            )
        # 断开旧 SSE 连接，促使客户端带新 boot_id 重连并自动重置本地基线
        for conn in list(self.sse_conns):
            self._close_conn(conn)

    def _expire_single_http_ack(
        self,
        account_id: str,
        order_id: int,
        waiter: _PendingHttpAck,
    ) -> None:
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
            return
        payload = _order_ack_payload(
            order_id,
            rec.order_sysid if rec else "",
            rec.order_status if rec else _xtconst.ORDER_WAIT_REPORTING,
            wait_timeout=True,
        )
        self._record_idempotency_accepted(account_id, waiter.client_req_id, order_id, payload)
        self._send_ok(waiter.conn, payload, close=waiter.close)

    def _expire_http_acks(self, now_mono: float) -> None:
        for order_key, waiters in list(self.pending_http_acks.items()):
            account_id, order_id = order_key
            still_waiting: list[_PendingHttpAck] = []
            for waiter in waiters:
                if now_mono < waiter.deadline_mono:
                    still_waiting.append(waiter)
                else:
                    self._expire_single_http_ack(account_id, order_id, waiter)
            if still_waiting:
                self.pending_http_acks[order_key] = still_waiting
            else:
                self.pending_http_acks.pop(order_key, None)

    # ======================== 大 QMT 原生交易回调入口 ========================

    def _begin_trader_callback(self, cb_name: str, ctx: Any, *args: Any) -> bool:
        if self.closed:
            return False
        self.active_ctx = ctx
        self.native_runner.dispatch_callback(cb_name, ctx, *args)
        return self._trader_callbacks_active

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

    def _process_pending_cancel_on_order(
        self, reg: OrderRegistry, order_id: int, order_sysid: str, order_status: int
    ) -> None:
        # 避免对终态废单的合成 xt... sysid 发起无效 cancel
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
                pc.account_id, order_id, pc.market, order_sysid, client_req_id=pc.client_req_id
            )

    def _resolve_acks_on_order(
        self,
        acct_id: str,
        reg: OrderRegistry,
        rec: OrderRecord | None,
        mapped: mapper.OrderDict,
    ) -> None:
        order_id = mapped["order_id"]
        order_sysid = mapped["order_sysid"]
        order_status = mapped["order_status"]
        cached_idem = (
            reg.get_idempotency(rec.client_req_id)
            if rec is not None and rec.client_req_id
            else None
        )
        if (acct_id, order_id) not in self.pending_http_acks and not (
            cached_idem is not None and cached_idem.state == "waiting"
        ):
            return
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

    def on_account_callback(self, ctx: Any, account_info: Any) -> None:
        if not self._begin_trader_callback("account_callback", ctx, account_info):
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
            elif status_val == _xtconst.ACCOUNT_STATUS_OK:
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
        if not self._begin_trader_callback("order_callback", ctx, order_info):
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

            self._process_pending_cancel_on_order(
                reg, mapped["order_id"], mapped["order_sysid"], mapped["order_status"]
            )
            rec = reg.orders_by_id.get(mapped["order_id"])
            self._resolve_acks_on_order(acct_id, reg, rec, mapped)
            self.broadcast_sse("stock_order", _with_client_req_id(mapped, rec))
        except Exception as exc:
            self.logger.error(f"on_order_callback error: {exc}")

    def on_deal_callback(self, ctx: Any, deal_info: Any) -> None:
        if not self._begin_trader_callback("deal_callback", ctx, deal_info):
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
        if not self._begin_trader_callback("position_callback", ctx, position_info):
            return
        try:
            acct_id = self._resolve_obj_account(position_info)
            if acct_id is None:
                return
            self._last_callback_ts["position"] = self._now_fn()
            mapped = mapper.map_position(position_info)
            if not mapped["account_id"]:
                mapped["account_id"] = acct_id
            sig = tuple(mapped[k] for k in _POSITION_SIG_KEYS)
            pos_key = (acct_id, mapped["stock_code"])
            if self._last_position_sigs.get(pos_key) != sig:
                self._last_position_sigs[pos_key] = sig
                self.broadcast_sse("stock_position", mapped)
        except Exception as exc:
            self.logger.error(f"on_position_callback error: {exc}")

    def on_order_error_callback(self, ctx: Any, pass_order_info: Any, msg: str = "") -> None:
        if not self._begin_trader_callback("orderError_callback", ctx, pass_order_info, msg):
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
        if not self._begin_trader_callback("cancelError_callback", ctx, cancel_info, msg):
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

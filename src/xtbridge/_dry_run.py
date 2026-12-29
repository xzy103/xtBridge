"""离线 ``dry-run`` 仿真大 QMT 网关（Python API + CLI，顶层零第三方依赖）。

在无需启动真实大 QMT 客户端的前提下，于本地单线程宿主上驱动真实的 ``xtbridge.kernel``，
支持多账号股票资金/持仓/成交闭环模拟、远程 ``xtdata`` 仿真行情与异常演练（如内核重启）。
"""

from __future__ import annotations

import argparse
import atexit
import contextlib
import datetime
import queue
import signal
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from . import __version__, _config, _state
from . import xtconstant as _xtconst
from ._common import drain_queue, normalize_account_ids, normalize_allowed_ips
from ._dry_run_data import (
    DEFAULT_DRY_RUN_PRICE as DEFAULT_DRY_RUN_PRICE,
)
from ._dry_run_data import (
    DryRunXtDataBackend as DryRunXtDataBackend,
)
from ._dry_run_data import split_stock_code
from .kernel import RUNTIMES_ATTR, KernelServer, mount
from .kernel.mapper import BROKER_PRICE_TYPE_TO_MINI, TERMINAL_ORDER_STATUSES

DEFAULT_DRY_RUN_PORT = 18766
DEFAULT_DRY_RUN_ACCOUNT = "8880001"
DEFAULT_DRY_RUN_CASH = 1_000_000.0
DEFAULT_DRY_RUN_ALLOWED_IPS: tuple[str, ...] = ("127.0.0.1",)
DEFAULT_COMMISSION_RATE = 0.0003

_MINI_TO_BROKER_PRICE_TYPE: dict[int, int] = {
    mini_pt: broker_pt for broker_pt, mini_pt in BROKER_PRICE_TYPE_TO_MINI.items()
}


def _mini_to_broker_price_type(pr_type: int) -> int:
    return _MINI_TO_BROKER_PRICE_TYPE.get(pr_type, pr_type)


@dataclass
class _SimAccount:
    m_strAccountID: str
    m_nBrokerType: int = 2
    m_strStatus: str = "登录成功"
    m_dAvailable: float = DEFAULT_DRY_RUN_CASH
    m_dFrozenCash: float = 0.0
    m_dInstrumentValue: float = 0.0
    m_dBalance: float = DEFAULT_DRY_RUN_CASH
    m_dFetchBalance: float = DEFAULT_DRY_RUN_CASH
    m_nPlatformID: int = 0
    m_nAccountClassification: int = 0


@dataclass
class _SimOrderTag:
    m_strStrategyName: str = ""
    m_strRemark: str = ""


@dataclass
class _SimOrder:
    m_strAccountID: str
    m_strInstrumentID: str
    m_strExchangeID: str
    m_strOrderSysID: str
    m_nOpType: int
    m_nOffsetFlag: int
    m_nDirection: int
    m_nOrderPriceType: int
    m_dLimitPrice: float
    m_nVolumeTotalOriginal: int
    m_nVolumeTraded: int = 0
    m_dTradedPrice: float = 0.0
    m_nOrderStatus: int = _xtconst.ORDER_REPORTED
    m_strInsertDate: str = ""
    m_strInsertTime: str = ""
    m_strCancelInfo: str = ""
    m_strErrorMsg: str = ""
    m_strOptName: str = "限价买入"
    m_strRemark: str = ""
    m_strInstrumentName: str = ""
    m_xtTag: _SimOrderTag | None = None
    _frozen_cash_remaining: float = 0.0
    _exec_price: float = 0.0

    @property
    def stock_code(self) -> str:
        return f"{self.m_strInstrumentID}.{self.m_strExchangeID}"


@dataclass
class _SimPosition:
    m_strAccountID: str
    m_strInstrumentID: str
    m_strExchangeID: str
    m_nVolume: int
    m_nCanUseVolume: int
    m_dOpenPrice: float
    m_dMarketValue: float = 0.0
    m_nFrozenVolume: int = 0
    m_nOnRoadVolume: int = 0
    m_nYesterdayVolume: int = 0
    m_dAvgOpenPrice: float = 0.0
    m_nDirection: int = _xtconst.DIRECTION_FLAG_LONG
    m_dLastPrice: float = 0.0
    m_dProfitRate: float = 0.0
    m_strStockHolder: str = "A000000001"
    m_strInstrumentName: str = ""
    m_dFloatProfit: float = 0.0
    m_dPositionProfit: float = 0.0
    m_strOpenDate: str = ""


@dataclass
class _SimDeal:
    m_strAccountID: str
    m_strInstrumentID: str
    m_strExchangeID: str
    m_nOpType: int
    m_nOffsetFlag: int
    m_nDirection: int
    m_strTradeID: str
    m_strTradeDate: str
    m_strTradeTime: str
    m_dPrice: float
    m_nVolume: int
    m_dTradeAmount: float
    m_strOrderSysID: str
    m_strRemark: str = ""
    m_dCommission: float = 0.0
    m_strInstrumentName: str = ""
    m_xtTag: _SimOrderTag | None = None


@dataclass
class _SimPassorderArguments:
    accountID: str
    orderCode: str
    opType: int
    prType: int
    modelPrice: float
    modelVolume: float
    strategyName: str
    orderType: int = 2_147_483_647
    currentTime: int = 9_223_372_036_854_775_807


@dataclass
class _SimContextInfo:
    xtdata_backend: DryRunXtDataBackend
    account_id: str = ""
    account_ids: list[str] = field(default_factory=list)

    def set_account(self, account_id: str) -> None:
        self.account_id = account_id
        if account_id not in self.account_ids:
            self.account_ids.append(account_id)

    def run_time(self, func_name: str, interval: str, start_time: str, market: str) -> None:
        del func_name, interval, start_time, market

    def get_full_tick(self, code_list: Sequence[str]) -> dict[str, Any]:
        return self.xtdata_backend.get_full_tick(code_list)

    def get_instrumentdetail(self, stock_code: str) -> dict[str, Any]:
        return self.xtdata_backend.get_instrument_detail(stock_code)


class MockQmt:
    """离线仿真大 QMT 内核实例与控制句柄。

    通过 ``xtbridge.mock_qmt(...)`` 启动，进程退出时由 ``atexit`` 自动释放，
    也可显式调用 ``close()`` 提前停止。
    """

    def __init__(
        self,
        account_ids: str | Sequence[str] = DEFAULT_DRY_RUN_ACCOUNT,
        *,
        port: int = 0,
        token: str = "",
        allowed_ips: Sequence[str] | None = None,
        read_only: bool = False,
        cash: float | Mapping[str, float] = DEFAULT_DRY_RUN_CASH,
        positions: (
            Sequence[Mapping[str, Any]] | Mapping[str, Sequence[Mapping[str, Any]]] | None
        ) = None,
        prices: Mapping[str, float] | None = None,
        auto_fill: bool = True,
        commission_rate: float = DEFAULT_COMMISSION_RATE,
        t_plus_one: bool = False,
        poll_interval_sec: float = 0.01,
        order_delay_sec: float = 0.02,
        cancel_delay_sec: float = 0.02,
        initial_dt: datetime.datetime | None = None,
        _register: bool = True,
    ) -> None:
        self.account_ids: tuple[str, ...] = normalize_account_ids(account_ids)
        self.requested_port = int(port)
        self.token = str(token)
        raw_allowed_ips = DEFAULT_DRY_RUN_ALLOWED_IPS if allowed_ips is None else allowed_ips
        self.allowed_ips: list[str] = sorted(normalize_allowed_ips(raw_allowed_ips))
        self.read_only = bool(read_only)
        self.auto_fill = bool(auto_fill)
        self.commission_rate = max(0.0, float(commission_rate))
        self.t_plus_one = bool(t_plus_one)
        self.poll_interval_sec = max(0.002, float(poll_interval_sec))
        self.order_delay_sec = max(0.0, float(order_delay_sec))
        self.cancel_delay_sec = max(0.0, float(cancel_delay_sec))
        self._register = bool(_register)
        self._registered = False
        self._clock_dt: datetime.datetime | None = initial_dt

        self.xtdata_backend = DryRunXtDataBackend(prices=prices)
        self.ctx = _SimContextInfo(xtdata_backend=self.xtdata_backend)

        self._accounts: dict[str, _SimAccount] = {}
        self._positions: dict[str, dict[str, _SimPosition]] = {}
        self._orders: dict[str, list[_SimOrder]] = {}
        self._deals: dict[str, list[_SimDeal]] = {}
        self._init_accounts(cash, positions)

        self._reject_msg: str | None = None
        self._reject_once_msg: str | None = None
        self._sysid_seq = 100000
        self._trade_seq = 500000
        self._scheduled: list[tuple[float, Callable[[], None]]] = []
        self._actions: queue.Queue[Callable[[], None]] = queue.Queue()
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._start_error: BaseException | None = None
        self._thread: threading.Thread | None = None
        self._globals: dict[str, Any] = {}
        self._closed = False
        self._started = False
        self._atexit_registered = False

        self.server: KernelServer | None = None
        self.host: str = "127.0.0.1"
        self.port: int = 0
        self.url: str = ""

    def _init_accounts(
        self,
        cash: float | Mapping[str, float],
        positions: (Sequence[Mapping[str, Any]] | Mapping[str, Sequence[Mapping[str, Any]]] | None),
    ) -> None:
        for idx, aid in enumerate(self.account_ids):
            init_cash = (
                float(cash.get(aid, DEFAULT_DRY_RUN_CASH))
                if isinstance(cash, Mapping)
                else float(cash)
            )
            self._accounts[aid] = _SimAccount(
                m_strAccountID=aid,
                m_dAvailable=init_cash,
                m_dBalance=init_cash,
                m_dFetchBalance=init_cash,
            )
            self._positions[aid] = {}
            self._orders[aid] = []
            self._deals[aid] = []

            if isinstance(positions, Mapping):
                pos_items: Sequence[Mapping[str, Any]] = positions.get(aid, ())
            elif positions is not None and idx == 0:
                pos_items = positions
            else:
                pos_items = ()

            for item in pos_items:
                self._add_initial_position(aid, item)
            self._recalc_account(aid)

    def _add_initial_position(self, account_id: str, item: Mapping[str, Any]) -> None:
        code = str(item.get("stock_code", "")).strip().upper()
        if not code:
            return
        inst, exch = split_stock_code(code)
        vol = int(item.get("volume", 0))
        can_use = int(item.get("can_use_volume", vol))
        avg_price = float(item.get("avg_price", self.xtdata_backend.get_price(code)))
        if "last_price" in item:
            self.xtdata_backend.set_price(code, float(item["last_price"]))
        elif not self.xtdata_backend.has_price(code):
            self.xtdata_backend.set_price(code, avg_price)
        self._positions[account_id][code] = _SimPosition(
            m_strAccountID=account_id,
            m_strInstrumentID=inst,
            m_strExchangeID=exch,
            m_nVolume=vol,
            m_nCanUseVolume=can_use,
            m_dOpenPrice=avg_price,
            m_dAvgOpenPrice=avg_price,
            m_nYesterdayVolume=can_use,
            m_strInstrumentName=f"仿真_{code}",
        )

    def _recalc_account(self, account_id: str) -> None:
        acct = self._accounts[account_id]
        total_mv = 0.0
        for code, pos in self._positions[account_id].items():
            last_price = self.xtdata_backend.get_price(code)
            pos.m_dLastPrice = last_price
            pos.m_dMarketValue = round(pos.m_nVolume * last_price, 2)
            cost = pos.m_dOpenPrice * pos.m_nVolume
            pos.m_dFloatProfit = round(pos.m_dMarketValue - cost, 2)
            pos.m_dPositionProfit = pos.m_dFloatProfit
            pos.m_dProfitRate = round((pos.m_dFloatProfit / cost), 6) if cost > 0 else 0.0
            total_mv += pos.m_dMarketValue
        acct.m_dInstrumentValue = round(total_mv, 2)
        acct.m_dAvailable = round(max(0.0, acct.m_dAvailable), 2)
        acct.m_dFrozenCash = round(max(0.0, acct.m_dFrozenCash), 2)
        acct.m_dBalance = round(acct.m_dAvailable + acct.m_dFrozenCash + acct.m_dInstrumentValue, 2)
        acct.m_dFetchBalance = acct.m_dAvailable

    @property
    def boot_id(self) -> str:
        return self.server.boot_id if self.server is not None else ""

    def _next_sysid(self) -> str:
        self._sysid_seq += 1
        return str(self._sysid_seq)

    def _next_trade_id(self) -> str:
        self._trade_seq += 1
        return f"DRY{self._trade_seq}"

    def _now_dt(self) -> datetime.datetime:
        return self._clock_dt if self._clock_dt is not None else datetime.datetime.now()

    def _now_ts(self) -> float:
        return self._clock_dt.timestamp() if self._clock_dt is not None else time.time()

    def _schedule_on_poll(self, delay_sec: float, fn: Callable[[], None]) -> None:
        self._scheduled.append((time.monotonic() + max(0.0, delay_sec), fn))

    def _run_on_poll(self, fn: Callable[[], Any], timeout: float = 5.0) -> Any:
        done = threading.Event()
        box: list[Any] = []
        err_box: list[BaseException] = []

        def _wrapped() -> None:
            try:
                box.append(fn())
            except BaseException as exc:
                err_box.append(exc)
            finally:
                done.set()

        self._actions.put(_wrapped)
        if not done.wait(timeout=timeout):
            raise TimeoutError("dry-run poll thread did not respond in time")
        if err_box:
            raise err_box[0]
        return box[0] if box else None

    def _find_order(self, account_id: str, order_sysid: str) -> _SimOrder | None:
        return next(
            (o for o in self._orders.get(account_id, ()) if o.m_strOrderSysID == order_sysid),
            None,
        )

    def _new_order(
        self,
        *,
        account_id: str,
        stock_code: str,
        order_sysid: str,
        op_type: int,
        broker_pt: int,
        limit_price: float,
        volume: int,
        status: int,
        strategy_name: str,
        user_order_id: str,
        error_msg: str = "",
        frozen_cash: float = 0.0,
        exec_price: float = 0.0,
    ) -> _SimOrder:
        inst, exch = split_stock_code(stock_code)
        now_dt = self._now_dt()
        is_buy = op_type == _xtconst.STOCK_BUY
        return _SimOrder(
            m_strAccountID=account_id,
            m_strInstrumentID=inst,
            m_strExchangeID=exch,
            m_strOrderSysID=order_sysid,
            m_nOpType=op_type,
            m_nOffsetFlag=(_xtconst.OFFSET_FLAG_OPEN if is_buy else _xtconst.OFFSET_FLAG_CLOSE),
            m_nDirection=_xtconst.DIRECTION_FLAG_LONG,
            m_nOrderPriceType=broker_pt,
            m_dLimitPrice=limit_price,
            m_nVolumeTotalOriginal=volume,
            m_nOrderStatus=status,
            m_strInsertDate=now_dt.strftime("%Y%m%d"),
            m_strInsertTime=now_dt.strftime("%H%M%S"),
            m_strCancelInfo=error_msg,
            m_strErrorMsg=error_msg,
            m_strOptName="限价买入" if is_buy else "限价卖出",
            m_strRemark=user_order_id,
            m_strInstrumentName=f"仿真_{stock_code}",
            m_xtTag=_SimOrderTag(m_strStrategyName=strategy_name, m_strRemark=user_order_id),
            _frozen_cash_remaining=frozen_cash,
            _exec_price=exec_price,
        )

    def _emit_reject(
        self,
        *,
        account_id: str,
        stock_code: str,
        op_type: int,
        broker_pt: int,
        price: float,
        volume: int,
        strategy_name: str,
        user_order_id: str,
        msg: str,
        ctx: Any,
    ) -> None:
        pass_args = _SimPassorderArguments(
            accountID=account_id,
            orderCode=stock_code,
            opType=op_type,
            prType=broker_pt,
            modelPrice=price,
            modelVolume=float(volume),
            strategyName=user_order_id,
        )
        junk = self._new_order(
            account_id=account_id,
            stock_code=stock_code,
            order_sysid=f"xt{self._next_sysid()}",
            op_type=op_type,
            broker_pt=broker_pt,
            limit_price=price,
            volume=volume,
            status=_xtconst.ORDER_JUNK,
            strategy_name=strategy_name,
            user_order_id=user_order_id,
            error_msg=msg,
        )

        def _fire() -> None:
            self._globals["orderError_callback"](ctx, pass_args, msg)
            if (acct_orders := self._orders.get(account_id)) is not None:
                acct_orders.append(junk)
            self._globals["order_callback"](ctx, junk)

        self._schedule_on_poll(self.order_delay_sec, _fire)

    def _settle_buy_fill(
        self,
        order: _SimOrder,
        acct: _SimAccount,
        code: str,
        qty: int,
        remaining: int,
        price: float,
        amount: float,
        commission: float,
        is_complete: bool,
    ) -> None:
        actual_cost = amount + commission
        if is_complete:
            released = order._frozen_cash_remaining
            order._frozen_cash_remaining = 0.0
        else:
            released = round(order._frozen_cash_remaining * (qty / remaining), 2)
            order._frozen_cash_remaining = max(
                0.0, round(order._frozen_cash_remaining - released, 2)
            )
        acct.m_dFrozenCash = max(0.0, round(acct.m_dFrozenCash - released, 2))
        acct.m_dAvailable = round(acct.m_dAvailable + released - actual_cost, 2)

        account_id = order.m_strAccountID
        pos_map = self._positions[account_id]
        pos = pos_map.get(code)
        if pos is None:
            pos_map[code] = _SimPosition(
                m_strAccountID=account_id,
                m_strInstrumentID=order.m_strInstrumentID,
                m_strExchangeID=order.m_strExchangeID,
                m_nVolume=qty,
                m_nCanUseVolume=0 if self.t_plus_one else qty,
                m_dOpenPrice=price,
                m_dAvgOpenPrice=price,
                m_dMarketValue=amount,
                m_nYesterdayVolume=0,
                m_dLastPrice=price,
                m_strInstrumentName=f"仿真_{code}",
            )
            return
        total_vol = pos.m_nVolume + qty
        new_avg = round((pos.m_dOpenPrice * pos.m_nVolume + price * qty) / total_vol, 4)
        pos.m_nVolume = total_vol
        if not self.t_plus_one:
            pos.m_nCanUseVolume += qty
        pos.m_dOpenPrice = new_avg
        pos.m_dAvgOpenPrice = new_avg

    def _settle_sell_fill(
        self,
        acct: _SimAccount,
        account_id: str,
        code: str,
        qty: int,
        amount: float,
        commission: float,
    ) -> _SimPosition | None:
        closed_pos: _SimPosition | None = None
        pos_map = self._positions[account_id]
        pos = pos_map.get(code)
        if pos is not None:
            pos.m_nFrozenVolume = max(0, pos.m_nFrozenVolume - qty)
            pos.m_nVolume = max(0, pos.m_nVolume - qty)
            if pos.m_nVolume == 0:
                pos.m_nCanUseVolume = 0
                pos.m_dMarketValue = 0.0
                pos.m_dFloatProfit = 0.0
                pos.m_dPositionProfit = 0.0
                pos.m_dProfitRate = 0.0
                closed_pos = pos_map.pop(code, None)
        acct.m_dAvailable = round(acct.m_dAvailable + amount - commission, 2)
        return closed_pos

    def _apply_fill_on_poll(
        self,
        order: _SimOrder,
        fill_volume: int,
        fill_price: float,
        ctx: Any,
    ) -> bool:
        if order.m_nOrderStatus in TERMINAL_ORDER_STATUSES:
            return False
        remaining = order.m_nVolumeTotalOriginal - order.m_nVolumeTraded
        if remaining <= 0:
            return False
        qty = min(remaining, max(1, int(fill_volume)))
        price = float(fill_price) if fill_price > 0 else order._exec_price
        account_id = order.m_strAccountID
        code = order.stock_code
        acct = self._accounts[account_id]
        amount = round(price * qty, 2)
        commission = round(amount * self.commission_rate, 2)

        prev_traded = order.m_nVolumeTraded
        new_traded = prev_traded + qty
        order.m_dTradedPrice = round(
            (order.m_dTradedPrice * prev_traded + price * qty) / new_traded, 4
        )
        order.m_nVolumeTraded = new_traded
        is_complete = new_traded >= order.m_nVolumeTotalOriginal
        order.m_nOrderStatus = _xtconst.ORDER_SUCCEEDED if is_complete else _xtconst.ORDER_PART_SUCC

        closed_pos: _SimPosition | None = None
        if order.m_nOpType == _xtconst.STOCK_BUY:
            self._settle_buy_fill(
                order, acct, code, qty, remaining, price, amount, commission, is_complete
            )
        else:
            closed_pos = self._settle_sell_fill(acct, account_id, code, qty, amount, commission)

        self._recalc_account(account_id)
        now_dt = self._now_dt()
        deal = _SimDeal(
            m_strAccountID=account_id,
            m_strInstrumentID=order.m_strInstrumentID,
            m_strExchangeID=order.m_strExchangeID,
            m_nOpType=order.m_nOpType,
            m_nOffsetFlag=order.m_nOffsetFlag,
            m_nDirection=_xtconst.DIRECTION_FLAG_LONG,
            m_strTradeID=self._next_trade_id(),
            m_strTradeDate=now_dt.strftime("%Y%m%d"),
            m_strTradeTime=now_dt.strftime("%H%M%S"),
            m_dPrice=price,
            m_nVolume=qty,
            m_dTradeAmount=amount,
            m_strOrderSysID=order.m_strOrderSysID,
            m_strRemark=order.m_strRemark,
            m_dCommission=commission,
            m_strInstrumentName=order.m_strInstrumentName,
            m_xtTag=order.m_xtTag,
        )
        self._deals[account_id].append(deal)

        self._globals["order_callback"](ctx, order)
        self._globals["deal_callback"](ctx, deal)
        self._globals["account_callback"](ctx, acct)
        updated_pos = self._positions[account_id].get(code) or closed_pos
        if updated_pos is not None:
            self._globals["position_callback"](ctx, updated_pos)
        return True

    def _consume_reject_reason(self) -> str | None:
        if self._reject_once_msg is not None:
            reason = self._reject_once_msg
            self._reject_once_msg = None
            return reason
        return self._reject_msg

    def _freeze_for_order(
        self,
        account_id: str,
        acct: _SimAccount,
        code: str,
        op_type: int,
        exec_price: float,
        volume: int,
    ) -> tuple[float, str | None]:
        if op_type == _xtconst.STOCK_BUY:
            need = round(exec_price * volume * (1.0 + self.commission_rate), 2)
            if acct.m_dAvailable + 1e-6 < need:
                return 0.0, f"可用资金不足: 需要 {need:.2f}, 可用 {acct.m_dAvailable:.2f}"
            acct.m_dAvailable = round(acct.m_dAvailable - need, 2)
            acct.m_dFrozenCash = round(acct.m_dFrozenCash + need, 2)
            self._recalc_account(account_id)
            return need, None

        pos = self._positions[account_id].get(code)
        if pos is None or pos.m_nCanUseVolume < volume:
            avail_vol = pos.m_nCanUseVolume if pos is not None else 0
            return 0.0, f"可用持仓不足: 卖出 {volume}, 可用 {avail_vol}"
        pos.m_nCanUseVolume -= volume
        pos.m_nFrozenVolume += volume
        return 0.0, None

    def _handle_passorder(
        self,
        op_type: int,
        order_type: int,
        account_id: str,
        stock_code: str,
        pr_type: int,
        price: float,
        volume: int,
        strategy_name: str,
        quick_trade: int,
        user_order_id: str,
        ctx: Any,
    ) -> int:
        del order_type, quick_trade
        code = stock_code.strip().upper()
        broker_pt = _mini_to_broker_price_type(pr_type)
        exec_price = float(price) if price > 0 else self.xtdata_backend.get_price(code)

        def _reject(msg: str) -> int:
            self._emit_reject(
                account_id=account_id,
                stock_code=code,
                op_type=op_type,
                broker_pt=broker_pt,
                price=exec_price,
                volume=volume,
                strategy_name=strategy_name,
                user_order_id=user_order_id,
                msg=msg,
                ctx=ctx,
            )
            return 0

        if (reject_reason := self._consume_reject_reason()) is not None:
            return _reject(reject_reason)

        acct = self._accounts.get(account_id)
        if acct is None:
            return _reject(f"未知账号: {account_id}")

        frozen_cash, freeze_err = self._freeze_for_order(
            account_id, acct, code, op_type, exec_price, volume
        )
        if freeze_err is not None:
            return _reject(freeze_err)

        order = self._new_order(
            account_id=account_id,
            stock_code=code,
            order_sysid=self._next_sysid(),
            op_type=op_type,
            broker_pt=broker_pt,
            limit_price=exec_price,
            volume=volume,
            status=_xtconst.ORDER_REPORTED,
            strategy_name=strategy_name,
            user_order_id=user_order_id,
            frozen_cash=frozen_cash,
            exec_price=exec_price,
        )

        def _emit_report() -> None:
            self._orders[account_id].append(order)
            self._globals["order_callback"](ctx, order)
            self._globals["account_callback"](ctx, acct)
            if self.auto_fill:
                self._apply_fill_on_poll(order, volume, exec_price, ctx)

        self._schedule_on_poll(self.order_delay_sec, _emit_report)
        return 0

    def _handle_cancel(self, order_sysid: str, account_id: str, account_type: str, ctx: Any) -> Any:
        del account_type
        target = self._find_order(account_id, order_sysid)
        if target is None or target.m_nOrderStatus in TERMINAL_ORDER_STATUSES:
            return False

        def _emit_cancel() -> None:
            if target.m_nOrderStatus in TERMINAL_ORDER_STATUSES:
                return
            rem_vol = target.m_nVolumeTotalOriginal - target.m_nVolumeTraded
            target.m_nOrderStatus = (
                _xtconst.ORDER_PART_CANCEL
                if target.m_nVolumeTraded > 0
                else _xtconst.ORDER_CANCELED
            )
            acct = self._accounts[account_id]
            if target.m_nOpType == _xtconst.STOCK_BUY:
                released = target._frozen_cash_remaining
                target._frozen_cash_remaining = 0.0
                acct.m_dFrozenCash = max(0.0, round(acct.m_dFrozenCash - released, 2))
                acct.m_dAvailable = round(acct.m_dAvailable + released, 2)
                self._recalc_account(account_id)
            elif (pos := self._positions[account_id].get(target.stock_code)) is not None:
                release_qty = min(pos.m_nFrozenVolume, rem_vol)
                pos.m_nFrozenVolume -= release_qty
                pos.m_nCanUseVolume += release_qty
                self._globals["position_callback"](ctx, pos)
            self._globals["order_callback"](ctx, target)
            self._globals["account_callback"](ctx, acct)

        self._schedule_on_poll(self.cancel_delay_sec, _emit_cancel)
        return True

    def _handle_get_trade_detail_data(
        self, account_id: str, account_type: str, data_type: str
    ) -> list[Any]:
        del account_type
        acct = self._accounts.get(account_id)
        if acct is None:
            return []
        match data_type:
            case "account":
                return [acct]
            case "position":
                return list(self._positions[account_id].values())
            case "order":
                return list(self._orders[account_id])
            case "deal":
                return list(self._deals[account_id])
            case _:
                return []

    def _mount_and_init(self) -> None:
        prev_server = self.server
        self._globals = {
            "passorder": self._handle_passorder,
            "cancel": self._handle_cancel,
            "get_trade_detail_data": self._handle_get_trade_detail_data,
        }
        mount(
            self._globals,
            account_ids=self.account_ids,
            version=__version__,
            port=self.requested_port,
            token=self.token,
            allowed_ips=self.allowed_ips,
            read_only=self.read_only,
            skip_upgrade=True,
            _reloaded=True,
            enable_audit_log=False,
            audit_echo=False,
            xtdata_provider=lambda: self.xtdata_backend,
            now_fn=self._now_ts,
            datetime_fn=self._now_dt,
        )
        if prev_server is not None and not prev_server.closed and self.requested_port == 0:
            prev_server.close()
        self._globals["init"](self.ctx)
        self.server = self._globals["_xtbridge_get_runtime"]()
        if self.server is not None:
            self.port = self.server.bound_port
            self.url = f"http://{self.host}:{self.port}"

    def _run_loop(self) -> None:
        try:
            self._mount_and_init()
        except BaseException as exc:
            self._start_error = exc
            self._ready_event.set()
            return
        self._ready_event.set()

        try:
            while not self._stop_event.is_set():
                for action in drain_queue(self._actions):
                    action()

                now = time.monotonic()
                if self._scheduled:
                    due = [fn for ts, fn in self._scheduled if ts <= now]
                    self._scheduled = [(ts, fn) for ts, fn in self._scheduled if ts > now]
                    for fn in due:
                        fn()

                self._globals["poll_io"](self.ctx)
                self._stop_event.wait(self.poll_interval_sec)
        finally:
            if "stop" in self._globals:
                self._globals["stop"](self.ctx)
            runtimes = getattr(sys, RUNTIMES_ATTR, None)
            if isinstance(runtimes, dict):
                for k in [k for k, v in runtimes.items() if v is self.server]:
                    runtimes.pop(k, None)

    def start(self) -> MockQmt:
        if self._started:
            return self
        self._closed = False
        self._start_error = None
        self._stop_event.clear()
        self._ready_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="xtbridge-mock-qmt",
            daemon=True,
        )
        self._thread.start()
        if not self._ready_event.wait(timeout=5.0):
            self._stop_event.set()
            raise RuntimeError("仿真大 QMT 内核启动超时")
        if self._start_error is not None:
            self._stop_event.set()
            raise self._start_error
        self._started = True

        if self._register:
            _register_mock(self)
            self._registered = True

        if not self._atexit_registered:
            atexit.register(self._atexit_cleanup)
            self._atexit_registered = True
        return self

    def _atexit_cleanup(self) -> None:
        with contextlib.suppress(Exception):
            self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._atexit_registered:
            with contextlib.suppress(Exception):
                atexit.unregister(self._atexit_cleanup)
            self._atexit_registered = False

        was_registered = self._registered
        self._registered = False
        if was_registered:
            remote_mod = sys.modules.get("xtbridge._xtdata_remote")
            if remote_mod is not None and hasattr(remote_mod, "disconnect"):
                with contextlib.suppress(Exception):
                    remote_mod.disconnect()

        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=5.0)
        self._thread = None
        self._started = False

        if was_registered:
            saved = _unregister_mock(self)
            if saved is not None and _config.is_force_remote_data():
                _config.restore_explicit_config(saved)
                _state.reset_instance_state()

    stop = close

    # ======================== 演练与控制接口 ========================

    def restart(self, *, keep_port: bool = True) -> None:
        """模拟大 QMT 策略重载（保留柜台委托/成交/持仓，轮换 ``boot_id`` 触发重连与对账）。"""
        if keep_port and self.port > 0:
            self.requested_port = self.port
        self._run_on_poll(self._mount_and_init, timeout=5.0)

    def _fill_order_on_poll(
        self,
        order_id: int,
        volume: int | None,
        price: float | None,
        account_id: str | None,
    ) -> bool:
        if self.server is None:
            return False
        target_accts = (account_id,) if account_id else self.account_ids
        for aid in target_accts:
            reg = self.server.registries.get(aid)
            if reg is None or not (sysid := reg.get_sysid(order_id)):
                continue
            order = self._find_order(aid, sysid)
            if order is None:
                continue
            rem = order.m_nVolumeTotalOriginal - order.m_nVolumeTraded
            fill_vol = rem if volume is None else int(volume)
            fill_px = order._exec_price if price is None else float(price)
            return self._apply_fill_on_poll(order, fill_vol, fill_px, self.ctx)
        return False

    def fill_order(
        self,
        order_id: int,
        *,
        volume: int | None = None,
        price: float | None = None,
        account_id: str | None = None,
    ) -> bool:
        """手动撮合指定委托（支持部分成交或全部成交，适用于 ``auto_fill=False`` 场景）。"""
        return bool(
            self._run_on_poll(lambda: self._fill_order_on_poll(order_id, volume, price, account_id))
        )

    def reject_next_order(self, msg: str = "模拟柜台拒单") -> None:
        """令下一笔提交的委托触发柜台拒单（单次生效）。"""
        self._reject_once_msg = msg

    def set_reject_msg(self, msg: str | None) -> None:
        """设置或清除持续拒单消息（传入 ``None`` 恢复正常）。"""
        self._reject_msg = msg

    def set_price(self, stock_code: str, price: float) -> None:
        """更新仿真标的最新价并重估所有账号持仓市值。"""

        def _do() -> None:
            self.xtdata_backend.set_price(stock_code, price)
            for aid in self.account_ids:
                self._recalc_account(aid)

        self._run_on_poll(_do)

    def push_quote(self, stock_code: str, price: float, *, volume: int = 1000) -> int:
        """更新标的最新价并向远程 ``xtdata`` 订阅客户端推送实时行情。"""
        self.set_price(stock_code, price)
        return self.xtdata_backend.push_quote(stock_code, price, volume=volume)

    def set_clock(self, dt: datetime.datetime) -> None:
        """设置仿真内核虚拟时钟（用于跨日演练）。"""
        self._clock_dt = dt

    def advance_clock(self, **delta_kwargs: float) -> datetime.datetime:
        """向前推进仿真内核虚拟时钟。"""
        base = self._now_dt()
        self._clock_dt = base + datetime.timedelta(**delta_kwargs)
        return self._clock_dt


_MOCK_LOCK = threading.Lock()
_ACTIVE_MOCKS: list[MockQmt] = []
_DRY_RUN_SAVED_CONFIG: _config.ExplicitConfigSnapshot | None = None


def _register_mock(inst: MockQmt) -> None:
    with _MOCK_LOCK:
        if inst not in _ACTIVE_MOCKS:
            _ACTIVE_MOCKS.append(inst)


def _unregister_mock(inst: MockQmt) -> _config.ExplicitConfigSnapshot | None:
    global _DRY_RUN_SAVED_CONFIG
    with _MOCK_LOCK:
        if inst in _ACTIVE_MOCKS:
            _ACTIVE_MOCKS.remove(inst)
        if _ACTIVE_MOCKS:
            return None
        saved = _DRY_RUN_SAVED_CONFIG
        _DRY_RUN_SAVED_CONFIG = None
        return saved


def _resolve_multi_mock_trade_port(
    active_mocks: Sequence[MockQmt],
    by_port: Mapping[int, MockQmt],
    trade_port: int | None,
) -> int:
    eff_trade = trade_port or _config.parse_env_port("XTBRIDGE_TRADE_PORT")
    if eff_trade is not None:
        if eff_trade not in by_port:
            raise RuntimeError(
                f"交易端口 {eff_trade} 不属于当前进程启动的 mock_qmt 实例"
                f"（已启动端口: {sorted(by_port)}），已拒绝连接以防误连真实大 QMT"
            )
        return eff_trade
    trade_mocks = [m for m in active_mocks if m.account_ids]
    if len(trade_mocks) == 1:
        return trade_mocks[0].port
    raise RuntimeError(
        f"当前存在多个 mock_qmt 实例（端口: {sorted(by_port)}），请通过 trade_port 指定交易仿真端口"
    )


def _resolve_multi_mock_data_port(
    active_mocks: Sequence[MockQmt],
    by_port: Mapping[int, MockQmt],
    data_port: int | None,
    resolved_trade_port: int,
) -> int:
    eff_data = data_port or _config.parse_env_port("XTBRIDGE_DATA_PORT")
    if eff_data is not None:
        if eff_data not in by_port:
            raise RuntimeError(
                f"行情端口 {eff_data} 不属于当前进程启动的 mock_qmt 实例"
                f"（已启动端口: {sorted(by_port)}），已拒绝连接以防误连真实大 QMT"
            )
        return eff_data
    data_only = [m for m in active_mocks if not m.account_ids]
    if len(data_only) == 1:
        return data_only[0].port
    return resolved_trade_port


def _resolve_mock_ports(
    active_mocks: Sequence[MockQmt],
    trade_port: int | None,
    data_port: int | None,
) -> tuple[int, int]:
    validated_trade = _config.validate_port(trade_port, "trade_port")
    validated_data = _config.validate_port(data_port, "data_port")
    if len(active_mocks) == 1:
        sole_port = active_mocks[0].port
        return sole_port, sole_port
    by_port = {m.port: m for m in active_mocks}
    resolved_trade = _resolve_multi_mock_trade_port(active_mocks, by_port, validated_trade)
    resolved_data = _resolve_multi_mock_data_port(
        active_mocks, by_port, validated_data, resolved_trade
    )
    return resolved_trade, resolved_data


def mock_qmt(
    account_ids: str | Sequence[str] = DEFAULT_DRY_RUN_ACCOUNT,
    *,
    port: int = 0,
    token: str = "",
    allowed_ips: Sequence[str] | None = None,
    read_only: bool = False,
    cash: float | Mapping[str, float] = DEFAULT_DRY_RUN_CASH,
    positions: (
        Sequence[Mapping[str, Any]] | Mapping[str, Sequence[Mapping[str, Any]]] | None
    ) = None,
    prices: Mapping[str, float] | None = None,
    auto_fill: bool = True,
    commission_rate: float = DEFAULT_COMMISSION_RATE,
    t_plus_one: bool = False,
) -> MockQmt:
    """在本地后台启动离线仿真大 QMT 内核并返回控制句柄。

    参数与大 QMT 内核引导脚本一致（``account_ids`` / ``port`` / ``token`` / ``allowed_ips`` /
    ``read_only``），并支持初始资金、持仓、参考价与撮合规则配置；配合 ``xtbridge.dry_run(...)``
    即可将原 miniQMT 策略无缝切换至离线仿真，进程退出时自动清理资源。
    """
    env = MockQmt(
        account_ids=account_ids,
        port=port,
        token=token,
        allowed_ips=allowed_ips,
        read_only=read_only,
        cash=cash,
        positions=positions,
        prices=prices,
        auto_fill=auto_fill,
        commission_rate=commission_rate,
        t_plus_one=t_plus_one,
    )
    return env.start()


def dry_run(
    ip: str | None = None,
    trade_port: int | None = None,
    data_port: int | None = None,
    token: str | None = None,
) -> _config.BridgeConfig:
    """将客户端连接切换至当前进程启动的 ``xtbridge.mock_qmt(...)`` 仿真内核。

    参数签名与 ``xtbridge.connect(...)`` 完全一致，可直接将 ``connect`` 替换为 ``dry_run``：
    - 仅允许连接本进程已启动的仿真内核，避免误连真实大 QMT；
    - 单仿真实例时自动忽略传入或环境变量中的远端 ``ip`` / 端口并绑定至该本地实例；
    - 多仿真实例时按 ``trade_port`` / ``data_port`` 精确匹配对应仿真内核；
    - 同时强制将 ``xtbridge.xtdata`` 路由至仿真内核，不触碰本地原生 ``xtquant``。
    """
    global _DRY_RUN_SAVED_CONFIG
    del ip  # 仿真模式始终绑定本机回环，忽略远端 IP 以防误连真实大 QMT
    with _MOCK_LOCK:
        active_mocks = list(_ACTIVE_MOCKS)
        if not active_mocks:
            raise RuntimeError(
                "未找到运行中的仿真大 QMT，请先调用 xtbridge.mock_qmt(...) 启动仿真内核"
            )
        target_trade_port, target_data_port = _resolve_mock_ports(
            active_mocks, trade_port, data_port
        )
        if _DRY_RUN_SAVED_CONFIG is None:
            _DRY_RUN_SAVED_CONFIG = _config.snapshot_explicit_config()
    return _config.configure_dry_run(
        ip="127.0.0.1",
        trade_port=target_trade_port,
        data_port=target_data_port,
        token=token,
    )


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="xtbridge dry-run",
        description="启动离线仿真大 QMT 内核网关（无需安装或打开真实 QMT）。",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_DRY_RUN_PORT,
        help=f"监听端口（默认 {DEFAULT_DRY_RUN_PORT}）",
    )
    parser.add_argument(
        "--account",
        action="append",
        default=None,
        help=(
            f"资金账号，可重复传入或用逗号分隔支持多账号（默认 {DEFAULT_DRY_RUN_ACCOUNT}）；"
            '传入 "" 可启动纯行情模式'
        ),
    )
    parser.add_argument(
        "--cash",
        type=float,
        default=DEFAULT_DRY_RUN_CASH,
        help=f"每个账号初始可用资金（默认 {DEFAULT_DRY_RUN_CASH:.0f}）",
    )
    parser.add_argument(
        "--auto-fill",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="报单后自动按委托价/参考价全部成交（默认开启，可用 --no-auto-fill 关闭）",
    )
    parser.add_argument(
        "--t-plus-one",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="启用 A 股 T+1 可卖约束（默认关闭，方便快速演练买卖）",
    )
    parser.add_argument(
        "--commission-rate",
        type=float,
        default=DEFAULT_COMMISSION_RATE,
        help=f"仿真佣金费率（默认 {DEFAULT_COMMISSION_RATE}）",
    )
    parser.add_argument(
        "--token",
        default="",
        help="鉴权令牌（默认留空）",
    )
    parser.add_argument(
        "--allowed-ip",
        action="append",
        default=None,
        help="允许连接的 IP 白名单，可重复传入（默认仅本机 127.0.0.1）",
    )
    parser.add_argument(
        "--read-only",
        action="store_true",
        default=False,
        help="启用只读模式（禁止报单与撤单）",
    )
    return parser


def _parse_cli_accounts(raw_accounts: list[str] | None) -> tuple[str, ...]:
    if raw_accounts is None:
        return (DEFAULT_DRY_RUN_ACCOUNT,)
    out = [
        cleaned for item in raw_accounts for part in item.split(",") if (cleaned := part.strip())
    ]
    return tuple(dict.fromkeys(out))


def run_dry_run(argv: Sequence[str] | None = None) -> int:
    """CLI 入口：``xtbridge dry-run [选项]``。"""
    parser = _build_cli_parser()
    try:
        ns = parser.parse_args(list(argv) if argv is not None else [])
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    accounts = _parse_cli_accounts(ns.account)
    cli_allowed_ips = list(ns.allowed_ip) if ns.allowed_ip is not None else None
    try:
        env = MockQmt(
            account_ids=accounts,
            port=ns.port,
            token=ns.token,
            allowed_ips=cli_allowed_ips,
            read_only=bool(ns.read_only),
            cash=ns.cash,
            auto_fill=bool(ns.auto_fill),
            commission_rate=ns.commission_rate,
            t_plus_one=bool(ns.t_plus_one),
            _register=False,
        )
    except ValueError as exc:
        print(f"参数错误: {exc}", file=sys.stderr)
        return 2

    stop_flag = threading.Event()

    def _on_signal(_signum: int, _frame: Any) -> None:
        stop_flag.set()

    env.start()
    try:
        bind_host = env.server.bind_host if env.server is not None else env.host
        print(
            f"xtBridge Dry-Run v{__version__} 已启动: http://{bind_host}:{env.port}\n"
            f"  账号: {list(env.account_ids) or '(仅行情模式)'}\n"
            f"  初始资金: {ns.cash:,.2f} | 自动成交: {env.auto_fill} | "
            f"只读模式: {env.read_only} | T+1: {env.t_plus_one}\n"
            "按 Ctrl+C 停止仿真网关。",
            flush=True,
        )
        prev_sigterm = None
        if hasattr(signal, "SIGTERM"):
            with contextlib.suppress(ValueError, OSError):
                prev_sigterm = signal.signal(signal.SIGTERM, _on_signal)
        try:
            while not stop_flag.is_set():
                stop_flag.wait(0.5)
        except KeyboardInterrupt:
            pass
        finally:
            if prev_sigterm is not None:
                with contextlib.suppress(ValueError, OSError):
                    signal.signal(signal.SIGTERM, prev_sigterm)
    finally:
        env.close()
    print("xtBridge Dry-Run 已停止。")
    return 0

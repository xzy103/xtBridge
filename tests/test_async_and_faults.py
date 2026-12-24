"""xtbridge 异步接口、全量回调、宽松时序与故障演练测试套件。"""

from __future__ import annotations

import contextlib
import datetime
import threading
import time
from collections.abc import Callable, Generator
from typing import Any

import pytest

import xtbridge
from mock_kernel import (
    MockQmtDeal,
    MockQmtKernel,
    MockQmtOrder,
    MockQmtOrderTag,
    MockQmtPosition,
)
from xtbridge import xtconstant
from xtbridge.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtbridge.xttype import (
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

DEFAULT_ACCOUNT = StockAccount("8880001")


def _wait_until(
    predicate: Callable[[], bool],
    timeout: float = 3.0,
    interval: float = 0.01,
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


def _raiser(exc: Exception) -> Callable[..., Any]:
    def _fn(*_args: Any, **_kwargs: Any) -> Any:
        raise exc

    return _fn


class TraderEventCollector(XtQuantTraderCallback):
    """记录全部回调事件、顺序与执行线程名。"""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.connected = threading.Event()
        self.disconnected = threading.Event()
        self.connected_count = 0
        self.disconnected_count = 0
        self.timeline: list[tuple[str, Any, str]] = []
        self.orders: list[XtOrder] = []
        self.trades: list[XtTrade] = []
        self.assets: list[XtAsset] = []
        self.positions: list[XtPosition] = []
        self.account_statuses: list[XtAccountStatus] = []
        self.order_errors: list[XtOrderError] = []
        self.cancel_errors: list[XtCancelError] = []
        self.order_async_resps: list[XtOrderResponse] = []
        self.cancel_async_resps: list[XtCancelOrderResponse] = []
        self.block_push_event: threading.Event | None = None
        self.push_entered = threading.Event()

    def _append(self, target: list[Any], kind: str, obj: Any) -> None:
        tname = threading.current_thread().name
        with self.lock:
            target.append(obj)
            self.timeline.append((kind, obj, tname))

    def on_connected(self) -> None:
        tname = threading.current_thread().name
        with self.lock:
            self.connected_count += 1
            self.timeline.append(("connected", None, tname))
        self.connected.set()

    def on_disconnected(self) -> None:
        tname = threading.current_thread().name
        with self.lock:
            self.disconnected_count += 1
            self.timeline.append(("disconnected", None, tname))
        self.disconnected.set()

    def on_account_status(self, status: XtAccountStatus) -> None:
        self._append(self.account_statuses, "account_status", status)

    def on_stock_asset(self, asset: XtAsset) -> None:
        if self.block_push_event is not None:
            self.push_entered.set()
            self.block_push_event.wait(timeout=3.0)
        self._append(self.assets, "stock_asset", asset)

    def on_stock_position(self, position: XtPosition) -> None:
        self._append(self.positions, "stock_position", position)

    def on_stock_order(self, order: XtOrder) -> None:
        self._append(self.orders, "stock_order", order)

    def on_stock_trade(self, trade: XtTrade) -> None:
        self._append(self.trades, "stock_trade", trade)

    def on_order_error(self, order_error: XtOrderError) -> None:
        self._append(self.order_errors, "order_error", order_error)

    def on_cancel_error(self, cancel_error: XtCancelError) -> None:
        self._append(self.cancel_errors, "cancel_error", cancel_error)

    def on_order_stock_async_response(self, response: XtOrderResponse) -> None:
        self._append(self.order_async_resps, "order_async_resp", response)

    def on_cancel_order_stock_async_response(self, response: XtCancelOrderResponse) -> None:
        self._append(self.cancel_async_resps, "cancel_async_resp", response)

    def wait_order(
        self,
        order_id: int,
        *,
        status: int | None = None,
        require_sysid: bool = False,
        timeout: float = 2.0,
    ) -> bool:
        def _matched() -> bool:
            with self.lock:
                return any(
                    o.order_id == order_id
                    and (status is None or o.order_status == status)
                    and (not require_sysid or bool(o.order_sysid))
                    for o in self.orders
                )

        return _wait_until(_matched, timeout=timeout)

    def wait_trade(self, traded_id: str, timeout: float = 2.0) -> bool:
        def _matched() -> bool:
            with self.lock:
                return any(t.traded_id == traded_id for t in self.trades)

        return _wait_until(_matched, timeout=timeout)

    def timeline_kinds(self, *kinds: str) -> list[str]:
        with self.lock:
            return [k for k, _, _ in self.timeline if k in kinds]


@contextlib.contextmanager
def _bridge_session(
    kernel: MockQmtKernel | None = None,
    *,
    session: int,
    auto_start: bool = True,
    relaxed: bool | None = None,
    **trader_kwargs: Any,
) -> Generator[tuple[MockQmtKernel, XtQuantTrader, TraderEventCollector], None, None]:
    k = kernel if kernel is not None else MockQmtKernel()
    cb = TraderEventCollector()
    k.start()
    xtbridge.connect(ip=k.host, trade_port=k.port)
    trader = XtQuantTrader(session=session, callback=cb, **trader_kwargs)
    if relaxed is not None:
        trader.set_relaxed_response_order_enabled(relaxed)
    try:
        if auto_start:
            trader.start()
            assert trader.connect() == 0
            assert cb.connected.wait(timeout=2.0)
        yield k, trader, cb
    finally:
        if cb.block_push_event is not None:
            cb.block_push_event.set()
            cb.block_push_event = None
        trader.stop()
        k.stop()


def _make_order(
    *,
    sysid: str,
    instrument: str = "600000",
    exchange: str = "SH",
    price: float = 10.0,
    volume: int = 100,
    traded: int = 0,
    traded_price: float = 0.0,
    status: int = 50,
    remark: str = "",
    strategy: str | None = None,
) -> MockQmtOrder:
    return MockQmtOrder(
        m_strAccountID="8880001",
        m_strInstrumentID=instrument,
        m_strExchangeID=exchange,
        m_strOrderSysID=sysid,
        m_nOpType=23,
        m_nOffsetFlag=48,
        m_nDirection=48,
        m_nOrderPriceType=50,
        m_dLimitPrice=price,
        m_nVolumeTotalOriginal=volume,
        m_nVolumeTraded=traded,
        m_dTradedPrice=traded_price,
        m_nOrderStatus=status,
        m_strRemark=remark,
        m_xtTag=MockQmtOrderTag(m_strStrategyName=strategy) if strategy is not None else None,
    )


def _make_filled_pair(
    *,
    trade_id: str,
    sysid: str,
    remark: str,
    instrument: str = "600000",
    exchange: str = "SH",
    price: float = 10.0,
    volume: int = 100,
    trade_time: str = "101000",
    strategy: str | None = None,
) -> tuple[MockQmtOrder, MockQmtDeal]:
    return (
        _make_order(
            sysid=sysid,
            instrument=instrument,
            exchange=exchange,
            price=price,
            volume=volume,
            traded=volume,
            traded_price=price,
            status=56,
            remark=remark,
            strategy=strategy,
        ),
        MockQmtDeal(
            m_strAccountID="8880001",
            m_strInstrumentID=instrument,
            m_strExchangeID=exchange,
            m_nOpType=23,
            m_nOffsetFlag=48,
            m_nDirection=48,
            m_strTradeID=trade_id,
            m_strTradeDate="20261221",
            m_strTradeTime=trade_time,
            m_dPrice=price,
            m_nVolume=volume,
            m_dTradeAmount=price * volume,
            m_strOrderSysID=sysid,
            m_strRemark=remark,
        ),
    )


# ======================== 1. 账号信息、状态与全量异步查询 ========================


def test_account_queries_and_all_async_queries() -> None:
    kernel = MockQmtKernel(auto_fill_volume=True, order_callback_delay_sec=0.02)
    kernel.account.m_nPlatformID = 10002
    kernel.account.m_nAccountClassification = 1
    kernel.positions.append(
        MockQmtPosition(
            m_strAccountID="8880001",
            m_strInstrumentID="600000",
            m_strExchangeID="SH",
            m_nVolume=500,
            m_nCanUseVolume=500,
            m_dOpenPrice=9.85,
            m_dAvgOpenPrice=9.8,
            m_dMarketValue=5000.0,
            m_dLastPrice=10.0,
            m_strStockHolder="0366327747",
            m_dFloatProfit=100.0,
            m_dPositionProfit=75.0,
        )
    )
    with _bridge_session(kernel, session=301, auto_start=False) as (_, trader, cb):
        # 未连接时异步查询应返回 -1
        assert trader.query_stock_asset_async(DEFAULT_ACCOUNT, lambda _a: None) == -1
        assert trader.query_account_infos_async(lambda _x: None) == -1
        assert (
            trader.order_stock_async(
                DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
            )
            == -1
        )
        assert trader.cancel_order_stock_async(DEFAULT_ACCOUNT, 123) == -1
        assert (
            trader.cancel_order_stock_sysid_async(DEFAULT_ACCOUNT, xtconstant.SH_MARKET, "100001")
            == -1
        )

        trader.start()
        assert trader.connect() == 0
        assert cb.connected.wait(timeout=2.0)

        # 同步账号信息与状态查询（含原生别名 query_account_info）
        infos = trader.query_account_infos()
        assert len(infos) == 1
        info = infos[0]
        assert isinstance(info, XtAccountInfo)
        assert info.account_id == "8880001"
        assert info.account_type == xtconstant.SECURITY_ACCOUNT
        assert info.broker_type == xtconstant.SECURITY_ACCOUNT
        assert info.platform_id == 10002
        assert info.account_classification == 1
        assert info.login_status == xtconstant.ACCOUNT_STATUS_OK
        assert trader.query_account_info()[0].account_id == "8880001"

        statuses = trader.query_account_status()
        assert len(statuses) == 1
        assert isinstance(statuses[0], XtAccountStatus)
        assert statuses[0].status == xtconstant.ACCOUNT_STATUS_OK

        # 先下一笔自动成交单，再下一笔挂单（用于检验 cancelable_only）
        oid_filled = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid_filled > 0
        assert _wait_until(lambda: len(cb.trades) == 1, timeout=2.0)

        kernel.auto_fill_volume = False
        oid_open = trader.order_stock(
            DEFAULT_ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 200, xtconstant.FIX_PRICE, 9.50
        )
        assert oid_open > 0
        assert cb.wait_order(oid_open, status=xtconstant.ORDER_REPORTED)

        # 6 个异步查询接口逐一验证
        results: dict[str, Any] = {}
        done_events = {
            k: threading.Event()
            for k in (
                "infos",
                "status",
                "asset",
                "positions",
                "orders_all",
                "orders_cancelable",
                "trades",
            )
        }

        def _capture(key: str) -> Callable[[Any], None]:
            def _fn(data: Any) -> None:
                results[key] = data
                done_events[key].set()

            return _fn

        seqs = [
            trader.query_account_infos_async(_capture("infos")),
            trader.query_account_status_async(_capture("status")),
            trader.query_stock_asset_async(DEFAULT_ACCOUNT, _capture("asset")),
            trader.query_stock_positions_async(DEFAULT_ACCOUNT, _capture("positions")),
            trader.query_stock_orders_async(DEFAULT_ACCOUNT, _capture("orders_all"), False),
            trader.query_stock_orders_async(DEFAULT_ACCOUNT, _capture("orders_cancelable"), True),
            trader.query_stock_trades_async(DEFAULT_ACCOUNT, _capture("trades")),
        ]
        # seq 必须为严格递增正整数
        assert seqs == list(range(1, 8))

        for key, ev in done_events.items():
            assert ev.wait(timeout=2.0), f"async query {key} timed out"

        assert len(results["infos"]) == 1 and results["infos"][0].account_id == "8880001"
        assert len(results["status"]) == 1
        assert results["status"][0].status == xtconstant.ACCOUNT_STATUS_OK
        assert isinstance(results["asset"], XtAsset)
        assert results["asset"].cash == pytest.approx(100_000.0)
        assert len(results["positions"]) == 1
        assert results["positions"][0].stock_code == "600000.SH"
        assert results["positions"][0].open_price == pytest.approx(9.8)
        assert results["positions"][0].avg_price == pytest.approx(9.85)
        assert results["positions"][0].secu_account == "0366327747"
        assert results["positions"][0].float_profit == pytest.approx(100.0)
        assert results["positions"][0].position_profit == pytest.approx(75.0)
        assert len(results["orders_all"]) == 2
        assert [o.order_id for o in results["orders_cancelable"]] == [oid_open]
        assert len(results["trades"]) == 1
        assert results["trades"][0].order_id == oid_filled


# ======================== 2. 异步报撤单与全量推送回调 ========================


def test_async_order_cancel_and_sysid_cancel_lifecycle() -> None:
    with _bridge_session(
        MockQmtKernel(order_callback_delay_sec=0.03, cancel_callback_delay_sec=0.02),
        session=302,
    ) as (_kernel, trader, cb):
        # 异步下单 1 + 异步按 order_id 撤单
        seq1 = trader.order_stock_async(
            DEFAULT_ACCOUNT,
            "601668.SH",
            xtconstant.STOCK_BUY,
            100,
            xtconstant.FIX_PRICE,
            4.40,
            strategy_name="async_s1",
            order_remark="async_r1",
        )
        assert seq1 == 1
        assert _wait_until(lambda: len(cb.order_async_resps) == 1, timeout=2.0)
        resp1 = cb.order_async_resps[0]
        assert resp1.seq == seq1
        assert resp1.order_id > 0
        assert resp1.strategy_name == "async_s1"
        assert resp1.order_remark == "async_r1"
        assert resp1.error_msg == ""
        assert cb.wait_order(resp1.order_id, status=xtconstant.ORDER_REPORTED)

        cseq1 = trader.cancel_order_stock_async(DEFAULT_ACCOUNT, resp1.order_id)
        assert cseq1 == 2
        assert _wait_until(lambda: len(cb.cancel_async_resps) == 1, timeout=2.0)
        cresp1 = cb.cancel_async_resps[0]
        assert cresp1.seq == cseq1
        assert cresp1.cancel_result == 0
        assert cresp1.order_id == resp1.order_id
        assert bool(cresp1.order_sysid)
        assert cresp1.error_msg == ""
        assert cb.wait_order(resp1.order_id, status=xtconstant.ORDER_CANCELED)

        # 异步下单 2 + 异步按 sysid 撤单
        seq2 = trader.order_stock_async(
            DEFAULT_ACCOUNT,
            "600000.SH",
            xtconstant.STOCK_BUY,
            200,
            xtconstant.FIX_PRICE,
            9.50,
            strategy_name="async_s2",
            order_remark="async_r2",
        )
        assert seq2 == 3
        assert _wait_until(lambda: len(cb.order_async_resps) == 2, timeout=2.0)
        oid2 = cb.order_async_resps[1].order_id
        assert cb.wait_order(oid2, require_sysid=True)
        sysid2 = next(o.order_sysid for o in cb.orders if o.order_id == oid2 and o.order_sysid)

        cseq2 = trader.cancel_order_stock_sysid_async(DEFAULT_ACCOUNT, xtconstant.SH_MARKET, sysid2)
        assert cseq2 == 4
        assert _wait_until(lambda: len(cb.cancel_async_resps) == 2, timeout=2.0)
        cresp2 = cb.cancel_async_resps[1]
        assert cresp2.seq == cseq2
        assert cresp2.cancel_result == 0
        assert cresp2.order_id == oid2
        assert cresp2.order_sysid == sysid2
        assert cb.wait_order(oid2, status=xtconstant.ORDER_CANCELED)

        # 前置参数非法：异步报单返回 seq > 0，并通过 on_order_stock_async_response 返回 order_id=-1
        seq_bad = trader.order_stock_async(
            DEFAULT_ACCOUNT, "INVALID", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert seq_bad == 5
        assert _wait_until(lambda: len(cb.order_async_resps) == 3, timeout=2.0)
        bad_resp = cb.order_async_resps[2]
        assert bad_resp.seq == seq_bad
        assert bad_resp.order_id == -1
        assert "invalid stock_code" in bad_resp.error_msg


def test_position_asset_status_and_cancel_error_callbacks() -> None:
    with _bridge_session(
        MockQmtKernel(pending_cancel_timeout=0.15),
        session=303,
    ) as (kernel, trader, cb):
        # 1. on_stock_position 推送与去重（同快照去重，仅 float_profit 变化仍应推送）
        pos = MockQmtPosition(
            m_strAccountID="8880001",
            m_strInstrumentID="600000",
            m_strExchangeID="SH",
            m_nVolume=1000,
            m_nCanUseVolume=1000,
            m_dOpenPrice=10.0,
            m_dMarketValue=10_100.0,
            m_dLastPrice=10.1,
            m_dFloatProfit=100.0,
            m_dPositionProfit=100.0,
        )
        kernel.emit_position_callback(pos)
        kernel.emit_position_callback(pos)
        assert _wait_until(lambda: len(cb.positions) == 1, timeout=2.0)
        time.sleep(0.08)
        assert len(cb.positions) == 1

        pos.m_dFloatProfit = 150.0
        kernel.emit_position_callback(pos)
        assert _wait_until(lambda: len(cb.positions) == 2, timeout=2.0)
        assert cb.positions[-1].float_profit == pytest.approx(150.0)

        # 2. on_account_status 状态切换与去重 + on_stock_asset 挂单冻结扣减
        kernel.account.m_strStatus = "登录成功"
        kernel.emit_account_callback()
        kernel.emit_account_callback()
        assert _wait_until(lambda: len(cb.account_statuses) == 1, timeout=2.0)
        assert cb.account_statuses[-1].status == xtconstant.ACCOUNT_STATUS_OK

        kernel.account.m_strStatus = "断开"
        kernel.emit_account_callback()
        assert _wait_until(lambda: len(cb.account_statuses) == 2, timeout=2.0)
        assert cb.account_statuses[-1].status == xtconstant.ACCOUNT_STATUS_FAIL

        kernel.account.m_strStatus = "登录成功"
        kernel.account.m_dAvailable = 100_000.0
        kernel.account.m_dFrozenCash = 10_000.0
        kernel.account.m_dBalance = 100_000.0
        kernel.emit_account_callback()
        assert _wait_until(
            lambda: len(cb.account_statuses) == 3 and len(cb.assets) >= 2,
            timeout=2.0,
        )
        assert cb.account_statuses[-1].status == xtconstant.ACCOUNT_STATUS_OK
        assert cb.assets[-1].cash == pytest.approx(90_000.0)
        assert cb.assets[-1].frozen_cash == pytest.approx(10_000.0)

        # 3. on_cancel_error：a) pending_cancel 等待 sysid 超时
        kernel.suppress_order_callback = True
        oid_stuck = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid_stuck > 0
        assert trader.cancel_order_stock(DEFAULT_ACCOUNT, oid_stuck) == 0
        assert _wait_until(
            lambda: any(
                e.order_id == oid_stuck and "timed out" in (e.error_msg or "")
                for e in cb.cancel_errors
            ),
            timeout=2.0,
        )

        # 3b) cancel() 返回 False / 抛异常均触发 on_cancel_error
        kernel.suppress_order_callback = False
        oid_live = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid_live > 0
        assert cb.wait_order(oid_live, require_sysid=True)

        for behavior, expected_msg in (
            (lambda _sysid: False, "returned False"),
            (_raiser(RuntimeError("cancel boom")), "cancel boom"),
        ):
            kernel.cancel_behavior = behavior
            assert trader.cancel_order_stock(DEFAULT_ACCOUNT, oid_live) == -1
            assert _wait_until(
                lambda msg=expected_msg: any(msg in (e.error_msg or "") for e in cb.cancel_errors),
                timeout=2.0,
            )


# ======================== 3. 宽松时序与异步错误保序 ========================


def test_relaxed_response_order_enabled_switch() -> None:
    with _bridge_session(session=304, relaxed=False) as (kernel, trader, cb):

        def _trigger_blocked_push(cash: float) -> threading.Event:
            release = threading.Event()
            cb.push_entered.clear()
            cb.block_push_event = release
            kernel.account.m_dAvailable = cash
            kernel.account.m_dBalance = cash
            kernel.emit_account_callback()
            assert cb.push_entered.wait(timeout=2.0)
            return release

        def _issue_asset_query() -> tuple[threading.Event, list[str], list[XtAsset | None]]:
            done = threading.Event()
            threads: list[str] = []
            assets: list[XtAsset | None] = []

            def _on_asset(asset: XtAsset | None) -> None:
                threads.append(threading.current_thread().name)
                assets.append(asset)
                done.set()

            assert trader.query_stock_asset_async(DEFAULT_ACCOUNT, _on_asset) > 0
            return done, threads, assets

        # 默认模式：推送回调阻塞时，异步查询回调排队等待同一线程
        release_strict = _trigger_blocked_push(88_888.0)
        strict_done, strict_threads, _ = _issue_asset_query()
        time.sleep(0.12)
        assert not strict_done.is_set()
        release_strict.set()
        assert strict_done.wait(timeout=2.0)
        assert strict_threads[0].startswith("xtbridge-cb")

        # 开启宽松模式：推送回调阻塞时，异步查询回调由独立响应线程立即返回
        trader.set_relaxed_response_order_enabled(True)
        release_relaxed = _trigger_blocked_push(77_777.0)
        relaxed_done, relaxed_threads, relaxed_assets = _issue_asset_query()
        # 推送回调尚未释放，宽松响应线程必须已抢先返回
        assert relaxed_done.wait(timeout=2.0)
        assert relaxed_assets[0] is not None
        assert relaxed_threads[0].startswith("xtbridge-resp")
        release_relaxed.set()


@pytest.mark.parametrize("relaxed", [False, True])
def test_async_error_callbacks_strictly_after_async_response(relaxed: bool) -> None:
    with _bridge_session(session=305, relaxed=relaxed) as (kernel, trader, cb):
        # 1. order_stock_async + sync_wait_ms=500 且立即可拒：
        #    内核在 orderError_callback 中同时唤醒 HTTP 拒单（带真实 order_id）与 SSE order_error，
        #    随后广播 stock_order(ORDER_JUNK)；即便 SSE 先到达，也必须按
        #    on_order_stock_async_response -> on_order_error -> on_stock_order 顺序派发且单号一致。
        kernel.reject_msg = "委托数量必须为100整数倍"
        kernel.reject_delay_sec = 0.02
        seq = trader.order_stock_async(
            DEFAULT_ACCOUNT,
            "601668.SH",
            xtconstant.STOCK_BUY,
            1,
            xtconstant.FIX_PRICE,
            4.40,
            strategy_name="ord_order_test",
            order_remark="rem_err",
            sync_wait_ms=500,
        )
        assert seq > 0
        assert _wait_until(
            lambda: (
                len(cb.order_async_resps) == 1 and len(cb.order_errors) == 1 and len(cb.orders) == 1
            ),
            timeout=2.0,
        )
        assert cb.order_async_resps[0].seq == seq
        assert cb.order_async_resps[0].order_id > 0
        assert cb.order_async_resps[0].order_id == cb.order_errors[0].order_id
        assert cb.order_async_resps[0].order_id == cb.orders[0].order_id
        assert cb.orders[0].order_status == xtconstant.ORDER_JUNK
        assert "100整数倍" in cb.order_async_resps[0].error_msg
        assert "100整数倍" in (cb.order_errors[0].error_msg or "")
        assert cb.timeline_kinds("order_async_resp", "order_error", "stock_order") == [
            "order_async_resp",
            "order_error",
            "stock_order",
        ]

        # 1b. 正常异步下单（sync_wait_ms=500 且立即成交）：
        #     SSE stock_order/stock_trade 即使抢先到达，也必须排在异步响应之后
        cb.timeline.clear()
        kernel.reject_msg = None
        kernel.auto_fill_volume = True
        kernel.order_callback_delay_sec = 0.02
        seq_ok = trader.order_stock_async(
            DEFAULT_ACCOUNT,
            "600000.SH",
            xtconstant.STOCK_BUY,
            100,
            xtconstant.FIX_PRICE,
            10.0,
            strategy_name="ord_ok_test",
            order_remark="rem_ok",
            sync_wait_ms=500,
        )
        assert seq_ok > 0
        assert _wait_until(
            lambda: len(cb.order_async_resps) == 2 and len(cb.trades) == 1,
            timeout=2.0,
        )
        ok_resp = cb.order_async_resps[1]
        assert ok_resp.seq == seq_ok
        assert ok_resp.order_id > 0
        assert ok_resp.error_msg == ""
        assert cb.trades[0].order_id == ok_resp.order_id
        ok_kinds = cb.timeline_kinds("order_async_resp", "stock_order", "stock_trade")
        assert ok_kinds[0] == "order_async_resp"
        assert "stock_order" in ok_kinds[1:]
        assert ok_kinds[-1] == "stock_trade"
        kernel.auto_fill_volume = False

        # 2. cancel_order_stock_async 撤不存在的单：
        #    内核先发 SSE cancel_error 再回 HTTP 错误，客户端必须保序
        cseq = trader.cancel_order_stock_async(DEFAULT_ACCOUNT, 999999)
        assert cseq > 0
        assert _wait_until(
            lambda: len(cb.cancel_async_resps) == 1 and len(cb.cancel_errors) == 1,
            timeout=2.0,
        )
        assert cb.cancel_async_resps[0].seq == cseq
        assert cb.cancel_async_resps[0].cancel_result == -1
        assert cb.cancel_errors[0].order_id == 999999
        assert cb.timeline_kinds("cancel_async_resp", "cancel_error") == [
            "cancel_async_resp",
            "cancel_error",
        ]

        # 3. cancel_order_stock_sysid_async 失败同样保证 async_response 先于 cancel_error
        kernel.cancel_behavior = lambda _sysid: False
        cseq2 = trader.cancel_order_stock_sysid_async(
            DEFAULT_ACCOUNT, xtconstant.SH_MARKET, "NO_SUCH_SYSID"
        )
        assert cseq2 > 0
        assert _wait_until(
            lambda: len(cb.cancel_async_resps) == 2 and len(cb.cancel_errors) == 2,
            timeout=2.0,
        )
        assert cb.timeline_kinds("cancel_async_resp", "cancel_error") == [
            "cancel_async_resp",
            "cancel_error",
            "cancel_async_resp",
            "cancel_error",
        ]


# ======================== 4. 故障演练 1：内核重启 ========================


def test_fault_drill_kernel_restart_recovery_id_isolation_and_gap_reconcile() -> None:
    t0 = datetime.datetime(2026, 12, 21, 10, 0, 0)
    with _bridge_session(
        MockQmtKernel(
            order_callback_delay_sec=0.02,
            cancel_callback_delay_sec=0.02,
            initial_dt=t0,
        ),
        session=311,
        reconnect_delays=(0.05, 0.1),
    ) as (kernel, trader, cb):
        # 1. 挂单 A（停机前保持已报，重启后继续用原 order_id 查单与撤单）
        oid_open = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid_open > 0
        assert cb.wait_order(oid_open, status=xtconstant.ORDER_REPORTED)

        # 2. 已成交单 B（停机前已收到成交回报，重启后不应重复补发）
        kernel.auto_fill_volume = True
        oid_filled = trader.order_stock(
            DEFAULT_ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
        )
        assert oid_filled > 0
        assert _wait_until(lambda: len(cb.trades) == 1, timeout=2.0)
        first_trade_id = cb.trades[0].traded_id
        kernel.auto_fill_volume = False

        # 3. 本地异常单 C（passorder 抛异常未入柜台委托表，消耗一个 order_id）
        last_allocated_before_err = (
            kernel.server.registries["8880001"].next_order_id if kernel.server else 0
        )
        kernel.passorder_behavior = _raiser(RuntimeError("local boom"))
        assert (
            trader.order_stock(
                DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
            )
            == -1
        )
        kernel.passorder_behavior = None

        # 4. 推进虚拟时钟 2 秒后模拟大 QMT 策略重启，并在停机窗口内注入新成交
        cb.connected.clear()
        cb.disconnected.clear()
        kernel.advance_clock(seconds=2)
        kernel.restart_kernel(keep_port=True)

        downtime_order, downtime_deal = _make_filled_pair(
            instrument="000001",
            exchange="SZ",
            trade_id="TDOWN001",
            sysid="880001",
            price=12.3,
            trade_time="100002",
            remark=f"q{oid_open + 10}|downtime",
            strategy="s_down",
        )
        kernel.orders.append(downtime_order)
        kernel.deals.append(downtime_deal)

        assert cb.disconnected.wait(timeout=2.0)
        assert cb.connected.wait(timeout=3.0)

        # 对账补发停机窗口内缺失的委托与成交，旧成交不重复
        assert cb.wait_trade("TDOWN001")
        assert sum(1 for t in cb.trades if t.traded_id == first_trade_id) == 1
        assert sum(1 for t in cb.trades if t.traded_id == "TDOWN001") == 1

        # 重启后仍可用原 order_id 查询并撤掉挂单 A
        queried = trader.query_stock_order(DEFAULT_ACCOUNT, oid_open)
        assert queried is not None and queried.order_status == xtconstant.ORDER_REPORTED
        assert trader.cancel_order_stock(DEFAULT_ACCOUNT, oid_open) == 0
        assert cb.wait_order(oid_open, status=xtconstant.ORDER_CANCELED)

        # 重启后新分配的 order_id 严格高于此前本地异常单单号，绝不冲突
        oid_new = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid_new > last_allocated_before_err
        assert oid_new > oid_open + 10


# ======================== 5. 故障演练 2：先于登录自启 ========================


def test_fault_drill_start_before_login_recovery_and_silent_baseline() -> None:
    t0 = datetime.datetime(2026, 12, 21, 9, 15, 0)
    kernel = MockQmtKernel(
        initial_status="连接中",
        order_callback_delay_sec=0.02,
        initial_dt=t0,
    )
    # 预先在柜台放入一笔当日历史单（号段高于当前 boot_base，测试 max(boot_base, max_own_id)）
    pre_existing_id = 450_000_010
    kernel.orders.append(
        _make_order(sysid="660001", remark=f"q{pre_existing_id}|pre_login", strategy="pre_strat")
    )
    with _bridge_session(kernel, session=312, reconnect_delays=(0.05, 0.1)) as (_, trader, cb):
        # 未登录前：恢复门控生效，同步与异步下单均被拒绝
        assert (
            trader.order_stock(
                DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
            )
            == -1
        )
        seq_blocked = trader.order_stock_async(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert seq_blocked > 0
        assert _wait_until(lambda: len(cb.order_async_resps) == 1, timeout=2.0)
        assert cb.order_async_resps[0].order_id == -1
        assert kernel.passorder_calls == []

        # 账号登录成功 -> 内核自动恢复映射并广播 ACCOUNT_STATUS_OK -> SSE 静默建立基线
        kernel.account.m_strStatus = "登录成功"
        kernel.emit_account_callback()
        assert _wait_until(
            lambda: any(s.status == xtconstant.ACCOUNT_STATUS_OK for s in cb.account_statuses),
            timeout=2.0,
        )
        assert _wait_until(
            lambda: "8880001" in trader.sse_consumer._initialized_accounts, timeout=2.0
        )
        # 静默基线不应把登录前的历史单当作新回调推给策略
        assert cb.orders == []

        # 历史单映射完整恢复，新单号严格大于历史单号
        hist = trader.query_stock_order(DEFAULT_ACCOUNT, pre_existing_id)
        assert hist is not None and hist.order_sysid == "660001"
        new_oid = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert new_oid > pre_existing_id

        # 后续发生重启（gap=true）时，登录前未变化的历史单不会被误重放
        cb.connected.clear()
        kernel.advance_clock(seconds=2)
        kernel.restart_kernel(keep_port=True)
        assert cb.connected.wait(timeout=3.0)
        time.sleep(0.1)
        assert not any(o.order_id == pre_existing_id for o in cb.orders)


# ======================== 6. 故障演练 3：网络闪断、心跳超时与缓冲溢出 ========================


def test_fault_drill_sse_glitch_replay_heartbeat_timeout_and_buffer_overflow() -> None:
    # 场景 A：主动断连 + Last-Event-ID 无丢单补发
    with _bridge_session(
        MockQmtKernel(order_callback_delay_sec=0.02, sse_heartbeat_sec=0.1),
        session=313,
        sse_read_timeout=0.5,
        reconnect_delays=(0.15, 0.15),
    ) as (kernel, trader, cb):
        # 产生首条事件推进 Last-Event-ID
        kernel.account.m_dAvailable = 95_000.0
        kernel.account.m_dBalance = 95_000.0
        kernel.emit_account_callback()
        assert _wait_until(lambda: len(cb.assets) == 1, timeout=2.0)

        # 断开 SSE 连接并在重连退避窗口内产生委托与成交事件
        cb.connected.clear()
        cb.disconnected.clear()
        trader.sse_consumer.abort_connection()
        assert cb.disconnected.wait(timeout=2.0)

        kernel.emit_order_and_deal(
            *_make_filled_pair(
                trade_id="TREPLAY01",
                sysid="550001",
                price=10.2,
                trade_time="101000",
                remark="q360000001|replay_me",
            )
        )

        assert cb.connected.wait(timeout=3.0)
        assert cb.wait_trade("TREPLAY01")
        assert any(o.order_id == 360_000_001 for o in cb.orders)
        assert cb.disconnected_count >= 1
        assert cb.connected_count >= 2

    # 场景 B：心跳静默导致 SSE 读超时断线 + 缓冲溢出触发 gap=true 对账补发
    with _bridge_session(
        MockQmtKernel(sse_heartbeat_sec=60.0, sse_buffer_size=3),
        session=314,
        sse_read_timeout=0.2,
        reconnect_delays=(0.15, 0.15),
    ) as (kernel2, _trader2, cb2):
        # 先推 1 条资金事件推进游标，然后等待心跳读超时触发断线
        kernel2.account.m_dAvailable = 91_000.0
        kernel2.account.m_dBalance = 91_000.0
        kernel2.emit_account_callback()
        assert _wait_until(lambda: len(cb2.assets) == 1, timeout=2.0)

        cb2.connected.clear()
        cb2.disconnected.clear()
        assert cb2.disconnected.wait(timeout=2.0)

        # 断线期间注入 1 条新成交 + 5 条资金变化冲爆容量为 3 的 SSE 缓冲
        kernel2.emit_order_and_deal(
            *_make_filled_pair(
                instrument="601668",
                trade_id="TOVERFLOW01",
                sysid="550002",
                price=4.5,
                trade_time="102000",
                remark="q360000002|overflow",
            )
        )
        for i in range(5):
            kernel2.account.m_dAvailable = 90_000.0 - i * 100.0
            kernel2.account.m_dBalance = 90_000.0 - i * 100.0
            kernel2.emit_account_callback()

        assert cb2.connected.wait(timeout=3.0)
        assert cb2.wait_trade("TOVERFLOW01")
        assert any(o.order_id == 360_000_002 for o in cb2.orders)


# ======================== 7. 故障演练 4：超时防重与跨重启保护 ========================


def test_fault_drill_real_timeout_retry_and_restart_during_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _is_order_post(args: tuple[Any, ...]) -> bool:
        return len(args) >= 2 and args[0] == "POST" and args[1] == "/v1/orders"

    # 场景 A：真实服务端慢响应导致首次读超时 -> 同 boot_id 自动重试返回原 order_id，
    #        只调用一次 passorder，且丢弃旧连接避免后续查询串包
    with _bridge_session(session=315) as (kernel, trader, cb):
        trader.client.order_timeout = 0.18

        # 仅首次 passorder 阻塞超过读超时，随后恢复正常速度
        def _slow_once(k: MockQmtKernel) -> None:
            k.passorder_sleep_sec = 0.26 if len(k.passorder_calls) == 1 else 0.0

        kernel.on_passorder_hook = _slow_once
        oid = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid > 0
        assert len(kernel.passorder_calls) == 1

        # 紧随其后的查询不能因旧响应残留发生串包
        asset = trader.query_stock_asset(DEFAULT_ACCOUNT)
        assert asset is not None and asset.account_id == "8880001"

        # 场景 B：超时窗口内内核重启，且 SSE 尚未察觉（客户端本地 boot_id 仍为旧值）
        #        -> 自动重试携带 expected_boot_id 被新内核以 BOOT_ID_MISMATCH 拒绝，零二次报单
        kernel.on_passorder_hook = None
        kernel.passorder_sleep_sec = 0.0
        trader.sse_consumer.stop()  # 暂停 SSE，确保客户端在重试前未感知新 boot_id

        orig_request_once = trader.client._request_once
        restarted_once = False

        def _timeout_and_restart_kernel(*args: Any, **kwargs: Any) -> tuple[int, dict[str, Any]]:
            nonlocal restarted_once
            if _is_order_post(args) and not restarted_once:
                restarted_once = True
                kernel.restart_kernel(keep_port=True)
                raise TimeoutError("simulated timeout while kernel restarting")
            return orig_request_once(*args, **kwargs)

        monkeypatch.setattr(trader.client, "_request_once", _timeout_and_restart_kernel)
        calls_before = len(kernel.passorder_calls)
        assert (
            trader.order_stock(
                DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
            )
            == -1
        )
        assert len(kernel.passorder_calls) == calls_before

        # 异步下单在超时期间遇到内核重启同样返回 order_id=-1 且禁止二次报单
        restarted_once = False
        seq = trader.order_stock_async(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert seq > 0
        assert _wait_until(lambda: len(cb.order_async_resps) == 1, timeout=2.0)
        assert cb.order_async_resps[0].order_id == -1
        assert len(kernel.passorder_calls) == calls_before

        # 场景 C：SSE 已提前感知 boot_id 变化 -> 客户端本地直接中止重试，不发二次请求
        sent_count = 0

        def _timeout_with_boot_changed(*args: Any, **kwargs: Any) -> tuple[int, dict[str, Any]]:
            nonlocal sent_count
            if _is_order_post(args):
                sent_count += 1
                trader.client.set_boot_id("new-boot-from-sse")
                raise TimeoutError("simulated read timeout")
            return orig_request_once(*args, **kwargs)

        monkeypatch.setattr(trader.client, "_request_once", _timeout_with_boot_changed)
        assert (
            trader.order_stock(
                DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
            )
            == -1
        )
        assert sent_count == 1


# ======================== 8. 故障演练 5：跨日常驻 ========================


def test_fault_drill_cross_day_rollover() -> None:
    day1 = datetime.datetime(2026, 12, 21, 14, 59, 55)
    with _bridge_session(
        MockQmtKernel(order_callback_delay_sec=0.02, initial_dt=day1),
        session=316,
        reconnect_delays=(0.05, 0.1),
    ) as (kernel, trader, cb):
        # Day 1 正常报单
        oid_day1 = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid_day1 > 0
        assert cb.wait_order(oid_day1)
        boot_day1 = trader.client.boot_id

        # 模拟跨入次日 09:25:00（同时清空柜台“当日委托/成交”，还原券商日切行为）
        cb.connected.clear()
        cb.disconnected.clear()
        kernel.orders.clear()
        kernel.deals.clear()
        kernel.set_clock(datetime.datetime(2026, 12, 22, 9, 25, 0))

        # 内核检测到日切 -> 重置 OrderRegistry、轮换 boot_id、断开旧 SSE -> 客户端重连并重置基线
        assert cb.disconnected.wait(timeout=2.0)
        assert cb.connected.wait(timeout=3.0)
        assert trader.client.boot_id != boot_day1
        assert kernel.server is not None
        assert kernel.server.trading_date == datetime.date(2026, 12, 22)
        assert kernel.server.ready is True
        assert trader.query_stock_orders(DEFAULT_ACCOUNT) == []

        # Day 2 下单使用次日 09:25:00 号段，远小于 Day 1 14:59:55 号段且正常回调
        oid_day2 = trader.order_stock(
            DEFAULT_ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
        )
        assert oid_day2 > 0
        assert oid_day2 < oid_day1
        assert cb.wait_order(oid_day2, status=xtconstant.ORDER_REPORTED)

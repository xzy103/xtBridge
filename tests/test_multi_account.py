"""股票多账号隔离、独立恢复、SSE 按账号过滤与多账号控制测试。"""

from __future__ import annotations

import contextlib
import http.client
import json
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import xtbridge
from mock_kernel import MockContextInfo, MockQmtDeal, MockQmtKernel, MockQmtOrder, MockQmtPosition
from xtbridge import _bootstrap, xtconstant
from xtbridge.client import BridgeError, BridgeHttpClient
from xtbridge.kernel import mapper, mount
from xtbridge.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtbridge.xttype import (
    StockAccount,
    XtAsset,
    XtCancelError,
    XtOrder,
    XtPosition,
    XtTrade,
)

ACC_A = StockAccount("8880001")
ACC_B = StockAccount("8880002")


def _wait_until(predicate: Callable[[], bool], timeout: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


class _MultiCollector(XtQuantTraderCallback):
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.connected = threading.Event()
        self.orders: list[XtOrder] = []
        self.trades: list[XtTrade] = []
        self.assets: list[XtAsset] = []
        self.positions: list[XtPosition] = []
        self.cancel_errors: list[XtCancelError] = []

    def on_connected(self) -> None:
        self.connected.set()

    def on_stock_order(self, order: XtOrder) -> None:
        with self.lock:
            self.orders.append(order)

    def on_stock_trade(self, trade: XtTrade) -> None:
        with self.lock:
            self.trades.append(trade)

    def on_stock_asset(self, asset: XtAsset) -> None:
        with self.lock:
            self.assets.append(asset)

    def on_stock_position(self, position: XtPosition) -> None:
        with self.lock:
            self.positions.append(position)

    def on_cancel_error(self, cancel_error: XtCancelError) -> None:
        with self.lock:
            self.cancel_errors.append(cancel_error)


def test_mount_calls_set_account_for_all_configured_accounts() -> None:
    ns: dict[str, Any] = {
        "passorder": lambda *args: 0,
        "cancel": lambda *args: True,
        "get_trade_detail_data": lambda *args: [],
    }
    ctx = MockContextInfo()
    mount(
        ns,
        account_ids=["8880001", "8880002", "8880001"],
        version=xtbridge.__version__,
        port=0,
        skip_upgrade=True,
        enable_audit_log=False,
        audit_echo=False,
    )
    ns["init"](ctx)
    try:
        assert ctx.set_account_calls == ["8880001", "8880002"]
        srv = ns["_xtbridge_get_runtime"]()
        assert srv is not None
        assert srv.account_ids == ("8880001", "8880002")
    finally:
        ns["stop"](ctx)


def test_multi_account_queries_orders_and_isolation() -> None:
    kernel = MockQmtKernel(
        account_ids=("8880001", "8880002"),
        auto_fill_volume=True,
        order_callback_delay_sec=0.02,
    )
    kernel.accounts["8880001"].m_dAvailable = 100_000.0
    kernel.accounts["8880001"].m_dBalance = 100_000.0
    kernel.accounts["8880002"].m_dAvailable = 250_000.0
    kernel.accounts["8880002"].m_dBalance = 250_000.0
    kernel.positions.append(
        MockQmtPosition(
            m_strAccountID="8880002",
            m_strInstrumentID="000001",
            m_strExchangeID="SZ",
            m_nVolume=500,
            m_nCanUseVolume=500,
            m_dOpenPrice=12.0,
            m_dMarketValue=6000.0,
        )
    )

    cb_all = _MultiCollector()
    with kernel:
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port)
        trader = XtQuantTrader("", session=401, callback=cb_all)
        trader.start()
        try:
            assert trader.connect() == 0
            assert cb_all.connected.wait(timeout=3.0)

            infos = trader.query_account_infos()
            assert [i.account_id for i in infos] == ["8880001", "8880002"]
            statuses = trader.query_account_status()
            assert [s.account_id for s in statuses] == ["8880001", "8880002"]

            asset_a = trader.query_stock_asset(ACC_A)
            asset_b = trader.query_stock_asset(ACC_B)
            assert asset_a is not None and asset_a.cash == 100_000.0
            assert asset_b is not None and asset_b.cash == 250_000.0
            assert trader.query_stock_positions(ACC_A) == []
            pos_b = trader.query_stock_positions(ACC_B)
            assert len(pos_b) == 1 and pos_b[0].stock_code == "000001.SZ"

            # 多账号模式下查询省略 account_id 返回 ACCOUNT_MISMATCH
            with contextlib.closing(BridgeHttpClient(kernel.url)) as raw_client:
                try:
                    raw_client.request_json("GET", "/v1/asset")
                except BridgeError as exc:
                    assert exc.code == "ACCOUNT_MISMATCH"
                else:
                    raise AssertionError("expected ACCOUNT_MISMATCH when account_id omitted")

            oid_a = trader.order_stock(
                ACC_A, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
            )
            oid_b = trader.order_stock(
                ACC_B, "000001.SZ", xtconstant.STOCK_BUY, 200, xtconstant.FIX_PRICE, 12.0
            )
            assert oid_a > 0 and oid_b > 0

            assert _wait_until(lambda: len(cb_all.trades) == 2, timeout=3.0)
            orders_a = trader.query_stock_orders(ACC_A)
            orders_b = trader.query_stock_orders(ACC_B)
            assert len(orders_a) == 1 and orders_a[0].account_id == "8880001"
            assert len(orders_b) == 1 and orders_b[0].account_id == "8880002"
            trades_a = trader.query_stock_trades(ACC_A)
            trades_b = trader.query_stock_trades(ACC_B)
            assert len(trades_a) == 1 and trades_a[0].stock_code == "600000.SH"
            assert len(trades_b) == 1 and trades_b[0].stock_code == "000001.SZ"
        finally:
            trader.stop()


def test_sse_account_id_filtering_and_invalid_filter_rejection() -> None:
    kernel = MockQmtKernel(
        account_ids=("8880001", "8880002"),
        auto_fill_volume=True,
        order_callback_delay_sec=0.02,
    )
    cb_a = _MultiCollector()
    cb_b = _MultiCollector()

    with kernel:
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port)

        # 非法 account_id 过滤返回 400 ACCOUNT_MISMATCH
        with contextlib.closing(
            http.client.HTTPConnection(kernel.host, kernel.port, timeout=3.0)
        ) as c:
            c.request(
                "GET",
                "/v1/events?account_id=9999999",
                headers={"X-Bridge-Version": xtbridge.__version__},
            )
            resp = c.getresponse()
            payload = json.loads(resp.read().decode("utf-8"))
            assert resp.status == 400
            assert payload["code"] == "ACCOUNT_MISMATCH"

        trader_a = XtQuantTrader("", session=402, callback=cb_a, account_ids="8880001")
        trader_b = XtQuantTrader("", session=403, callback=cb_b, account_ids=["8880002"])
        trader_a.start()
        trader_b.start()
        try:
            assert trader_a.connect() == 0
            assert trader_b.connect() == 0
            assert cb_a.connected.wait(timeout=3.0)
            assert cb_b.connected.wait(timeout=3.0)

            assert (
                trader_a.order_stock(
                    ACC_A, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
                )
                > 0
            )
            assert (
                trader_b.order_stock(
                    ACC_B, "000001.SZ", xtconstant.STOCK_BUY, 200, xtconstant.FIX_PRICE, 12.0
                )
                > 0
            )
            assert _wait_until(lambda: len(cb_a.trades) == 1 and len(cb_b.trades) == 1, timeout=3.0)
            time.sleep(0.08)

            assert all(o.account_id == "8880001" for o in cb_a.orders)
            assert all(t.account_id == "8880001" for t in cb_a.trades)
            assert all(o.account_id == "8880002" for o in cb_b.orders)
            assert all(t.account_id == "8880002" for t in cb_b.trades)
        finally:
            trader_a.stop()
            trader_b.stop()


def test_independent_account_recovery_and_scoped_cancel_all(
    capsys: Any,
) -> None:
    kernel = MockQmtKernel(
        account_ids=("8880001", "8880002"),
        initial_status="登录中",
        order_callback_delay_sec=0.02,
    )
    # 账号 A 先登录成功，账号 B 仍处于登录中
    kernel.accounts["8880001"].m_strStatus = "登录成功"

    with kernel:
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port)
        trader = XtQuantTrader("", session=404)
        trader.start()
        try:
            assert trader.connect() == 0
            # A 可正常下单，B 因未就绪被拦截
            oid_a = trader.order_stock(
                ACC_A, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
            )
            assert oid_a > 0
            assert (
                trader.order_stock(
                    ACC_B, "000001.SZ", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 12.0
                )
                == -1
            )

            # B 登录成功后独立完成恢复并可下单
            kernel.accounts["8880002"].m_strStatus = "登录成功"
            kernel.emit_account_callback("8880002")
            assert _wait_until(
                lambda: kernel.server is not None and kernel.server.ready, timeout=2.0
            )
            oid_b = trader.order_stock(
                ACC_B, "000001.SZ", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 12.0
            )
            assert oid_b > 0
            assert _wait_until(
                lambda: (
                    len(trader.query_stock_orders(ACC_A, cancelable_only=True)) == 1
                    and len(trader.query_stock_orders(ACC_B, cancelable_only=True)) == 1
                ),
                timeout=2.0,
            )

            # 按账号局部 cancel_all 只撤 A，不影响 B
            res_a = trader.client.cancel_all_orders(account_id="8880001")
            assert res_a["total"] == 1
            assert set(res_a["by_account"].keys()) == {"8880001"}
            assert _wait_until(
                lambda: len(trader.query_stock_orders(ACC_A, cancelable_only=True)) == 0,
                timeout=2.0,
            )
            assert len(trader.query_stock_orders(ACC_B, cancelable_only=True)) == 1

            # 不传 account_id 的 cancel_all 撤销剩余所有账号
            res_all = trader.client.cancel_all_orders()
            assert res_all["total"] == 1
            assert set(res_all["by_account"].keys()) == {"8880001", "8880002"}

            # doctor 输出多账号明细
            rc = _bootstrap.main(["doctor", "--ip", kernel.host, "--trade-port", str(kernel.port)])
            out = capsys.readouterr().out
            assert rc == 0
            assert "8880001" in out and "8880002" in out
        finally:
            trader.stop()


@dataclass
class _MockCancelErr:
    m_strAccountID: str = ""
    m_strOrderSysID: str = ""
    m_strExchangeID: str = "SH"
    m_strRemark: str = ""


def test_cancel_error_ignores_unconfigured_account_and_disambiguates_multi_account() -> None:
    kernel = MockQmtKernel(
        account_ids=("8880001", "8880002"),
        order_callback_delay_sec=0.02,
    )
    cb = _MultiCollector()
    with kernel:
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port)
        trader = XtQuantTrader("", session=405, callback=cb)
        trader.start()
        try:
            assert trader.connect() == 0
            assert cb.connected.wait(timeout=3.0)

            oid_a = trader.order_stock(
                ACC_A, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
            )
            oid_b = trader.order_stock(
                ACC_B, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
            )
            assert oid_a == oid_b and oid_a > 0
            assert _wait_until(lambda: len(cb.orders) == 2, timeout=3.0)
            sysid_a = trader.query_stock_orders(ACC_A)[0].order_sysid
            assert sysid_a

            # 非托管账号的撤单错误即使 sysid/order_id 与托管账号相同也必须被丢弃
            kernel.emit_cancel_error_callback(
                _MockCancelErr(
                    m_strAccountID="9999999",
                    m_strOrderSysID=sysid_a,
                    m_strRemark=mapper.encode_remark(oid_a, ""),
                ),
                "非托管账号拒撤",
            )
            # 多账号重叠 order_id 且无 account_id/sysid 与在途撤单上下文时，不应误归属
            kernel.emit_cancel_error_callback(
                _MockCancelErr(
                    m_strAccountID="",
                    m_strOrderSysID="",
                    m_strRemark=mapper.encode_remark(oid_a, ""),
                ),
                "歧义无账号拒撤",
            )
            time.sleep(0.1)
            assert cb.cancel_errors == []

            # 仅账号 B 发起异步撤单后，通过无 account_id 的 remark 可消除歧义并归属到 B
            kernel.cancel_behavior = lambda _sysid: True
            assert trader.cancel_order_stock_async(ACC_B, oid_b) > 0
            assert _wait_until(
                lambda: (
                    kernel.server is not None
                    and ("8880002", oid_b) in kernel.server._cancel_req_by_order
                ),
                timeout=2.0,
            )
            kernel.emit_cancel_error_callback(
                _MockCancelErr(
                    m_strAccountID="",
                    m_strOrderSysID="",
                    m_strRemark=mapper.encode_remark(oid_b, ""),
                ),
                "仅账号 B 拒撤",
            )
            assert _wait_until(lambda: len(cb.cancel_errors) == 1, timeout=2.0)
            assert cb.cancel_errors[0].account_id == "8880002"
            assert cb.cancel_errors[0].order_id == oid_b
        finally:
            trader.stop()


def test_sse_gap_reconcile_keeps_ready_account_live_while_other_unready() -> None:
    kernel = MockQmtKernel(
        account_ids=("8880001", "8880002"),
        initial_status="登录中",
        auto_fill_volume=True,
        order_callback_delay_sec=0.02,
    )
    kernel.accounts["8880001"].m_strStatus = "登录成功"
    cb = _MultiCollector()

    with kernel:
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port)
        trader = XtQuantTrader("", session=406, callback=cb, reconnect_delays=(0.05, 0.1))
        trader.sse_consumer.reconcile_retry_delay = 0.02
        trader.sse_consumer.reconcile_max_attempts = 5
        trader.start()
        try:
            assert trader.connect() == 0
            assert cb.connected.wait(timeout=3.0)

            oid1 = trader.order_stock(
                ACC_A, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
            )
            assert oid1 > 0
            assert _wait_until(lambda: len(cb.trades) == 1, timeout=3.0)

            # 模拟内核重启触发 gap=True，此时账号 B 仍未登录
            cb.connected.clear()
            kernel.advance_clock(seconds=2)
            kernel.restart_kernel(keep_port=True)

            # 停机窗口内分别为账号 A 和 B 写入一笔成交
            for acct_id, sysid, tid in (
                ("8880001", "770001", "TGAP_A"),
                ("8880002", "770002", "TGAP_B"),
            ):
                kernel.orders.append(
                    MockQmtOrder(
                        m_strAccountID=acct_id,
                        m_strInstrumentID="600000",
                        m_strExchangeID="SH",
                        m_strOrderSysID=sysid,
                        m_nOpType=23,
                        m_nOffsetFlag=48,
                        m_nDirection=48,
                        m_nOrderPriceType=50,
                        m_dLimitPrice=10.0,
                        m_nVolumeTotalOriginal=100,
                        m_nVolumeTraded=100,
                        m_dTradedPrice=10.0,
                        m_nOrderStatus=56,
                    )
                )
                kernel.deals.append(
                    MockQmtDeal(
                        m_strAccountID=acct_id,
                        m_strInstrumentID="600000",
                        m_strExchangeID="SH",
                        m_nOpType=23,
                        m_nOffsetFlag=48,
                        m_nDirection=48,
                        m_strTradeID=tid,
                        m_strTradeDate="20261224",
                        m_strTradeTime="101000",
                        m_dPrice=10.0,
                        m_nVolume=100,
                        m_dTradeAmount=1000.0,
                        m_strOrderSysID=sysid,
                    )
                )

            # SSE 必须迅速重连恢复，先完成账号 A 的补发并保持实时推送畅通
            assert cb.connected.wait(timeout=3.0)
            assert _wait_until(lambda: any(t.traded_id == "TGAP_A" for t in cb.trades), timeout=2.0)
            oid2 = trader.order_stock(
                ACC_A, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.5
            )
            assert oid2 > 0
            assert _wait_until(lambda: any(o.order_id == oid2 for o in cb.orders), timeout=2.0)

            # 随后账号 B 登录成功，应自动补发其 gap 期间遗漏的成交 TGAP_B
            kernel.accounts["8880002"].m_strStatus = "登录成功"
            kernel.emit_account_callback("8880002")
            assert _wait_until(lambda: any(t.traded_id == "TGAP_B" for t in cb.trades), timeout=2.0)
        finally:
            trader.stop()


def test_multi_account_cancel_all_continues_on_single_account_query_error() -> None:
    acc_c = StockAccount("8880003")
    kernel = MockQmtKernel(
        account_ids=("8880001", "8880002", "8880003"),
        order_callback_delay_sec=0.02,
    )
    with kernel:
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port)
        trader = XtQuantTrader("", session=407)
        trader.start()
        try:
            assert trader.connect() == 0
            for acc in (ACC_A, ACC_B, acc_c):
                assert (
                    trader.order_stock(
                        acc, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
                    )
                    > 0
                )
            assert _wait_until(
                lambda: all(
                    len(trader.query_stock_orders(acc, cancelable_only=True)) == 1
                    for acc in (ACC_A, ACC_B, acc_c)
                ),
                timeout=2.0,
            )

            assert kernel.server is not None
            orig_detail = kernel.server._get_trade_detail_data_fn
            assert orig_detail is not None

            def _flaky_detail(account_id: str, account_type: str, data_type: str) -> list[Any]:
                if account_id == "8880002" and data_type == "order":
                    raise RuntimeError("simulated order query failure for B")
                return orig_detail(account_id, account_type, data_type)

            kernel.server._get_trade_detail_data_fn = _flaky_detail
            res = trader.client.cancel_all_orders()
            assert len(res["cancelled"]) == 2
            assert len(res["failed"]) == 1
            assert res["failed"][0]["account_id"] == "8880002"
            assert "simulated order query failure" in res["failed"][0]["msg"]
            assert len(res["by_account"]["8880001"]["cancelled"]) == 1
            assert len(res["by_account"]["8880002"]["failed"]) == 1
            assert len(res["by_account"]["8880003"]["cancelled"]) == 1
        finally:
            trader.stop()


def test_trader_connect_rejects_unconfigured_account_filter() -> None:
    with MockQmtKernel(account_ids=("8880001", "8880002")) as kernel:
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port)
        trader = XtQuantTrader("", session=408, account_ids=["8880001", "9999999"])
        trader.start()
        try:
            assert trader.connect() == -1
            assert trader.connected is False
        finally:
            trader.stop()

"""离线 ``dry-run`` 仿真大 QMT 网关（Python API + CLI）测试。"""

from __future__ import annotations

import contextlib
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from typing import Any

import pytest

import xtbridge
from xtbridge import _config, xtconstant
from xtbridge.client import BridgeHttpClient
from xtbridge.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtbridge.xttype import StockAccount, XtOrder, XtOrderError, XtPosition, XtTrade

ACCOUNT = StockAccount("8880001")


def _wait_until(predicate: Callable[[], bool], timeout: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


class _DryCollector(XtQuantTraderCallback):
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.connected = threading.Event()
        self.disconnected = threading.Event()
        self.orders: list[XtOrder] = []
        self.trades: list[XtTrade] = []
        self.positions: list[XtPosition] = []
        self.order_errors: list[XtOrderError] = []

    def on_connected(self) -> None:
        self.connected.set()

    def on_disconnected(self) -> None:
        self.disconnected.set()

    def on_stock_order(self, order: XtOrder) -> None:
        with self.lock:
            self.orders.append(order)

    def on_stock_trade(self, trade: XtTrade) -> None:
        with self.lock:
            self.trades.append(trade)

    def on_stock_position(self, position: XtPosition) -> None:
        with self.lock:
            self.positions.append(position)

    def on_order_error(self, order_error: XtOrderError) -> None:
        with self.lock:
            self.order_errors.append(order_error)


def test_dry_run_context_manager_full_trade_accounting_and_config_restore() -> None:
    xtbridge.connect(ip="127.0.0.1", trade_port=19999, token="prev-tok")
    before = xtbridge.get_config()

    cb = _DryCollector()
    with xtbridge.dry_run(
        account_id="8880001",
        cash=100_000.0,
        auto_fill=True,
        commission_rate=0.001,
    ) as env:
        assert env.port > 0
        assert _config.is_force_remote_data() is True

        trader = XtQuantTrader("", session=501, callback=cb)
        trader.start()
        try:
            assert trader.connect() == 0
            assert cb.connected.wait(timeout=3.0)

            asset0 = trader.query_stock_asset(ACCOUNT)
            assert asset0 is not None and asset0.cash == 100_000.0

            # 买入 1000 股 @ 10.0，成交额 10000，佣金 10 -> 现金 89990，持仓 1000
            oid_buy = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 1000, xtconstant.FIX_PRICE, 10.0
            )
            assert oid_buy > 0
            assert _wait_until(lambda: len(cb.trades) == 1, timeout=3.0)

            asset1 = trader.query_stock_asset(ACCOUNT)
            assert asset1 is not None
            assert asset1.cash == pytest.approx(89_990.0)
            assert asset1.market_value == pytest.approx(10_000.0)
            assert asset1.total_asset == pytest.approx(99_990.0)
            pos1 = trader.query_stock_position(ACCOUNT, "600000.SH")
            assert pos1 is not None and pos1.volume == 1000 and pos1.can_use_volume == 1000

            # 价格上涨至 11.0，市值与浮盈实时更新
            env.set_price("600000.SH", 11.0)
            pos_up = trader.query_stock_position(ACCOUNT, "600000.SH")
            assert pos_up is not None
            assert pos_up.market_value == pytest.approx(11_000.0)
            assert pos_up.float_profit == pytest.approx(1_000.0)

            # 全部卖出 @ 11.0，成交额 11000，佣金 11 -> 现金 100979，持仓清空
            oid_sell = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_SELL, 1000, xtconstant.FIX_PRICE, 11.0
            )
            assert oid_sell > 0
            assert _wait_until(lambda: len(cb.trades) == 2, timeout=3.0)
            assert trader.query_stock_positions(ACCOUNT) == []
            asset2 = trader.query_stock_asset(ACCOUNT)
            assert asset2 is not None and asset2.cash == pytest.approx(100_979.0)

            # 资金不足被拒单
            oid_fail = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 100_000, xtconstant.FIX_PRICE, 100.0
            )
            assert oid_fail > 0
            assert _wait_until(lambda: len(cb.order_errors) == 1, timeout=3.0)
            assert cb.order_errors[0].error_msg is not None
            assert "可用资金不足" in cb.order_errors[0].error_msg
        finally:
            trader.stop()

    # 退出上下文后自动还原先前连接配置与远程行情开关
    after = xtbridge.get_config()
    assert after == before
    assert _config.is_force_remote_data() is False


def test_dry_run_manual_partial_fill_cancel_and_restart_drill() -> None:
    cb = _DryCollector()
    with xtbridge.dry_run(
        account_id="8880001",
        cash=50_000.0,
        auto_fill=False,
        commission_rate=0.0,
    ) as env:
        trader = XtQuantTrader("", session=502, callback=cb, reconnect_delays=(0.05, 0.1))
        trader.start()
        try:
            assert trader.connect() == 0
            assert cb.connected.wait(timeout=3.0)

            oid = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 1000, xtconstant.FIX_PRICE, 10.0
            )
            assert oid > 0
            assert _wait_until(
                lambda: any(
                    o.order_id == oid and o.order_status == xtconstant.ORDER_REPORTED
                    for o in cb.orders
                ),
                timeout=3.0,
            )

            # 挂单冻结 10000
            asset_frozen = trader.query_stock_asset(ACCOUNT)
            assert asset_frozen is not None
            assert asset_frozen.cash == pytest.approx(40_000.0)
            assert asset_frozen.frozen_cash == pytest.approx(10_000.0)

            # 手动部分成交 400 股，再撤掉剩余 600 股 -> 退回冻结资金 6000
            assert env.fill_order(oid, volume=400, price=10.0) is True
            assert _wait_until(lambda: len(cb.trades) == 1, timeout=3.0)
            assert trader.cancel_order_stock(ACCOUNT, oid) == 0
            assert _wait_until(
                lambda: any(
                    o.order_id == oid and o.order_status == xtconstant.ORDER_PART_CANCEL
                    for o in cb.orders
                ),
                timeout=3.0,
            )
            asset_after = trader.query_stock_asset(ACCOUNT)
            assert asset_after is not None
            assert asset_after.cash == pytest.approx(46_000.0)
            assert asset_after.frozen_cash == pytest.approx(0.0)

            # 注入下一笔拒单
            env.reject_next_order("模拟风控拒单")
            oid_rej = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
            )
            assert oid_rej > 0
            assert _wait_until(lambda: len(cb.order_errors) == 1, timeout=3.0)
            assert cb.order_errors[0].error_msg is not None
            assert "模拟风控拒单" in cb.order_errors[0].error_msg

            # 模拟大 QMT 重启：boot_id 切换、SSE 自动重连、历史委托保持完整
            old_boot = env.boot_id
            cb.disconnected.clear()
            cb.connected.clear()
            env.restart()
            assert env.boot_id != old_boot
            assert cb.disconnected.wait(timeout=3.0)
            assert cb.connected.wait(timeout=3.0)
            orders = trader.query_stock_orders(ACCOUNT)
            assert any(o.order_id == oid for o in orders)
        finally:
            trader.stop()


def test_dry_run_offline_xtdata_and_push_quote_and_single_line_mode(
    isolate_xtdata_modules: None,
) -> None:
    del isolate_xtdata_modules
    env = xtbridge.dry_run(
        account_id=["8880001", "8880002"],
        cash={"8880001": 100_000.0, "8880002": 200_000.0},
        prices={"600000.SH": 12.5},
        auto_fill=True,
    )
    try:
        xtdata: Any = xtbridge.xtdata

        xtdata.enable_hello = False
        ticks = xtdata.get_full_tick(["600000.SH"])
        assert ticks["600000.SH"]["lastPrice"] == pytest.approx(12.5)

        bars = xtdata.get_market_data_ex(["open", "close"], ["600000.SH"], period="1d", count=3)
        assert len(bars["600000.SH"]) == 3
        assert float(bars["600000.SH"]["close"].iloc[-1]) == pytest.approx(12.5)

        pushed: list[dict[str, Any]] = []
        sub_id = xtdata.subscribe_quote("600000.SH", period="1m", callback=pushed.append)
        assert sub_id > 0
        assert env.push_quote("600000.SH", 13.2) >= 1
        assert _wait_until(lambda: len(pushed) >= 1, timeout=3.0)
        assert pushed[-1]["600000.SH"][-1]["close"] == pytest.approx(13.2)
        xtdata.unsubscribe_quote(sub_id)
    finally:
        env.close()


def test_dry_run_cli_subprocess_starts_and_serves_requests() -> None:
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "xtbridge",
            "dry-run",
            "--port",
            "0",
            "--account",
            "8880001",
            "--account",
            "8880002",
            "--cash",
            "500000",
            "--auto-fill",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    try:
        assert proc.stdout is not None
        first_line = proc.stdout.readline()
        assert "http://127.0.0.1:" in first_line
        port = int(first_line.rsplit(":", 1)[1].strip())
        with contextlib.closing(BridgeHttpClient(f"http://127.0.0.1:{port}")) as client:
            ping = client.ping()
            assert ping["account_ids"] == ["8880001", "8880002"]
            assert ping["ready"] is True
            asset = client.request_json("GET", "/v1/asset", params={"account_id": "8880002"})
            assert asset["data"]["cash"] == pytest.approx(500_000.0)
    finally:
        proc.terminate()
        with contextlib.suppress(subprocess.TimeoutExpired):
            proc.wait(timeout=5.0)
        if proc.poll() is None:
            proc.kill()


def test_dry_run_preserves_explicit_prices_emits_zero_position_and_empty_market_data(
    isolate_xtdata_modules: None,
) -> None:
    del isolate_xtdata_modules
    cb = _DryCollector()
    with xtbridge.dry_run(
        account_id="8880001",
        cash=100_000.0,
        prices={"600000.SH": 10.0},
        positions=[{"stock_code": "600000.SH", "volume": 100, "avg_price": 8.0}],
        auto_fill=True,
        commission_rate=0.0,
    ) as env:
        xtdata: Any = xtbridge.xtdata
        xtdata.enable_hello = False

        # 初始化持仓未提供 last_price 时，不得覆盖显式传入的 prices 市价
        ticks = xtdata.get_full_tick(["600000.SH"])
        assert ticks["600000.SH"]["lastPrice"] == pytest.approx(10.0)

        # 空 stock_list 调用仿真后端 get_market_data 应返回 (0, n) 空表而非抛 ValueError
        empty_md = env.xtdata_backend.get_market_data(
            ["open", "close", "volume"], [], period="1d", count=3
        )
        assert empty_md["open"].shape == (0, 3)
        assert empty_md["close"].shape == (0, 3)
        assert empty_md["volume"].shape == (0, 3)

        trader = XtQuantTrader("", session=503, callback=cb)
        trader.start()
        try:
            assert trader.connect() == 0
            assert cb.connected.wait(timeout=3.0)

            pos0 = trader.query_stock_position(ACCOUNT, "600000.SH")
            assert pos0 is not None
            assert pos0.avg_price == pytest.approx(8.0)
            assert pos0.market_value == pytest.approx(1000.0)
            assert pos0.float_profit == pytest.approx(200.0)

            # 全部卖出清仓时，必须触发 volume=0 的持仓回调且查询结果为空
            oid = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_SELL, 100, xtconstant.FIX_PRICE, 10.0
            )
            assert oid > 0
            assert _wait_until(
                lambda: any(p.stock_code == "600000.SH" and p.volume == 0 for p in cb.positions),
                timeout=3.0,
            )
            assert trader.query_stock_positions(ACCOUNT) == []
        finally:
            trader.stop()

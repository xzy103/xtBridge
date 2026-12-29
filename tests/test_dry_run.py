"""离线仿真大 QMT 内核（``mock_qmt`` + ``dry_run`` Python API 与 CLI）测试。"""

from __future__ import annotations

import contextlib
import subprocess
import sys
from collections.abc import Generator
from typing import Any

import pytest

import xtbridge
from mock_kernel import TraderEventCollector, wait_until
from xtbridge import _config, xtconstant
from xtbridge.client import BridgeError, BridgeHttpClient
from xtbridge.xttrader import XtQuantTrader
from xtbridge.xttype import StockAccount

ACCOUNT = StockAccount("8880001")


@contextlib.contextmanager
def _connected_trader(
    session: int,
    *,
    reconnect_delays: tuple[float, ...] | None = None,
) -> Generator[tuple[XtQuantTrader, TraderEventCollector]]:
    cb = TraderEventCollector()
    trader = (
        XtQuantTrader("", session=session, callback=cb)
        if reconnect_delays is None
        else XtQuantTrader("", session=session, callback=cb, reconnect_delays=reconnect_delays)
    )
    trader.start()
    try:
        assert trader.connect() == 0
        assert cb.connected.wait(timeout=3.0)
        yield trader, cb
    finally:
        trader.stop()


def test_dry_run_requires_mock_qmt_and_mock_qmt_has_no_context_manager() -> None:
    with pytest.raises(RuntimeError, match="mock_qmt"):
        xtbridge.dry_run()

    with contextlib.closing(xtbridge.mock_qmt(account_ids=["8880001"])) as qmt:
        assert not hasattr(qmt, "__enter__")
        assert not hasattr(qmt, "__exit__")
        assert qmt.auto_fill is True
        assert qmt.allowed_ips == ["127.0.0.1"]
        assert isinstance(qmt.allowed_ips, list)


def test_mock_qmt_and_dry_run_full_trade_accounting_and_remote_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("XTBRIDGE_IP", "192.168.1.10")
    monkeypatch.setenv("XTBRIDGE_TRADE_PORT", "18766")
    monkeypatch.setenv("XTBRIDGE_DATA_PORT", "18767")
    xtbridge.connect(ip="127.0.0.1", trade_port=19999, token="prev-tok")
    before = xtbridge.get_config()

    with contextlib.closing(
        xtbridge.mock_qmt(
            account_ids=["8880001"],
            cash=100_000.0,
            commission_rate=0.001,
        )
    ) as qmt:
        # 原 connect 的远端 IP 与实盘端口参数保持不变，安全路由到本地 mock_qmt
        cfg = xtbridge.dry_run(
            ip="192.168.1.99",
            trade_port=18766,
            data_port=18767,
            token="prod-tok",
        )
        assert qmt.port > 0
        assert cfg.ip == "127.0.0.1"
        assert cfg.trade_port == qmt.port
        assert cfg.data_port == qmt.port
        assert _config.is_force_remote_data() is True

        with _connected_trader(501) as (trader, cb):
            asset0 = trader.query_stock_asset(ACCOUNT)
            assert asset0 is not None
            assert asset0.cash == 100_000.0

            # 默认 auto_fill=True：买入 1000 股 @ 10.0，成交额 10000，佣金 10 -> 现金 89990
            oid_buy = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 1000, xtconstant.FIX_PRICE, 10.0
            )
            assert oid_buy > 0
            assert wait_until(lambda: len(cb.trades) == 1)

            asset1 = trader.query_stock_asset(ACCOUNT)
            assert asset1 is not None
            assert asset1.cash == pytest.approx(89_990.0)
            assert asset1.market_value == pytest.approx(10_000.0)
            assert asset1.total_asset == pytest.approx(99_990.0)
            pos1 = trader.query_stock_position(ACCOUNT, "600000.SH")
            assert pos1 is not None
            assert pos1.volume == 1000
            assert pos1.can_use_volume == 1000

            # 价格上涨至 11.0，市值与浮盈实时更新
            qmt.set_price("600000.SH", 11.0)
            pos_up = trader.query_stock_position(ACCOUNT, "600000.SH")
            assert pos_up is not None
            assert pos_up.market_value == pytest.approx(11_000.0)
            assert pos_up.float_profit == pytest.approx(1_000.0)

            # 全部卖出 @ 11.0，成交额 11000，佣金 11 -> 现金 100979，持仓清空
            oid_sell = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_SELL, 1000, xtconstant.FIX_PRICE, 11.0
            )
            assert oid_sell > 0
            assert wait_until(lambda: len(cb.trades) == 2)
            assert trader.query_stock_positions(ACCOUNT) == []
            asset2 = trader.query_stock_asset(ACCOUNT)
            assert asset2 is not None
            assert asset2.cash == pytest.approx(100_979.0)

            # 资金不足被拒单
            oid_fail = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 100_000, xtconstant.FIX_PRICE, 100.0
            )
            assert oid_fail > 0
            assert wait_until(lambda: len(cb.order_errors) == 1)
            assert cb.order_errors[0].error_msg is not None
            assert "可用资金不足" in cb.order_errors[0].error_msg

    # 关闭全部 mock_qmt 后自动还原先前连接配置与远程行情开关
    assert xtbridge.get_config() == before
    assert _config.is_force_remote_data() is False


def test_mock_qmt_strict_account_and_token_validation() -> None:
    with contextlib.closing(xtbridge.mock_qmt(account_ids=["8880001"], token="secret-tok")) as qmt:
        # 令牌不匹配时拒绝访问
        xtbridge.dry_run(token="wrong-tok")
        with contextlib.closing(BridgeHttpClient(qmt.url, token="wrong-tok")) as bad_client:
            with pytest.raises(BridgeError) as exc_info:
                bad_client.request_json("GET", "/v1/asset", params={"account_id": "8880001"})
            assert exc_info.value.code == "UNAUTHORIZED"

        # 令牌匹配但账号不在 account_ids 中时严格报错（与大 QMT 引导脚本一致）
        xtbridge.dry_run(token="secret-tok")
        with contextlib.closing(BridgeHttpClient(qmt.url, token="secret-tok")) as ok_client:
            with pytest.raises(BridgeError) as acct_exc:
                ok_client.request_json("GET", "/v1/asset", params={"account_id": "9999999"})
            assert acct_exc.value.code == "ACCOUNT_MISMATCH"
        with _connected_trader(504) as (trader, _cb):
            assert trader.query_stock_asset(StockAccount("9999999")) is None
            assert (
                trader.order_stock(
                    StockAccount("9999999"),
                    "600000.SH",
                    xtconstant.STOCK_BUY,
                    100,
                    xtconstant.FIX_PRICE,
                    10.0,
                )
                == -1
            )


@pytest.mark.usefixtures("isolate_xtdata_modules")
def test_dual_mock_qmt_port_matching_and_non_mock_port_rejection() -> None:
    with (
        contextlib.closing(xtbridge.mock_qmt(account_ids=["8880001"], cash=200_000.0)) as trade_qmt,
        contextlib.closing(
            xtbridge.mock_qmt(account_ids=[], prices={"600000.SH": 15.5})
        ) as data_qmt,
    ):
        # 禁止连接不属于本进程 mock_qmt 的端口，防误连真实大 QMT
        with pytest.raises(RuntimeError, match="mock_qmt"):
            xtbridge.dry_run(trade_port=18766, data_port=data_qmt.port)
        with pytest.raises(RuntimeError, match="mock_qmt"):
            xtbridge.dry_run(trade_port=trade_qmt.port, data_port=18767)

        # 未显式指定端口时自动识别唯一的交易实例与纯行情实例
        cfg = xtbridge.dry_run()
        assert cfg.trade_port == trade_qmt.port
        assert cfg.data_port == data_qmt.port

        xtdata: Any = xtbridge.xtdata
        xtdata.enable_hello = False
        ticks = xtdata.get_full_tick(["600000.SH"])
        assert ticks["600000.SH"]["lastPrice"] == pytest.approx(15.5)

        with _connected_trader(505) as (trader, _cb):
            asset = trader.query_stock_asset(ACCOUNT)
            assert asset is not None
            assert asset.cash == pytest.approx(200_000.0)


def test_mock_qmt_manual_partial_fill_cancel_and_restart_drill() -> None:
    with contextlib.closing(
        xtbridge.mock_qmt(
            account_ids=["8880001"],
            cash=50_000.0,
            auto_fill=False,
            commission_rate=0.0,
        )
    ) as qmt:
        xtbridge.dry_run()
        with _connected_trader(502, reconnect_delays=(0.05, 0.1)) as (trader, cb):
            oid = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 1000, xtconstant.FIX_PRICE, 10.0
            )
            assert oid > 0
            assert cb.wait_order(oid, status=xtconstant.ORDER_REPORTED, timeout=3.0)

            # 挂单冻结 10000
            asset_frozen = trader.query_stock_asset(ACCOUNT)
            assert asset_frozen is not None
            assert asset_frozen.cash == pytest.approx(40_000.0)
            assert asset_frozen.frozen_cash == pytest.approx(10_000.0)

            # 手动部分成交 400 股，再撤掉剩余 600 股 -> 退回冻结资金 6000
            assert qmt.fill_order(oid, volume=400, price=10.0) is True
            assert wait_until(lambda: len(cb.trades) == 1)
            assert trader.cancel_order_stock(ACCOUNT, oid) == 0
            assert cb.wait_order(oid, status=xtconstant.ORDER_PART_CANCEL, timeout=3.0)
            asset_after = trader.query_stock_asset(ACCOUNT)
            assert asset_after is not None
            assert asset_after.cash == pytest.approx(46_000.0)
            assert asset_after.frozen_cash == pytest.approx(0.0)

            # 注入下一笔拒单
            qmt.reject_next_order("模拟风控拒单")
            oid_rej = trader.order_stock(
                ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
            )
            assert oid_rej > 0
            assert wait_until(lambda: len(cb.order_errors) == 1)
            assert cb.order_errors[0].error_msg is not None
            assert "模拟风控拒单" in cb.order_errors[0].error_msg

            # 模拟大 QMT 重启：boot_id 切换、SSE 自动重连、历史委托保持完整
            old_boot = qmt.boot_id
            cb.disconnected.clear()
            cb.connected.clear()
            qmt.restart()
            assert qmt.boot_id != old_boot
            assert cb.disconnected.wait(timeout=3.0)
            assert cb.connected.wait(timeout=3.0)
            orders = trader.query_stock_orders(ACCOUNT)
            assert any(o.order_id == oid for o in orders)


@pytest.mark.usefixtures("isolate_xtdata_modules")
def test_mock_qmt_offline_xtdata_and_push_quote() -> None:
    with contextlib.closing(
        xtbridge.mock_qmt(
            account_ids=["8880001", "8880002"],
            cash={"8880001": 100_000.0, "8880002": 200_000.0},
            positions={
                "8880001": [{"stock_code": "600000.SH", "volume": 200, "avg_price": 11.0}],
                "8880002": [{"stock_code": "000001.SZ", "volume": 300, "avg_price": 9.5}],
            },
            prices={"600000.SH": 12.5},
        )
    ) as qmt:
        xtbridge.dry_run()
        with _connected_trader(506) as (trader, _cb):
            p1 = trader.query_stock_position(StockAccount("8880001"), "600000.SH")
            p2 = trader.query_stock_position(StockAccount("8880002"), "000001.SZ")
            assert p1 is not None
            assert p1.volume == 200
            assert p2 is not None
            assert p2.volume == 300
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
        assert qmt.push_quote("600000.SH", 13.2) >= 1
        assert wait_until(lambda: len(pushed) >= 1)
        assert pushed[-1]["600000.SH"][-1]["close"] == pytest.approx(13.2)
        xtdata.unsubscribe_quote(sub_id)


def test_dry_run_cli_subprocess_starts_and_serves_requests() -> None:
    proc = subprocess.Popen(
        [
            sys.executable,
            "-X",
            "utf8",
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


@pytest.mark.usefixtures("isolate_xtdata_modules")
def test_mock_qmt_preserves_explicit_prices_emits_zero_position_and_empty_market_data() -> None:
    with contextlib.closing(
        xtbridge.mock_qmt(
            account_ids=["8880001"],
            cash=100_000.0,
            prices={"600000.SH": 10.0},
            positions=[{"stock_code": "600000.SH", "volume": 100, "avg_price": 8.0}],
            commission_rate=0.0,
        )
    ) as qmt:
        xtbridge.dry_run()
        xtdata: Any = xtbridge.xtdata
        xtdata.enable_hello = False

        # 初始化持仓未提供 last_price 时，不得覆盖显式传入的 prices 市价
        ticks = xtdata.get_full_tick(["600000.SH"])
        assert ticks["600000.SH"]["lastPrice"] == pytest.approx(10.0)

        # 空 stock_list 调用仿真后端 get_market_data 应返回 (0, n) 空表而非抛 ValueError
        empty_md = qmt.xtdata_backend.get_market_data(
            ["open", "close", "volume"], [], period="1d", count=3
        )
        assert empty_md["open"].shape == (0, 3)
        assert empty_md["close"].shape == (0, 3)
        assert empty_md["volume"].shape == (0, 3)

        with _connected_trader(503) as (trader, cb):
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
            assert wait_until(
                lambda: any(p.stock_code == "600000.SH" and p.volume == 0 for p in cb.positions)
            )
            assert trader.query_stock_positions(ACCOUNT) == []

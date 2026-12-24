"""xtbridge 交易核心与内核协议自动化测试套件。"""

from __future__ import annotations

import ast
import contextlib
import datetime
import gc
import http.client
import json
import socket
import subprocess
import sys
import threading
import time
import tomllib
import types
from collections.abc import Callable, Generator
from pathlib import Path
from typing import Any, cast

import pytest

import xtbridge
from mock_kernel import (
    MockContextInfo,
    MockPassorderArguments,
    MockQmtAccount,
    MockQmtDeal,
    MockQmtKernel,
    MockQmtOrder,
    MockQmtOrderTag,
    MockQmtPosition,
)
from xtbridge import _bootstrap, xtconstant
from xtbridge.client import BridgeError, BridgeHttpClient
from xtbridge.kernel import RUNTIMES_ATTR, KernelConfig, KernelServer, mapper, mount
from xtbridge.kernel.audit import AuditLogger
from xtbridge.kernel.registry import (
    FOREIGN_ORDER_ID_BASE,
    OrderRegistry,
    compute_boot_base,
)
from xtbridge.sse import SseEventConsumer
from xtbridge.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtbridge.xttype import StockAccount, XtOrder, XtOrderError, XtTrade

REPO_ROOT = Path(__file__).resolve().parent.parent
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


class RecordingCallback(XtQuantTraderCallback):
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.connected = threading.Event()
        self.disconnected = threading.Event()
        self.connected_count = 0
        self.disconnected_count = 0
        self.orders: list[XtOrder] = []
        self.trades: list[XtTrade] = []
        self.order_errors: list[XtOrderError] = []
        self.cancel_errors: list[Any] = []
        self.assets: list[Any] = []
        self.positions: list[Any] = []
        self.account_statuses: list[Any] = []
        self.order_async_resps: list[Any] = []
        self.cancel_async_resps: list[Any] = []

    def _record(self, target: list[Any], item: Any) -> None:
        with self.lock:
            target.append(item)

    def on_connected(self) -> None:
        with self.lock:
            self.connected_count += 1
        self.connected.set()

    def on_disconnected(self) -> None:
        with self.lock:
            self.disconnected_count += 1
        self.disconnected.set()

    def on_stock_order(self, order: XtOrder) -> None:
        self._record(self.orders, order)

    def on_stock_trade(self, trade: XtTrade) -> None:
        self._record(self.trades, trade)

    def on_order_error(self, order_error: XtOrderError) -> None:
        self._record(self.order_errors, order_error)

    def on_cancel_error(self, cancel_error: Any) -> None:
        self._record(self.cancel_errors, cancel_error)

    def on_stock_asset(self, asset: Any) -> None:
        self._record(self.assets, asset)

    def on_stock_position(self, position: Any) -> None:
        self._record(self.positions, position)

    def on_account_status(self, status: Any) -> None:
        self._record(self.account_statuses, status)

    def on_order_stock_async_response(self, response: Any) -> None:
        self._record(self.order_async_resps, response)

    def on_cancel_order_stock_async_response(self, response: Any) -> None:
        self._record(self.cancel_async_resps, response)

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


@contextlib.contextmanager
def _running_kernel(
    kernel: MockQmtKernel | None = None,
    **kernel_kwargs: Any,
) -> Generator[MockQmtKernel, None, None]:
    k = kernel if kernel is not None else MockQmtKernel(**kernel_kwargs)
    k.start()
    try:
        yield k
    finally:
        k.stop()


@contextlib.contextmanager
def _bridge_session(
    kernel: MockQmtKernel | None = None,
    *,
    session: int = 0,
    auto_start: bool = True,
    attach_callback: bool = True,
    **trader_kwargs: Any,
) -> Generator[tuple[MockQmtKernel, XtQuantTrader, RecordingCallback], None, None]:
    cb = RecordingCallback()
    with _running_kernel(kernel) as k:
        xtbridge.connect(ip=k.host, trade_port=k.port)
        trader = XtQuantTrader(
            session=session,
            callback=cb if attach_callback else None,
            **trader_kwargs,
        )
        try:
            if auto_start:
                trader.start()
                assert trader.connect() == 0
                if attach_callback:
                    assert cb.connected.wait(timeout=2.0)
            yield k, trader, cb
        finally:
            trader.stop()


def _raw_http(
    kernel: MockQmtKernel,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, Any]]:
    with contextlib.closing(http.client.HTTPConnection(kernel.host, kernel.port, timeout=3.0)) as c:
        c.request(method, path, body=body, headers=headers or {})
        resp = c.getresponse()
        return resp.status, json.loads(resp.read().decode("utf-8"))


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
    op_type: int = 23,
    cancel_info: str = "",
    error_msg: str = "",
    opt_name: str = "限价买入",
) -> MockQmtOrder:
    return MockQmtOrder(
        m_strAccountID="8880001",
        m_strInstrumentID=instrument,
        m_strExchangeID=exchange,
        m_strOrderSysID=sysid,
        m_nOpType=op_type,
        m_nOffsetFlag=48,
        m_nDirection=48,
        m_nOrderPriceType=50,
        m_dLimitPrice=price,
        m_nVolumeTotalOriginal=volume,
        m_nVolumeTraded=traded,
        m_dTradedPrice=traded_price,
        m_nOrderStatus=status,
        m_strCancelInfo=cancel_info,
        m_strErrorMsg=error_msg,
        m_strOptName=opt_name,
        m_strRemark=remark,
        m_xtTag=MockQmtOrderTag(m_strStrategyName=strategy) if strategy is not None else None,
    )


def _make_deal(
    *,
    trade_id: str,
    sysid: str,
    instrument: str = "600000",
    exchange: str = "SH",
    price: float = 10.0,
    volume: int = 100,
    trade_time: str = "103000",
    remark: str = "",
) -> MockQmtDeal:
    return MockQmtDeal(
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
    trade_time: str = "103000",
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
        _make_deal(
            trade_id=trade_id,
            sysid=sysid,
            instrument=instrument,
            exchange=exchange,
            price=price,
            volume=volume,
            trade_time=trade_time,
            remark=remark,
        ),
    )


# ======================== 包卫生与引导壳检查 ========================


def test_version_matches_pyproject() -> None:
    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert xtbridge.__version__ == pyproject["project"]["version"]


def test_lazy_xtdata_proxy_and_missing_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delitem(sys.modules, "xtbridge.xtdata", raising=False)
    monkeypatch.delitem(xtbridge.__dict__, "xtdata", raising=False)
    monkeypatch.setattr(sys, "platform", "win32")

    fake_xtdata = types.ModuleType("xtquant.xtdata")
    fake_xtquant = types.ModuleType("xtquant")
    cast(Any, fake_xtquant).xtdata = fake_xtdata
    monkeypatch.setitem(sys.modules, "xtquant", fake_xtquant)
    monkeypatch.setitem(sys.modules, "xtquant.xtdata", fake_xtdata)

    loaded = xtbridge.xtdata
    assert loaded._xtbridge_native is fake_xtdata

    monkeypatch.delitem(sys.modules, "xtbridge.xtdata", raising=False)
    monkeypatch.delitem(xtbridge.__dict__, "xtdata", raising=False)
    monkeypatch.setitem(sys.modules, "xtquant", types.ModuleType("xtquant"))
    monkeypatch.delitem(sys.modules, "xtquant.xtdata", raising=False)
    with pytest.raises(ImportError, match="xtquant"):
        _ = xtbridge.xtdata


def test_bootstrap_is_gbk_clean_and_valid_python() -> None:
    text = _bootstrap.BOOTSTRAP_SCRIPT
    assert text.splitlines()[0].strip() == "#coding:gbk"
    # 确保全部字符均可无损编码为 GBK，粘贴进大 QMT 编辑器不乱码
    text.encode("gbk")
    ast.parse(text)


def test_print_bootstrap_and_cli(capsys: pytest.CaptureFixture[str]) -> None:
    assert xtbridge.print_bootstrap() is None
    out = capsys.readouterr().out
    assert "大 QMT" in out
    assert _bootstrap.BOOTSTRAP_SCRIPT.rstrip() in out

    assert _bootstrap.main(["bootstrap"]) == 0
    assert capsys.readouterr().out == out

    assert _bootstrap.main([]) == 0
    assert capsys.readouterr().out == out

    assert _bootstrap.main(["--help"]) == 0
    assert "xtbridge bootstrap" in capsys.readouterr().out

    assert _bootstrap.main(["unknown"]) == 2
    assert "未知参数" in capsys.readouterr().err

    proc = subprocess.run(
        [sys.executable, "-m", "xtbridge", "bootstrap"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    assert proc.returncode == 0
    assert _bootstrap.BOOTSTRAP_SCRIPT.rstrip() in proc.stdout


# ======================== Mapper & Registry 单元测试 ========================


def test_mapper_sentinels_status_and_qmt_fields() -> None:
    assert mapper.clean_int(2_147_483_647, -1) == -1
    assert mapper.clean_float(1.7976931348623157e308) == 0.0
    assert mapper.clean_float(float("nan")) == 0.0
    assert mapper.clean_float(float("inf")) == 0.0

    assert mapper.map_account_status_str("登录成功") == xtconstant.ACCOUNT_STATUS_OK
    assert mapper.map_account_status_str("登录失败") == xtconstant.ACCOUNT_STATUS_FAIL
    assert mapper.map_account_status_str("账号登录失败请重试") == xtconstant.ACCOUNT_STATUS_FAIL
    assert mapper.map_account_status_str("数据刷新校正中") == xtconstant.ACCOUNT_STATUS_CORRECTING
    assert mapper.map_account_status_str("初始化中") == xtconstant.ACCOUNT_STATUS_INITING
    assert mapper.map_account_status_str("登陆中") == xtconstant.ACCOUNT_STATUSING
    assert mapper.map_account_status_str("连接中") == xtconstant.ACCOUNT_STATUS_WAITING_LOGIN
    assert mapper.map_account_status_str("收盘后") == xtconstant.ACCOUNT_STATUS_CLOSED
    assert mapper.map_account_status_str("未知神秘状态") == xtconstant.ACCOUNT_STATUS_INVALID

    assert mapper.decode_remark(mapper.encode_remark(822826, "probe_limit_test")) == (
        822826,
        "probe_limit_test",
    )
    assert mapper.decode_remark("q9001") == (9001, "")
    assert mapper.decode_remark("plain_remark") == (None, "plain_remark")

    raw_order = _make_order(
        instrument="601668",
        sysid="243933",
        op_type=2_147_483_647,  # 外部申购单哨兵值
        price=4.4,
        status=57,
        cancel_info="废单原因测试",
        opt_name="申购买入",  # 严禁误用为 strategy_name
        remark="q822826|my_remark",
        strategy="xtbridge_limit_probe",
    )
    mapped = mapper.map_order(raw_order, order_id=822826)
    assert mapped["stock_code"] == "601668.SH"
    assert mapped["order_type"] == xtconstant.STOCK_BUY
    assert mapped["price_type"] == xtconstant.FIX_PRICE
    assert mapped["strategy_name"] == "xtbridge_limit_probe"
    assert mapped["order_remark"] == "my_remark"
    assert mapped["status_msg"] == "废单原因测试"
    assert mapped["secu_account"] == ""

    err_args = MockPassorderArguments(
        accountID="8880001",
        orderCode="601668.SH",
        opType=23,
        prType=50,
        modelPrice=4.4,
        modelVolume=1.0,
        strategyName="q823632|probe_err",
    )
    assert mapper.extract_order_error_identity(err_args) == (
        "8880001",
        823632,
        "probe_err",
        "601668.SH",
    )


def test_map_asset_deducts_frozen_cash_without_double_deduction() -> None:
    # 1. 中航证券大 QMT 实盘样本：空仓挂单时 m_dAvailable 未扣减 m_dFrozenCash
    asset = mapper.map_asset(
        MockQmtAccount(
            m_dAvailable=500.12,
            m_dFrozenCash=440.088,
            m_dInstrumentValue=0.0,
            m_dBalance=500.12,
            m_dFetchBalance=500.12,
        )
    )
    assert asset["cash"] == pytest.approx(60.032)
    assert asset["frozen_cash"] == pytest.approx(440.088)
    assert asset["total_asset"] == pytest.approx(500.12)

    # 2. 有持仓且 m_dAvailable 未扣减冻结资金
    raw_with_pos = MockQmtAccount(
        m_dAvailable=500.12,
        m_dFrozenCash=440.088,
        m_dInstrumentValue=10_000.0,
        m_dBalance=10_500.12,
        m_dFetchBalance=500.12,
    )
    assert mapper.map_asset(raw_with_pos)["cash"] == pytest.approx(60.032)

    # 3. 券商已扣减 m_dFrozenCash：不得重复扣减
    raw_already_deducted = MockQmtAccount(
        m_dAvailable=60.032,
        m_dFrozenCash=440.088,
        m_dInstrumentValue=10_000.0,
        m_dBalance=10_500.12,
        m_dFetchBalance=60.032,
    )
    assert mapper.map_asset(raw_already_deducted)["cash"] == pytest.approx(60.032)

    # 4. 无冻结资金时直接保持 m_dAvailable
    raw_no_frozen = MockQmtAccount(
        m_dAvailable=500.12,
        m_dFrozenCash=0.0,
        m_dInstrumentValue=0.0,
        m_dBalance=500.12,
        m_dFetchBalance=500.12,
    )
    assert mapper.map_asset(raw_no_frozen)["cash"] == pytest.approx(500.12)


def test_map_position_and_trade_real_etf_field_shapes() -> None:
    # 还原 2026-12-22 实盘 ETF 持仓探针 CPositionDetail 真实属性
    raw_pos = types.SimpleNamespace(
        m_strAccountID="010400007949",
        m_strInstrumentID="159980",
        m_strExchangeID="SZ",
        m_nVolume=100,
        m_nCanUseVolume=100,
        m_dOpenPrice=1.9135001,
        m_dAvgOpenPrice=1.862,
        m_dMarketValue=186.1,
        m_dInstrumentValue=186.1,
        m_nFrozenVolume=0,
        m_nOnRoadVolume=0,
        m_nYesterdayVolume=0,
        m_nDirection=48,
        m_dLastPrice=1.861,
        m_dProfitRate=-0.027436634439508754,
        m_strStockHolder="0366327747",
        m_strInstrumentName="有色ETF大成",
        m_dFloatProfit=-0.1,
        m_dPositionProfit=-5.25,
        m_strOpenDate="",
    )
    pos = mapper.map_position(raw_pos)
    assert pos["stock_code"] == "159980.SZ"
    assert pos["open_price"] == pytest.approx(1.862)
    assert pos["avg_price"] == pytest.approx(1.9135001)
    assert pos["secu_account"] == "0366327747"
    assert pos["float_profit"] == pytest.approx(-0.1)
    assert pos["position_profit"] == pytest.approx(-5.25)

    # 当 m_dAvgOpenPrice 为 0（如部分历史持仓）时 open_price 回退到 m_dOpenPrice
    raw_pos_no_avg_open = types.SimpleNamespace(
        m_strAccountID="010400007949",
        m_strInstrumentID="600000",
        m_strExchangeID="SH",
        m_nVolume=200,
        m_nCanUseVolume=200,
        m_dOpenPrice=10.5,
        m_dAvgOpenPrice=0.0,
        m_dMarketValue=2100.0,
        m_strStockHolder="A123456789",
    )
    pos_fallback = mapper.map_position(raw_pos_no_avg_open)
    assert pos_fallback["open_price"] == pytest.approx(10.5)
    assert pos_fallback["avg_price"] == pytest.approx(10.5)

    # 还原 CDealDetail 真实属性：无 m_nOpType、无 m_strSecuAccount、含 m_dComssion 与 m_xtTag
    raw_deal = types.SimpleNamespace(
        m_strAccountID="010400007949",
        m_strInstrumentID="159980",
        m_strExchangeID="SZ",
        m_nOffsetFlag=48,
        m_nDirection=48,
        m_strTradeID="0104000029405508",
        m_strTradeDate="20261222",
        m_strTradeTime="110621",
        m_dPrice=1.862,
        m_nVolume=100,
        m_dTradeAmount=186.2,
        m_strOrderSysID="221482",
        m_strRemark="",
        m_dComssion=0.25,
        m_strInstrumentName="有色ETF大成",
        m_xtTag=MockQmtOrderTag(m_strStrategyName="deal_tag_strat"),
    )
    trade = mapper.map_trade(raw_deal, order_id=900_000_001)
    assert trade["stock_code"] == "159980.SZ"
    assert trade["order_type"] == xtconstant.STOCK_BUY
    assert trade["commission"] == pytest.approx(0.25)
    assert trade["strategy_name"] == "deal_tag_strat"
    assert trade["secu_account"] == ""


def test_registry_boot_range_recovery_and_day_rollover() -> None:
    dt1 = datetime.datetime(2026, 12, 21, 9, 30, 0)
    reg = OrderRegistry(pending_cancel_timeout=0.5, now_dt=dt1)
    assert reg.boot_base == compute_boot_base(dt1)
    assert reg.ready is False

    own_order = _make_order(sysid="111111", remark="q400000000|hello", strategy="strat_a")
    foreign_order = _make_order(
        instrument="000001",
        exchange="SZ",
        sysid="222222",
        price=12.0,
        volume=200,
        remark="manual_order",
    )
    assert reg.recover_from_orders([own_order, foreign_order]) == 1
    assert reg.ready is True
    assert reg.get_sysid(400_000_000) == "111111"
    assert reg.next_order_id == 400_000_001
    foreign_id = reg.get_order_id_by_sysid("222222")
    assert FOREIGN_ORDER_ID_BASE <= foreign_id <= 999_999_998

    # 待撤单超时清理
    rec = reg.allocate_order(
        account_id="8880001",
        stock_code="600000.SH",
        order_type=23,
        order_volume=100,
        price_type=11,
        price=10.0,
        strategy_name="s",
        order_remark="r",
    )
    reg.enqueue_pending_cancel(rec.order_id, now_mono=10.0)
    assert reg.expire_pending_cancels(10.2) == []
    expired = reg.expire_pending_cancels(10.6)
    assert len(expired) == 1 and expired[0].order_id == rec.order_id

    # 跨日重置
    dt2 = datetime.datetime(2026, 12, 22, 9, 0, 0)
    reg.reset_for_new_day(dt2.date(), now_dt=dt2)
    assert reg.ready is False
    assert reg.orders_by_id == {}
    assert reg.sysid_to_id == {}


# ======================== 协议安全校验测试 ========================


def test_security_auth_version_ip_and_body_limit() -> None:
    with _running_kernel(token="secret-tok", allowed_ips=("127.0.0.1",)) as kernel:
        # /v1/ping 未带 token 只返回 version
        status, payload = _raw_http(kernel, "GET", "/v1/ping")
        assert status == 200 and payload["ok"] is True
        assert payload["data"] == {"version": xtbridge.__version__}

        # /v1/ping 带正确 token 返回完整健康状态
        status, payload = _raw_http(
            kernel, "GET", "/v1/ping", headers={"X-Bridge-Token": "secret-tok"}
        )
        assert status == 200 and "boot_id" in payload["data"]

        # 业务接口缺少/错误 token 返回 401
        status, payload = _raw_http(
            kernel,
            "GET",
            "/v1/asset?account_id=8880001",
            headers={"X-Bridge-Token": "wrong", "X-Bridge-Version": xtbridge.__version__},
        )
        assert status == 401 and payload["code"] == "UNAUTHORIZED"

        # 版本不一致返回 409
        status, payload = _raw_http(
            kernel,
            "GET",
            "/v1/asset?account_id=8880001",
            headers={"X-Bridge-Token": "secret-tok", "X-Bridge-Version": "9.9.9"},
        )
        assert status == 409 and payload["code"] == "VERSION_MISMATCH"

        # 请求体超限返回 413
        oversized = b"{" + b"a" * (300 * 1024) + b"}"
        status, payload = _raw_http(
            kernel,
            "POST",
            "/v1/orders",
            headers={
                "X-Bridge-Token": "secret-tok",
                "X-Bridge-Version": xtbridge.__version__,
                "Content-Length": str(len(oversized)),
            },
            body=oversized,
        )
        assert status == 413 and payload["code"] == "BODY_TOO_LARGE"

    # IP 白名单拒绝
    with _running_kernel(allowed_ips=("10.255.255.1",)) as blocked:
        status, payload = _raw_http(blocked, "GET", "/v1/ping")
        assert status == 403 and payload["code"] == "FORBIDDEN_IP"


# ======================== 端到端交易与 SSE 测试 ========================


def test_queries_immediate_order_race_free_query_and_pending_cancel() -> None:
    kernel = MockQmtKernel(order_callback_delay_sec=0.12, cancel_callback_delay_sec=0.04)
    kernel.positions.append(
        MockQmtPosition(
            m_strAccountID="8880001",
            m_strInstrumentID="600000",
            m_strExchangeID="SH",
            m_nVolume=1000,
            m_nCanUseVolume=1000,
            m_dOpenPrice=8.5,
            m_dMarketValue=8600.0,
            m_dLastPrice=8.6,
        )
    )
    with _bridge_session(kernel, session=101) as (_, trader, cb):
        assert trader.subscribe(DEFAULT_ACCOUNT) == 0

        asset = trader.query_stock_asset(DEFAULT_ACCOUNT)
        assert asset is not None and asset.cash == 100_000.0

        positions = trader.query_stock_positions(DEFAULT_ACCOUNT)
        assert len(positions) == 1 and positions[0].stock_code == "600000.SH"
        single_pos = trader.query_stock_position(DEFAULT_ACCOUNT, "600000.SH")
        assert single_pos is not None and single_pos.volume == 1000
        assert trader.query_stock_position(DEFAULT_ACCOUNT, "000001.SZ") is None

        # 下单（sync_wait_ms=0）立即返回 order_id
        order_id = trader.order_stock(
            DEFAULT_ACCOUNT,
            "601668.SH",
            xtconstant.STOCK_BUY,
            100,
            xtconstant.FIX_PRICE,
            4.40,
            strategy_name="strat_e2e",
            order_remark="rem_e2e",
        )
        assert order_id > 0

        # 柜台回报尚未到达前，查单返回 ORDER_WAIT_REPORTING (49)，不返回 None
        pending_order = trader.query_stock_order(DEFAULT_ACCOUNT, order_id)
        assert pending_order is not None
        assert pending_order.order_status == xtconstant.ORDER_WAIT_REPORTING
        assert pending_order.order_remark == "rem_e2e"

        cancelable = trader.query_stock_orders(DEFAULT_ACCOUNT, cancelable_only=True)
        assert any(o.order_id == order_id for o in cancelable)

        # sysid 尚未到位时提前撤单，应进入 pending_cancels 并在回报到位后自动发 cancel()
        assert trader.cancel_order_stock(DEFAULT_ACCOUNT, order_id) == 0

        assert _wait_until(lambda: len(kernel.cancel_calls) == 1, timeout=2.0)
        assert cb.wait_order(order_id, status=xtconstant.ORDER_CANCELED)
        assert trader.query_stock_orders(DEFAULT_ACCOUNT, cancelable_only=True) == []
        assert trader.unsubscribe(DEFAULT_ACCOUNT) == 0


def test_order_stock_sync_wait_ms_accept_reject_and_timeout() -> None:
    with _bridge_session(
        MockQmtKernel(order_callback_delay_sec=0.05),
        session=102,
        sync_wait_ms=500,
    ) as (kernel, trader, cb):
        # 正常回包：窗口内收到已报状态，且首条 on_stock_order(status=50) 不应被去重吞掉
        oid = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid > 0
        reported = trader.query_stock_order(DEFAULT_ACCOUNT, oid)
        assert reported is not None and reported.order_status == xtconstant.ORDER_REPORTED
        assert cb.wait_order(oid, status=xtconstant.ORDER_REPORTED, require_sysid=True)

        # 柜台拒单：窗口内收到 orderError_callback -> 返回 -1，且推送 on_order_error
        kernel.reject_msg = "[COUNTER] 委托数量应该是100的整数倍"
        kernel.reject_delay_sec = 0.03
        bad_oid = trader.order_stock(
            DEFAULT_ACCOUNT,
            "601668.SH",
            xtconstant.STOCK_BUY,
            1,
            xtconstant.FIX_PRICE,
            4.40,
            strategy_name="s_err",
            order_remark="r_err",
        )
        assert bad_oid == -1
        assert _wait_until(lambda: len(cb.order_errors) == 1, timeout=2.0)
        assert cb.order_errors[0].error_msg == "[COUNTER] 委托数量应该是100的整数倍"
        assert cb.order_errors[0].strategy_name == "s_err"
        assert cb.order_errors[0].order_remark == "r_err"

        # 等待超时：返回有效 order_id（status=49）
        kernel.reject_msg = None
        kernel.suppress_order_callback = True
        timeout_oid = trader.order_stock(
            DEFAULT_ACCOUNT,
            "601668.SH",
            xtconstant.STOCK_BUY,
            100,
            xtconstant.FIX_PRICE,
            4.40,
            sync_wait_ms=80,
        )
        assert timeout_oid > 0


def test_order_timeout_retry_idempotent_and_boot_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 场景 1：同 boot_id 下首次读超时，自动重发一次且只调用一次 passorder
    with _bridge_session(session=103, attach_callback=False) as (kernel, trader, _cb):
        trader.client.order_timeout = 0.15
        orig_request_once = trader.client._request_once
        order_calls = 0

        def _timeout_first(*args: Any, **kwargs: Any) -> tuple[int, dict[str, Any]]:
            nonlocal order_calls
            if len(args) >= 2 and args[0] == "POST" and args[1] == "/v1/orders":
                order_calls += 1
                if order_calls == 1:
                    # 首次请求实际先送达内核，再模拟客户端读响应超时
                    orig_request_once(*args, **kwargs)
                    raise TimeoutError("simulated read timeout")
            return orig_request_once(*args, **kwargs)

        monkeypatch.setattr(trader.client, "_request_once", _timeout_first)
        oid = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid > 0
        assert order_calls == 2
        assert len(kernel.passorder_calls) == 1

        # 场景 2：超时窗口内内核重启，expected_boot_id 不匹配 -> BOOT_ID_MISMATCH 禁止二次下单
        old_boot_id = trader.client.boot_id
        kernel.restart_kernel(keep_port=True)
        assert _wait_until(
            lambda: kernel.server is not None and kernel.server.boot_id != old_boot_id,
            timeout=2.0,
        )

        # 直接通过 client 发带旧 expected_boot_id 的重试请求
        with pytest.raises(BridgeError) as exc_info:
            trader.client.place_order(
                {
                    "client_req_id": "req-after-restart",
                    "expected_boot_id": old_boot_id,
                    "account_id": "8880001",
                    "stock_code": "601668.SH",
                    "order_type": xtconstant.STOCK_BUY,
                    "order_volume": 100,
                    "price_type": xtconstant.FIX_PRICE,
                    "price": 4.40,
                }
            )
        assert exc_info.value.code == "BOOT_ID_MISMATCH"
        assert len(kernel.passorder_calls) == 1


def test_account_callback_dedup_and_sse_gap_reconciliation() -> None:
    with _bridge_session(
        MockQmtKernel(auto_fill_volume=True, order_callback_delay_sec=0.02),
        session=104,
        reconnect_delays=(0.05, 0.1),
    ) as (kernel, trader, cb):
        # 连续推送 10 次相同资金，仅首次应入缓冲并广播
        for _ in range(10):
            kernel.emit_account_callback()
        assert _wait_until(lambda: len(cb.assets) >= 1, timeout=2.0)
        time.sleep(0.1)
        assert len(cb.assets) == 1
        assert len(cb.account_statuses) == 1

        # 正常成交闭环
        oid1 = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid1 > 0
        assert _wait_until(lambda: len(cb.trades) == 1, timeout=2.0)
        assert len(trader.query_stock_trades(DEFAULT_ACCOUNT)) == 1

        # 模拟内核重启 + 停机窗口内产生新委托与成交 -> hello.gap=true 自动对账补发
        cb.connected.clear()
        kernel.restart_kernel(keep_port=True)
        missed_order, missed_deal = _make_filled_pair(
            trade_id="TMISSED01",
            sysid="888888",
            price=10.5,
            remark="q864000001|missed",
            strategy="s_missed",
        )
        kernel.orders.append(missed_order)
        kernel.deals.append(missed_deal)
        assert cb.disconnected.wait(timeout=2.0)
        assert cb.connected.wait(timeout=3.0)
        assert cb.wait_trade("TMISSED01")
        assert any(o.order_id == 864_000_001 for o in cb.orders)
        # 既有成交不应被重复补发
        assert sum(1 for t in cb.trades if t.traded_id == "TMISSED01") == 1
        assert len([t for t in cb.trades if t.traded_id != "TMISSED01"]) == 1


def test_unready_account_gate_and_mount_reload() -> None:
    with _bridge_session(
        MockQmtKernel(initial_status="登录失败"),
        session=105,
        attach_callback=False,
    ) as (kernel, trader, _cb):
        # 账号未就绪前，下单统一被恢复门控拦截返回 -1
        assert (
            trader.order_stock(
                DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
            )
            == -1
        )
        assert kernel.passorder_calls == []

        # 账号登录成功后自动完成恢复并放行下单
        kernel.account.m_strStatus = "登录成功"
        kernel.emit_account_callback()
        assert _wait_until(lambda: kernel.server is not None and kernel.server.ready)
        assert (
            trader.order_stock(
                DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
            )
            > 0
        )


def test_mount_closes_previous_runtime_and_registers_handlers() -> None:
    ns: dict[str, Any] = {
        "passorder": lambda *args: 0,
        "cancel": lambda *args: True,
        "get_trade_detail_data": lambda *args: [],
    }
    ctx = MockContextInfo()
    mount(
        ns,
        account_ids=("8880001",),
        version="0.1.0",
        port=0,
        skip_upgrade=True,
        enable_audit_log=False,
        audit_echo=False,
    )
    for fn_name in (
        "init",
        "poll_io",
        "handlebar",
        "stop",
        "account_callback",
        "order_callback",
        "deal_callback",
        "position_callback",
        "orderError_callback",
        "cancelError_callback",
    ):
        assert callable(ns[fn_name])

    ns["init"](ctx)
    first = ns["_xtbridge_get_runtime"]()
    assert first is not None
    assert ctx.account_id == "8880001"
    assert ctx.run_time_calls[0][0] == "poll_io"
    assert first.closed is False

    # 再次 init() 应自动关闭旧实例
    ns["init"](ctx)
    second = ns["_xtbridge_get_runtime"]()
    assert second is not None
    assert first.closed is True
    assert second is not first
    assert second.closed is False

    ns["stop"](ctx)
    assert second.closed is True
    runtimes = getattr(sys, RUNTIMES_ATTR, {})
    assert first not in runtimes.values()
    assert second not in runtimes.values()

    # 已关闭内核收到晚到回调应静默忽略，不产生新 SSE 事件
    seq_before = second.event_seq
    second.on_account_callback(ctx, MockQmtAccount())
    assert second.event_seq == seq_before


def test_client_keeps_account_mismatch_rejected() -> None:
    wrong_acc = StockAccount("9999999")
    with _bridge_session(session=106, attach_callback=False) as (kernel, trader, _cb):
        assert (
            trader.order_stock(
                wrong_acc, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
            )
            == -1
        )
        assert kernel.passorder_calls == []


def test_pending_cancel_on_order_error_emits_cancel_error_without_calling_cancel() -> None:
    kernel = MockQmtKernel()
    kernel.reject_msg = "资金不足"
    kernel.reject_delay_sec = 0.08
    with _bridge_session(kernel, session=107) as (_, trader, cb):
        oid = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid > 0
        assert trader.cancel_order_stock(DEFAULT_ACCOUNT, oid) == 0

        assert _wait_until(lambda: len(cb.order_errors) == 1, timeout=2.0)
        assert _wait_until(lambda: len(cb.cancel_errors) == 1, timeout=2.0)
        # 绝不能对合成的 xt... 废单 sysid 调用 cancel()
        assert kernel.cancel_calls == []


def test_sse_last_event_id_replay_without_gap() -> None:
    with (
        _running_kernel() as kernel,
        contextlib.closing(BridgeHttpClient(kernel.url)) as client,
    ):
        boot_id = client.ping()["boot_id"]
        assert kernel.server is not None
        for amount in (1000.0, 2000.0):
            kernel.server.broadcast_sse(
                "stock_asset",
                {
                    "account_type": 2,
                    "account_id": "8880001",
                    "cash": amount,
                    "frozen_cash": 0.0,
                    "market_value": 0.0,
                    "total_asset": amount,
                    "fetch_balance": amount,
                },
            )

        with contextlib.closing(
            http.client.HTTPConnection(kernel.host, kernel.port, timeout=3.0)
        ) as conn:
            conn.request(
                "GET",
                "/v1/events",
                headers={
                    "X-Bridge-Version": xtbridge.__version__,
                    "Last-Event-ID": f"{boot_id}-1",
                },
            )
            resp = conn.getresponse()
            assert resp.status == 200
            joined = "".join(resp.readline().decode("utf-8") for _ in range(7))
            assert '"gap": false' in joined
            assert f"id: {boot_id}-2" in joined
            assert '"cash": 2000.0' in joined


def test_account_mismatch_and_invalid_params() -> None:
    with _bridge_session(session=108, attach_callback=False) as (kernel, trader, _cb):
        # 限价单 price<=0、数量<=0、代码格式非法均应返回 -1
        for code, volume, price in (
            ("601668", 100, 4.4),
            ("601668.SH", 0, 4.4),
            ("601668.SH", 100, 0.0),
        ):
            assert (
                trader.order_stock(
                    DEFAULT_ACCOUNT, code, xtconstant.STOCK_BUY, volume, xtconstant.FIX_PRICE, price
                )
                == -1
            )
        assert kernel.passorder_calls == []


def test_no_xtquant_imported_by_kernel_or_adapter() -> None:
    assert "xtquant.xttrader" not in sys.modules
    assert "xtquant.xtdata" not in sys.modules


# ======================== 代码审查修复回归测试 ========================


def test_wait_ms_disconnect_retry_preserves_rejection_and_acceptance() -> None:
    def _send_order_and_disconnect(
        kernel: MockQmtKernel, order_req: dict[str, Any], expected_calls: int
    ) -> None:
        raw_body = json.dumps({**order_req, "wait_ms": 2000}).encode("utf-8")
        with socket.create_connection((kernel.host, kernel.port), timeout=2.0) as sock:
            sock.sendall(
                b"POST /v1/orders HTTP/1.1\r\n"
                + f"Host: {kernel.host}:{kernel.port}\r\n".encode("ascii")
                + f"X-Bridge-Version: {xtbridge.__version__}\r\n".encode("ascii")
                + b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(raw_body)}\r\n".encode("ascii")
                + b"\r\n"
                + raw_body
            )
            assert _wait_until(lambda: len(kernel.passorder_calls) == expected_calls, timeout=2.0)

    def _wait_idempotency(kernel: MockQmtKernel, req_id: str, expected_state: str) -> bool:
        return _wait_until(
            lambda: (
                kernel.server is not None
                and (entry := kernel.server.registries["8880001"].get_idempotency(req_id))
                is not None
                and entry.state == expected_state
            ),
            timeout=2.0,
        )

    base_req = {
        "account_id": "8880001",
        "stock_code": "601668.SH",
        "order_type": xtconstant.STOCK_BUY,
        "order_volume": 100,
        "price_type": xtconstant.FIX_PRICE,
        "price": 4.40,
    }

    # 场景 A：wait_ms>0 下单后客户端在拒单回报前断连，重试必须收到 ORDER_REJECTED 而非 200 OK
    kernel = MockQmtKernel()
    kernel.reject_msg = "资金不足"
    kernel.reject_delay_sec = 0.08
    with (
        _running_kernel(kernel),
        contextlib.closing(BridgeHttpClient(kernel.url)) as client,
    ):
        client.ping()

        reject_req = {**base_req, "client_req_id": "req-disconnect-reject"}
        _send_order_and_disconnect(kernel, reject_req, expected_calls=1)
        assert _wait_idempotency(kernel, "req-disconnect-reject", "rejected")

        # 客户端携带相同 client_req_id 重试，应立即返回 ORDER_REJECTED，且不二次下单
        t0 = time.monotonic()
        with pytest.raises(BridgeError) as exc_info:
            client.place_order(reject_req, wait_ms=2000)
        assert exc_info.value.code == "ORDER_REJECTED"
        assert isinstance(exc_info.value.data, dict)
        assert exc_info.value.data["order_id"] > 0
        assert time.monotonic() - t0 < 0.5
        assert len(kernel.passorder_calls) == 1

        # 场景 B：wait_ms>0 下单后客户端在正常已报前断连，重试应立即返回 duplicated=True
        kernel.reject_msg = None
        kernel.order_callback_delay_sec = 0.08
        accept_req = {**base_req, "client_req_id": "req-disconnect-accept"}
        _send_order_and_disconnect(kernel, accept_req, expected_calls=2)
        assert _wait_idempotency(kernel, "req-disconnect-accept", "accepted")

        t1 = time.monotonic()
        data = client.place_order(accept_req, wait_ms=2000)
        assert data["duplicated"] is True
        assert data["order_id"] > 0
        assert bool(data["order_sysid"])
        assert time.monotonic() - t1 < 0.5
        assert len(kernel.passorder_calls) == 2


def test_passorder_exception_leaves_no_phantom_order() -> None:
    kernel = MockQmtKernel()
    kernel.passorder_behavior = _raiser(RuntimeError("qmt internal failure"))
    with _bridge_session(kernel, session=201, attach_callback=False) as (_, trader, _cb):
        oid = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 4.40
        )
        assert oid == -1
        assert trader.query_stock_orders(DEFAULT_ACCOUNT) == []
        assert trader.query_stock_orders(DEFAULT_ACCOUNT, cancelable_only=True) == []


def test_non_finite_price_rejected_on_client_and_kernel() -> None:
    with _bridge_session(session=202, attach_callback=False) as (kernel, trader, _cb):
        for bad_price in (float("nan"), float("inf")):
            assert (
                trader.order_stock(
                    DEFAULT_ACCOUNT,
                    "601668.SH",
                    xtconstant.STOCK_BUY,
                    100,
                    xtconstant.FIX_PRICE,
                    bad_price,
                )
                == -1
            )

        # 直接发含 NaN / Infinity 的原始 JSON，内核也必须拒绝
        for bad_literal in (b"NaN", b"Infinity"):
            raw = (
                b'{"account_id":"8880001","stock_code":"601668.SH","order_type":23,'
                b'"order_volume":100,"price_type":11,"price":' + bad_literal + b"}"
            )
            status, payload = _raw_http(
                kernel,
                "POST",
                "/v1/orders",
                headers={
                    "X-Bridge-Version": xtbridge.__version__,
                    "Content-Type": "application/json",
                },
                body=raw,
            )
            assert status == 200 and payload["ok"] is False
            assert payload["code"] == "INVALID_PARAM"
        assert kernel.passorder_calls == []


def test_cancel_terminal_junk_order_blocked_and_recovery_on_cancel_and_trades() -> None:
    kernel = MockQmtKernel()
    kernel.reject_msg = "废单测试"
    kernel.reject_delay_sec = 0.02
    with _bridge_session(kernel, session=203) as (_, trader, cb):
        # 下必拒单，等待合成 xt... sysid 的 ORDER_JUNK 委托落盘
        oid = trader.order_stock(
            DEFAULT_ACCOUNT, "601668.SH", xtconstant.STOCK_BUY, 1, xtconstant.FIX_PRICE, 4.40
        )
        assert oid > 0
        assert cb.wait_order(oid, status=xtconstant.ORDER_JUNK)

        # 对已终态且带合成 xt... sysid 的废单撤单必须被内核拦截，不调用 cancel()
        assert trader.cancel_order_stock(DEFAULT_ACCOUNT, oid) == -1
        assert kernel.cancel_calls == []
        assert _wait_until(lambda: len(cb.cancel_errors) == 1, timeout=2.0)

        # 构造未恢复状态的内核，验证 cancel 与 trades 自动触发 _ensure_recovered()
        kernel.reject_msg = None
        kernel.orders.append(
            _make_order(sysid="333333", remark="q500000001|live", strategy="strat_recover")
        )
        kernel.deals.append(_make_deal(trade_id="TREC01", sysid="333333", trade_time="101500"))

        def _reset_unready() -> None:
            assert kernel.server is not None
            reg = kernel.server.registries["8880001"]
            reg.ready = False
            reg.orders_by_id.clear()
            reg.sysid_to_id.clear()
            reg.id_to_sysid.clear()
            kernel.server._last_recovery_check_mono = time.monotonic() + 60.0

        kernel.run_on_poll_thread(_reset_unready)
        trades = trader.query_stock_trades(DEFAULT_ACCOUNT)
        matched = [t for t in trades if t.traded_id == "TREC01"]
        assert len(matched) == 1
        assert matched[0].order_id == 500_000_001
        assert matched[0].strategy_name == "strat_recover"

        kernel.run_on_poll_thread(_reset_unready)
        assert trader.cancel_order_stock(DEFAULT_ACCOUNT, 500_000_001) == 0
        assert any(c["order_sysid"] == "333333" for c in kernel.cancel_calls)


def test_sse_gap_reconcile_failure_does_not_advance_cursor() -> None:
    with _bridge_session(
        MockQmtKernel(auto_fill_volume=True, order_callback_delay_sec=0.02),
        session=204,
        auto_start=False,
        reconnect_delays=(0.05, 0.05),
    ) as (kernel, trader, cb):
        trader.sse_consumer.reconcile_max_attempts = 2
        trader.sse_consumer.reconcile_retry_delay = 0.02
        trader.start()
        assert trader.connect() == 0
        assert cb.connected.wait(timeout=2.0)

        # 重启内核并保持账号暂时未就绪，使首次 gap 对账必然失败
        cb.connected.clear()
        kernel.account.m_strStatus = "登录中"
        kernel.restart_kernel(keep_port=True)
        missed_order, missed_deal = _make_filled_pair(
            trade_id="TDELAY01",
            sysid="777777",
            price=11.0,
            trade_time="104000",
            remark="q864000009|delayed_rec",
            strategy="s_delay",
        )
        kernel.orders.append(missed_order)
        kernel.deals.append(missed_deal)

        # 等待至少一轮对账失败，此时尚未触发 connected 且游标不应推进到新 boot_id
        time.sleep(0.15)
        assert not cb.connected.is_set()

        # 恢复账号就绪后，SSE 自动重连并完成对账补发
        kernel.account.m_strStatus = "登录成功"
        kernel.emit_account_callback()
        assert cb.connected.wait(timeout=3.0)
        assert cb.wait_trade("TDELAY01")
        assert any(o.order_id == 864_000_009 for o in cb.orders)
        assert trader.query_stock_trades(DEFAULT_ACCOUNT)


def test_non_blocking_ip_reject_and_bind_conflict_cleanup() -> None:
    # 非白名单空闲连接不得阻塞主线程
    with (
        _running_kernel(allowed_ips=("10.255.255.1",)) as blocked,
        contextlib.ExitStack() as stack,
    ):
        t0 = time.monotonic()
        for _ in range(5):
            stack.enter_context(socket.create_connection((blocked.host, blocked.port), timeout=1.0))
        status, payload = _raw_http(blocked, "GET", "/v1/ping")
        assert status == 403 and payload["code"] == "FORBIDDEN_IP"
        assert time.monotonic() - t0 < 0.5

    # 同端口重复绑定必须失败且不泄漏资源
    cfg1 = KernelConfig(account_ids=("8880001",), port=0, enable_audit_log=False)
    with contextlib.closing(
        KernelServer(cfg1, passorder_fn=None, cancel_fn=None, get_trade_detail_data_fn=None)
    ) as srv1:
        cfg2 = KernelConfig(
            account_ids=("8880001",),
            port=srv1.bound_port,
            enable_audit_log=False,
        )
        with pytest.raises(OSError):
            KernelServer(cfg2, passorder_fn=None, cancel_fn=None, get_trade_detail_data_fn=None)


def test_http_client_releases_exited_thread_connections() -> None:
    with (
        _running_kernel() as kernel,
        contextlib.closing(BridgeHttpClient(kernel.url)) as client,
    ):
        client.ping()
        threads = [threading.Thread(target=client.ping) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=2.0)
        threads.clear()
        gc.collect()
        # 仅保留当前主线程的 1 条 Keep-Alive 连接
        assert len(client._all_conns) == 1


def test_stock_account_hashable_and_registry_own_id_bounds() -> None:
    a1 = StockAccount("8880001")
    a2 = StockAccount("8880001")
    a3 = StockAccount("8880002")
    assert hash(a1) == hash(a2)
    assert {a1: "ok"}[a2] == "ok"
    assert len({a1, a2, a3}) == 2

    reg = OrderRegistry(now_dt=datetime.datetime(2026, 12, 21, 9, 30, 0))
    bad_zero = _make_order(sysid="90001", remark="q0|zero")
    bad_huge = _make_order(sysid="90002", remark="q950000000|external")
    assert reg.recover_from_orders([bad_zero, bad_huge]) == 0
    assert reg.next_order_id < FOREIGN_ORDER_ID_BASE
    assert FOREIGN_ORDER_ID_BASE <= reg.get_order_id_by_sysid("90001") <= 999_999_998
    assert FOREIGN_ORDER_ID_BASE <= reg.get_order_id_by_sysid("90002") <= 999_999_998


def test_local_passorder_error_parses_strategy_concat_and_avoids_zombie_order() -> None:
    # 直接验证 mapper.extract_order_error_identity 支持 {strategy}_&&&_q{order_id}|{remark}
    concat_args = MockPassorderArguments(
        accountID="8880001",
        orderCode="520910.SH",
        opType=23,
        prType=42,
        modelPrice=0.0,
        modelVolume=100.0,
        strategyName="miniqmt_demo_&&&_q416290004|demo_market_buy",
    )
    assert mapper.extract_order_error_identity(concat_args) == (
        "8880001",
        416290004,
        "demo_market_buy",
        "520910.SH",
    )

    kernel = MockQmtKernel()
    kernel.reject_msg = (
        "[函数交易] 函数: passorder, 证券 [SH520910] 最优五档即成剩撤 无效, 无法下单!"
    )
    kernel.reject_delay_sec = 0.01
    kernel.reject_concat_strategy = True
    kernel.emit_order_junk_after_error = False  # 本地拦截不会触发 order_callback
    with _bridge_session(kernel, auto_start=False, attach_callback=False) as (_, trader, cb):
        trader.register_callback(cb)
        trader.start()
        assert trader.connect() == 0
        assert cb.connected.wait(timeout=2.0)

        oid = trader.order_stock(
            DEFAULT_ACCOUNT,
            "520910.SH",
            xtconstant.STOCK_BUY,
            100,
            xtconstant.MARKET_SH_CONVERT_5_CANCEL,
            0.0,
            "miniqmt_demo",
            "demo_market_buy",
        )
        assert oid > 0
        assert _wait_until(lambda: len(cb.order_errors) == 1, timeout=2.0)

        err = cb.order_errors[0]
        assert err.order_id == oid
        assert err.strategy_name == "miniqmt_demo"
        assert err.order_remark == "demo_market_buy"
        assert "最优五档即成剩撤" in (err.error_msg or "")

        # 单笔查询应立即呈现终态 ORDER_JUNK，且不能混入可撤委托列表
        ord_obj = trader.query_stock_order(DEFAULT_ACCOUNT, oid)
        assert ord_obj is not None
        assert ord_obj.order_status == xtconstant.ORDER_JUNK
        assert "最优五档即成剩撤" in ord_obj.status_msg
        assert trader.query_stock_orders(DEFAULT_ACCOUNT, cancelable_only=True) == []

        # 同步触发本地拦截（在 passorder 调用栈内立刻回调 orderError_callback）：
        # order_stock 应直接返回 -1，且不会留下僵尸可撤单
        kernel.reject_sync = True
        sync_bad = trader.order_stock(
            DEFAULT_ACCOUNT,
            "520910.SH",
            xtconstant.STOCK_BUY,
            100,
            xtconstant.MARKET_SH_CONVERT_5_CANCEL,
            0.0,
            "miniqmt_demo",
            "demo_sync_local_err",
        )
        assert sync_bad == -1
        assert _wait_until(lambda: len(cb.order_errors) == 2, timeout=2.0)
        assert cb.order_errors[1].order_id > 0
        assert cb.order_errors[1].order_remark == "demo_sync_local_err"
        assert trader.query_stock_orders(DEFAULT_ACCOUNT, cancelable_only=True) == []


def test_market_order_warms_tick_and_fills_sh_bj_protection_price() -> None:
    kernel = MockQmtKernel()
    kernel.ctx.instrument_details["520910.SH"] = {
        "UpStopPrice": 0.564,
        "DownStopPrice": 0.462,
        "PreClose": 0.513,
        "PriceTick": 0.001,
    }
    kernel.ctx.instrument_details["159980.SZ"] = {
        "UpStopPrice": 2.045,
        "DownStopPrice": 1.673,
        "PreClose": 1.859,
        "PriceTick": 0.001,
    }
    with _bridge_session(kernel, attach_callback=False) as (_, trader, _cb):
        # 1) 上交所买单 price=0 补涨停价 0.564；2) 卖单 price=0 补跌停价 0.462；
        # 3) 显式保护限价 > 0 保持原值；4) 深交所市价单不补保护限价保持 0.0
        cases = (
            (
                "520910.SH",
                xtconstant.STOCK_BUY,
                xtconstant.MARKET_SH_CONVERT_5_CANCEL,
                0.0,
                "r_buy",
                0.564,
            ),
            (
                "520910.SH",
                xtconstant.STOCK_SELL,
                xtconstant.MARKET_SH_CONVERT_5_LIMIT,
                0.0,
                "r_sell",
                0.462,
            ),
            (
                "520910.SH",
                xtconstant.STOCK_BUY,
                xtconstant.MARKET_SH_CONVERT_5_CANCEL,
                0.520,
                "r_explicit",
                0.520,
            ),
            (
                "159980.SZ",
                xtconstant.STOCK_BUY,
                xtconstant.MARKET_SZ_CONVERT_5_CANCEL,
                0.0,
                "r_sz",
                0.0,
            ),
        )
        for code, side, pr_type, price, remark, expected_price in cases:
            oid = trader.order_stock(
                DEFAULT_ACCOUNT, code, side, 100, pr_type, price, "s_mkt", remark
            )
            assert oid > 0
            assert kernel.passorder_calls[-1]["pr_type"] == pr_type
            assert kernel.passorder_calls[-1]["price"] == pytest.approx(expected_price)
        assert ["520910.SH"] in kernel.ctx.full_tick_calls


def test_sse_baseline_preserves_state_when_kernel_date_differs_from_local() -> None:
    with contextlib.closing(BridgeHttpClient("http://127.0.0.1:18766")) as client:
        dispatched: list[tuple[str, Any]] = []
        consumer = SseEventConsumer(
            client, lambda name, data, _cid: dispatched.append((name, data))
        )
        # 模拟跨时区：内核交易日为次日，本地 date.today() 仍为当日
        other_day = (datetime.date.today() + datetime.timedelta(days=1)).isoformat()
        consumer._handle_hello(
            {
                "version": xtbridge.__version__,
                "boot_id": "boot-tz",
                "last_seq": 0,
                "gap": False,
                "account_ids": ["8880001"],
                "ready": False,
                "trading_date": other_day,
            }
        )
        consumer.record_submitted_order("8880001", 1001)
        assert ("8880001", 1001) in consumer._known_orders

        # 收到实时委托事件时不得因本地日期不同清空 _known_orders
        consumer._handle_frame(
            "stock_order",
            json.dumps(
                {
                    "account_id": "8880001",
                    "order_id": 1002,
                    "order_status": xtconstant.ORDER_REPORTED,
                    "traded_volume": 0,
                    "order_sysid": "S1002",
                    "status_msg": "",
                }
            ),
            "boot-tz-1",
        )
        assert ("8880001", 1001) in consumer._known_orders
        assert ("8880001", 1002) in consumer._known_orders


def test_async_order_and_cancel_unexpected_error_cleans_pending_sets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with _bridge_session(session=209) as (_kernel, trader, cb):
        monkeypatch.setattr(
            trader.client, "place_order", _raiser(RuntimeError("unexpected order bug"))
        )
        seq1 = trader.order_stock_async(
            DEFAULT_ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
        )
        assert seq1 > 0
        assert _wait_until(lambda: len(cb.order_async_resps) == 1, timeout=2.0)
        assert cb.order_async_resps[0].order_id == -1
        assert "unexpected order bug" in cb.order_async_resps[0].error_msg
        assert trader._pending_async_orders == set()

        monkeypatch.setattr(
            trader.client, "request_json", _raiser(RuntimeError("unexpected cancel bug"))
        )
        seq2 = trader.cancel_order_stock_async(DEFAULT_ACCOUNT, 12345)
        assert seq2 > 0
        assert _wait_until(lambda: len(cb.cancel_async_resps) == 1, timeout=2.0)
        assert cb.cancel_async_resps[0].cancel_result == -1
        assert "unexpected cancel bug" in cb.cancel_async_resps[0].error_msg
        assert trader._pending_async_cancels == set()


def test_registry_preserves_status_msg_and_request_raw_handles_non_dict_json(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Registry 在后续 ORDER_JUNK 回报缺省原因时保留已有 status_msg
    reg = OrderRegistry(now_dt=datetime.datetime(2026, 12, 21, 10, 0, 0))
    rec = reg.allocate_order(
        account_id="8880001",
        stock_code="600000.SH",
        order_type=xtconstant.STOCK_BUY,
        order_volume=100,
        price_type=xtconstant.FIX_PRICE,
        price=10.0,
        strategy_name="s1",
        order_remark="r1",
    )
    rec.order_status = xtconstant.ORDER_JUNK
    rec.status_msg = "原始拒单原因"

    raw_junk = _make_order(
        sysid="xt999",
        status=xtconstant.ORDER_JUNK,
        remark=mapper.encode_remark(rec.order_id, "r1"),
    )
    mapped = reg.map_and_record_order(raw_junk)
    assert mapped is not None
    assert mapped["status_msg"] == "原始拒单原因"
    assert rec.status_msg == "原始拒单原因"

    # 2. BridgeHttpClient.request_raw 对非字典 JSON（含非 200 状态）必须抛 BridgeError
    with contextlib.closing(BridgeHttpClient("http://127.0.0.1:18766")) as client:
        for http_status, body, expected_code in (
            (502, b'["bad gateway"]', "HTTP_502"),
            (200, b"[1, 2, 3]", "BAD_RESPONSE"),
        ):
            monkeypatch.setattr(
                client,
                "_request_raw_once",
                lambda *_a, _s=http_status, _b=body, **_kw: (_s, "application/json", _b),
            )
            with pytest.raises(BridgeError) as exc_info:
                client.request_raw("GET", "/v1/data/market")
            assert exc_info.value.code == expected_code


def test_kernel_non_loopback_security_warning_and_audit_logger_threadsafe(
    tmp_path: Path,
) -> None:
    warnings_seen: list[str] = []

    class _CapturingLogger(AuditLogger):
        def warning(self, msg: str) -> None:
            warnings_seen.append(msg)

    with contextlib.closing(
        KernelServer(
            KernelConfig(
                account_ids=("8880001",),
                port=0,
                allowed_ips=frozenset({"0.0.0.0"}),
                enable_audit_log=False,
            ),
            logger=_CapturingLogger(enabled=False, echo=False),
        )
    ):
        assert any("security warning" in m for m in warnings_seen)

    log_dir = tmp_path / "logs"
    audit = AuditLogger(log_dir=str(log_dir), enabled=True, echo=False)

    def _writer(tid: int) -> None:
        for i in range(20):
            audit.info(f"t{tid}-msg-{i}")

    threads = [threading.Thread(target=_writer, args=(idx,)) for idx in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=3.0)

    log_files = list(log_dir.glob("xtbridge_*.log"))
    assert len(log_files) == 1
    lines = log_files[0].read_text(encoding="utf-8").splitlines()
    assert len(lines) == 80

"""统一连接入口 ``xtbridge.connect`` 与全平台覆盖行为单元测试。"""

from __future__ import annotations

import importlib
import sys
import types
from typing import Any

import pytest

import xtbridge
from mock_kernel import MockQmtKernel
from xtbridge import _config
from xtbridge._xtdata_remote import RemoteXtData
from xtbridge.xttrader import XtQuantTrader
from xtbridge.xttype import StockAccount


def _clear_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("XTBRIDGE_IP", "XTBRIDGE_TRADE_PORT", "XTBRIDGE_DATA_PORT", "XTBRIDGE_TOKEN"):
        monkeypatch.delenv(key, raising=False)


@pytest.fixture(autouse=True)
def _clear_bridge_env(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)


def test_config_defaults_and_env_fallback_and_explicit_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. 不调用 xtbridge.connect()，使用内置默认值
    cfg = xtbridge.get_config()
    assert cfg == xtbridge.BridgeConfig(ip="127.0.0.1", trade_port=18766, data_port=None, token="")
    assert _config.resolve_trade_endpoint() == ("http://127.0.0.1:18766", "")
    assert _config.resolve_remote_data_endpoint() == ("http://127.0.0.1:18766", "")
    assert _config.resolve_native_data_spec() == ("127.0.0.1", 58610)

    # 2. 环境变量兜底
    monkeypatch.setenv("XTBRIDGE_IP", "192.168.10.20")
    monkeypatch.setenv("XTBRIDGE_TRADE_PORT", "19001")
    monkeypatch.setenv("XTBRIDGE_DATA_PORT", "19002")
    monkeypatch.setenv("XTBRIDGE_TOKEN", "env-secret")
    assert xtbridge.get_config() == xtbridge.BridgeConfig(
        ip="192.168.10.20", trade_port=19001, data_port=19002, token="env-secret"
    )
    assert _config.resolve_trade_endpoint() == ("http://192.168.10.20:19001", "env-secret")
    assert _config.resolve_remote_data_endpoint() == ("http://192.168.10.20:19002", "env-secret")
    assert _config.resolve_native_data_spec() == ("192.168.10.20", 19002)

    # 3. xtbridge.connect() 显式非空参数优先于环境变量，未传或留空继续走环境变量兜底
    cfg2 = xtbridge.connect(ip="10.0.0.8", token="")
    assert cfg2 == xtbridge.BridgeConfig(
        ip="10.0.0.8", trade_port=19001, data_port=19002, token="env-secret"
    )
    cfg2_override = xtbridge.connect(ip="10.0.0.8", token="explicit-tok")
    assert cfg2_override.token == "explicit-tok"

    # 4. xtbridge.connect() 留空调用会重置显式覆盖，回到环境变量 -> 默认值
    _clear_env(monkeypatch)
    cfg3 = xtbridge.connect()
    assert cfg3 == xtbridge.BridgeConfig(ip="127.0.0.1", trade_port=18766, data_port=None, token="")

    # 5. data_port=None 时：Windows 走 58610，非 Windows 复用 trade_port
    xtbridge.connect(ip="192.168.1.99", trade_port=19888)
    assert _config.resolve_native_data_spec() == ("192.168.1.99", 58610)
    assert _config.resolve_remote_data_endpoint() == ("http://192.168.1.99:19888", "")

    # 6. 非法参数校验
    with pytest.raises(ValueError, match="协议或路径"):
        xtbridge.connect(ip="http://127.0.0.1")
    with pytest.raises(ValueError, match="trade_port"):
        xtbridge.connect(trade_port=70000)
    with pytest.raises(ValueError, match="data_port"):
        xtbridge.connect(data_port=0)


def test_xttrader_ignores_legacy_path_and_picks_up_late_connect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with MockQmtKernel(account_id="8880001", token="tok-trader") as kernel:
        # 即使原代码在 XtQuantTrader 传入本地目录或旧 URL，也以 xtbridge.connect() 为准
        trader = XtQuantTrader("http://127.0.0.1:19999", session=501)
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port, token="tok-trader")
        try:
            trader.start()
            assert trader.connect() == 0
            asset = trader.query_stock_asset(StockAccount("8880001"))
            assert asset is not None and asset.total_asset == 100_000.0
        finally:
            trader.stop()

        # 环境变量兜底：不显式调用 xtbridge.connect() 也能连接
        _config.reset_config()
        monkeypatch.setenv("XTBRIDGE_IP", kernel.host)
        monkeypatch.setenv("XTBRIDGE_TRADE_PORT", str(kernel.port))
        monkeypatch.setenv("XTBRIDGE_TOKEN", "tok-trader")
        trader2 = XtQuantTrader(r"D:\QMT\userdata_mini", session=502)
        try:
            trader2.start()
            assert trader2.connect() == 0
        finally:
            trader2.stop()


def test_remote_xtdata_ignores_legacy_connect_args_and_tracks_reconfigure() -> None:
    with (
        MockQmtKernel(account_id="", token="tok-1") as kernel1,
        MockQmtKernel(account_id="", token="tok-2") as kernel2,
    ):
        remote = RemoteXtData(enable_hello_getter=lambda: False)
        try:
            xtbridge.connect(ip=kernel1.host, data_port=kernel1.port, token="tok-1")
            # 原代码中的 ip/port 参数被忽略，实际连向 xtbridge.connect 配置的 kernel1
            remote.connect("127.0.0.1", 58610)
            assert remote.client is not None
            assert remote.client.port == kernel1.port
            assert "600000.SH" in remote.get_full_tick(["600000.SH"])

            # 运行时重新调用 xtbridge.connect()，下一次行情调用自动切换到 kernel2
            xtbridge.connect(ip=kernel2.host, data_port=kernel2.port, token="tok-2")
            assert "600000.SH" in remote.get_full_tick(["600000.SH"])
            assert remote.client is not None
            assert remote.client.port == kernel2.port

            # reconnect 同样忽略旧参数
            remote.reconnect("10.1.1.1", 58699)
            assert remote.client is not None
            assert remote.client.port == kernel2.port
        finally:
            remote.disconnect()


def test_windows_native_xtdata_proxy_unifies_connect_and_overrides_legacy_args(
    monkeypatch: pytest.MonkeyPatch,
    isolate_xtdata_modules: None,
) -> None:
    calls: list[tuple[str, Any]] = []

    class FakeClient:
        pass

    fake_native: Any = types.ModuleType("xtquant.xtdata")
    fake_native.enable_hello = True

    def _fake_connect(ip: str = "", port: Any = None, remember_if_success: bool = True) -> Any:
        calls.append(("connect", (ip, port, remember_if_success)))
        return FakeClient()

    def _fake_reconnect(ip: str = "", port: Any = None, remember_if_success: bool = True) -> Any:
        calls.append(("reconnect", (ip, port, remember_if_success)))
        return FakeClient()

    def _fake_disconnect() -> None:
        calls.append(("disconnect", None))

    def _fake_get_full_tick(codes: list[str]) -> dict[str, Any]:
        calls.append(("get_full_tick", list(codes)))
        return {code: {"lastPrice": 10.0} for code in codes}

    def _fake_timetag_to_datetime(ts: int, fmt: str) -> str:
        calls.append(("timetag_to_datetime", (ts, fmt)))
        return "20261221"

    fake_native.connect = _fake_connect
    fake_native.reconnect = _fake_reconnect
    fake_native.disconnect = _fake_disconnect
    fake_native.get_full_tick = _fake_get_full_tick
    fake_native.timetag_to_datetime = _fake_timetag_to_datetime

    fake_pkg: Any = types.ModuleType("xtquant")
    fake_pkg.xtdata = fake_native
    monkeypatch.setitem(sys.modules, "xtquant", fake_pkg)
    monkeypatch.setitem(sys.modules, "xtquant.xtdata", fake_native)
    monkeypatch.setattr(sys, "platform", "win32")

    mod: Any = importlib.import_module("xtbridge.xtdata")
    # 1. 导入及修改属性不触发建连，属性赋值透传到原生模块
    mod.enable_hello = False
    assert fake_native.enable_hello is False
    assert calls == []

    # 2. 纯本地工具函数不触发建连
    assert mod.timetag_to_datetime(1700000000000, "%Y%m%d") == "20261221"
    assert calls == [("timetag_to_datetime", (1700000000000, "%Y%m%d"))]
    calls.clear()

    # 3. 支持先取出函数引用，后调用 xtbridge.connect()
    get_tick = mod.get_full_tick
    xtbridge.connect(ip="192.168.1.50")  # 未填 data_port -> 自动补 58610
    res = get_tick(["000001.SZ"])
    assert "000001.SZ" in res
    assert calls == [
        ("connect", ("192.168.1.50", 58610, True)),
        ("get_full_tick", ["000001.SZ"]),
    ]
    calls.clear()

    # 4. 同配置下再次调用业务接口不再重复 connect
    mod.get_full_tick(["600000.SH"])
    assert calls == [("get_full_tick", ["600000.SH"])]
    calls.clear()

    # 4b. 仅变更 trade_port / token（行情 ip/port 不变）不得触发原生 reconnect
    xtbridge.connect(ip="192.168.1.50", trade_port=19999, token="only-trade-changed")
    mod.get_full_tick(["600000.SH"])
    assert calls == [("get_full_tick", ["600000.SH"])]
    calls.clear()

    # 5. 原代码中显式 xtdata.connect("10.0.0.1", 58699) 的旧参数被忽略
    client = mod.connect("10.0.0.1", 58699)
    assert isinstance(client, FakeClient)
    assert calls == [("connect", ("192.168.1.50", 58610, True))]
    calls.clear()

    # 6. 运行时修改 xtbridge.connect() -> 下次调用自动 reconnect 到新端口
    xtbridge.connect(ip="192.168.1.60", data_port=58612)
    mod.get_full_tick(["000001.SZ"])
    assert calls == [
        ("reconnect", ("192.168.1.60", 58612, True)),
        ("get_full_tick", ["000001.SZ"]),
    ]
    calls.clear()

    # 7. disconnect 重置同步状态；不传参数留空 xtbridge.connect() 回到默认 127.0.0.1:58610
    mod.disconnect()
    xtbridge.connect()
    mod.connect("9.9.9.9", 12345)
    assert calls == [
        ("disconnect", None),
        ("connect", ("127.0.0.1", 58610, True)),
    ]

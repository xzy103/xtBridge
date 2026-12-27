"""跨平台远程 ``xtdata`` 单元测试与端到端回归测试。"""

from __future__ import annotations

import datetime
import importlib
import sys
import threading
import time
import types
import warnings
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

import pytest

import xtbridge
from mock_kernel import MockQmtKernel, MockXtDataBackend, raiser, wait_until
from xtbridge import _state, _xtdata_remote, codec
from xtbridge._xtdata_remote import RemoteXtData
from xtbridge.client import BridgeError
from xtbridge.kernel.audit import AuditLogger
from xtbridge.kernel.data_service import DataTask, XtDataService
from xtbridge.xttrader import XtQuantTrader
from xtbridge.xttype import StockAccount


@contextmanager
def _remote_client(*, auto_connect: bool = True, **kwargs: Any) -> Generator[RemoteXtData]:
    kwargs.setdefault("enable_hello_getter", lambda: False)
    remote = RemoteXtData(**kwargs)
    try:
        if auto_connect:
            remote.connect()
        yield remote
    finally:
        remote.disconnect()


@contextmanager
def _trader_client(session: int, *, auto_connect: bool = False) -> Generator[XtQuantTrader]:
    trader = XtQuantTrader(session=session)
    try:
        if auto_connect:
            assert trader.connect() == 0
        yield trader
    finally:
        trader.stop()


@contextmanager
def _capture_runtime_warnings() -> Generator[list[warnings.WarningMessage]]:
    captured: list[warnings.WarningMessage] = []
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        yield captured
    captured.extend(w for w in caught if issubclass(w.category, RuntimeWarning))


# ======================== 1. XTB1 列式二进制编解码测试 ========================


def test_codec_xtb1_roundtrip_dataframes_tick_empty_and_structured_ndarray() -> None:
    import numpy as np
    import pandas as pd

    df_kline = pd.DataFrame(
        {
            "time": np.array([1797264000000, 1797350400000], dtype=np.int64),
            "open": np.array([10.0, np.nan], dtype=np.float64),
            "close": np.array([float("inf"), 10.5], dtype=np.float64),
            "flag": np.array([True, False], dtype=np.bool_),
            "note": ["alpha", None],
        },
        index=["20261218", "20261221"],
    )
    df_tick = pd.DataFrame(
        {
            "time": np.array([1797833340000], dtype=np.int64),
            "lastPrice": np.array([11.2], dtype=np.float64),
            "askPrice": [[11.21, 11.22, 11.23, 11.24, 11.25]],
            "bidVol": [[100, 200, 300, 400, 500]],
        },
        index=["20261221140900"],
    )
    df_empty_cols = pd.DataFrame(
        {"time": pd.Series([], dtype="int64"), "close": pd.Series([], dtype="float64")}
    )
    df_empty_bare = pd.DataFrame()
    struct_arr = np.array(
        [(1797833340000, 10.5, 200)],
        dtype=np.dtype([("time", "<i8"), ("lastPrice", "<f8"), ("volume", "<i8")]),
    )
    series = pd.Series(["IF2612.IF", "IF2701.IF"], index=[1, 2], name="main")

    payload = {
        "kline": df_kline,
        "tick": df_tick,
        "empty_cols": df_empty_cols,
        "empty_bare": df_empty_bare,
        "struct": struct_arr,
        "series": series,
        "dt": datetime.datetime(2026, 12, 21, 14, 30, 0),
        "nan_scalar": float("nan"),
        "np_int": np.int64(42),
        "np_nan": np.float64("nan"),
    }
    raw = codec.encode_frame(payload, compress=True)
    assert raw.startswith(codec.FRAME_MAGIC)
    decoded = codec.decode_frame(raw)

    pd.testing.assert_index_equal(decoded["kline"].index, df_kline.index)
    assert list(decoded["kline"].columns) == list(df_kline.columns)
    assert decoded["kline"]["time"].tolist() == [1797264000000, 1797350400000]
    assert np.isnan(decoded["kline"]["open"].iloc[1])
    assert np.isinf(decoded["kline"]["close"].iloc[0])
    assert decoded["kline"]["flag"].tolist() == [True, False]
    assert decoded["kline"]["note"].iloc[0] == "alpha"
    assert pd.isna(decoded["kline"]["note"].iloc[1])

    assert decoded["tick"]["askPrice"].iloc[0] == [11.21, 11.22, 11.23, 11.24, 11.25]
    assert decoded["tick"]["bidVol"].iloc[0] == [100, 200, 300, 400, 500]
    assert decoded["empty_cols"].shape == (0, 2)
    assert list(decoded["empty_cols"].columns) == ["time", "close"]
    assert decoded["empty_bare"].shape == (0, 0)
    assert np.array_equal(decoded["struct"], struct_arr)
    pd.testing.assert_series_equal(decoded["series"], series)
    assert decoded["dt"] == datetime.datetime(2026, 12, 21, 14, 30, 0)
    assert np.isnan(decoded["nan_scalar"])
    assert decoded["np_int"] == 42 and type(decoded["np_int"]) is int
    assert np.isnan(decoded["np_nan"])


def test_codec_maybe_gzip() -> None:
    small = b"hello"
    out, gz = codec.maybe_gzip(small, accept_gzip=True)
    assert out == small and gz is False

    big = b'{"a": "1234567890"}' * 500
    out_big, gz_big = codec.maybe_gzip(big, accept_gzip=True)
    assert gz_big is True
    assert len(out_big) < len(big)

    out_plain, gz_plain = codec.maybe_gzip(big, accept_gzip=False)
    assert out_plain == big and gz_plain is False


def test_codec_xtb1_preserves_non_ns_datetime_units_and_tz() -> None:
    import pandas as pd

    idx_us = pd.DatetimeIndex(["2026-12-21", "2026-12-22"], name="dt").as_unit("us")
    idx_tz = pd.DatetimeIndex(["2026-12-21 09:30:00", "2026-12-21 15:00:00"], tz="Asia/Shanghai")
    df = pd.DataFrame(
        {
            "dt_s": pd.Series(
                pd.to_datetime(["2026-12-21 10:00:00", "2026-12-21 11:00:00"]), index=idx_us
            ).astype("datetime64[s]"),
            "dt_us": pd.Series(
                pd.to_datetime(["2026-12-21 10:00:00", pd.NaT]), index=idx_us
            ).astype("datetime64[us]"),
        },
        index=idx_us,
    )
    s_tz = pd.Series([1, 2], index=idx_tz)
    decoded = codec.decode_frame(codec.encode_frame({"df": df, "s_tz": s_tz}))
    assert decoded["df"].index.tolist() == idx_us.tolist()
    assert decoded["df"].index.name == "dt"
    assert decoded["df"]["dt_s"].tolist() == df["dt_s"].tolist()
    assert decoded["df"]["dt_us"].iloc[0] == pd.Timestamp("2026-12-21 10:00:00")
    assert pd.isna(decoded["df"]["dt_us"].iloc[1])
    assert decoded["s_tz"].index.tolist() == idx_tz.tolist()
    assert decoded["s_tz"].tolist() == [1, 2]


# ======================== 2. 平台路由测试 ========================


def test_xtdata_platform_routing(
    monkeypatch: pytest.MonkeyPatch,
    isolate_xtdata_modules: None,
) -> None:
    # Windows 路由：经轻量代理直通本地 xtquant.xtdata
    fake_pkg: Any = types.ModuleType("xtquant")
    fake_native = types.ModuleType("xtquant.xtdata")
    fake_pkg.xtdata = fake_native
    monkeypatch.setitem(sys.modules, "xtquant", fake_pkg)
    monkeypatch.setitem(sys.modules, "xtquant.xtdata", fake_native)
    monkeypatch.setattr(sys, "platform", "win32")

    mod_win: Any = importlib.import_module("xtbridge.xtdata")
    assert mod_win._xtbridge_native is fake_native

    # force_remote_data 开启时 __setattr__/__delattr__/__dir__ 均路由至远程模块
    xtbridge._config.set_force_remote_data(True)
    try:
        mod_win._temp_remote_attr = 123
        remote_mod: Any = sys.modules["xtbridge._xtdata_remote"]
        assert remote_mod._temp_remote_attr == 123
        assert "_temp_remote_attr" in dir(mod_win)
        delattr(mod_win, "_temp_remote_attr")
        assert not hasattr(remote_mod, "_temp_remote_attr")
    finally:
        xtbridge._config.set_force_remote_data(False)

    # Linux 路由：自动切换远程模式
    sys.modules.pop("xtbridge.xtdata", None)
    monkeypatch.setattr(sys, "platform", "linux")
    mod_linux = importlib.import_module("xtbridge.xtdata")
    assert mod_linux is sys.modules["xtbridge._xtdata_remote"]


def test_windows_force_remote_data_skips_native_xtquant_until_exit(
    monkeypatch: pytest.MonkeyPatch,
    isolate_xtdata_modules: None,
) -> None:
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delitem(sys.modules, "xtquant", raising=False)
    monkeypatch.delitem(sys.modules, "xtquant.xtdata", raising=False)

    xtbridge._config.set_force_remote_data(True)
    try:
        mod: Any = importlib.import_module("xtbridge.xtdata")
        assert mod._xtbridge_native is None
        assert "xtquant" not in sys.modules
        assert "xtquant.xtdata" not in sys.modules
        # 强制远程模式下属性访问与方法路由至远程模块，不触发原生导入
        assert callable(mod.get_full_tick)
        assert mod._xtbridge_native is None
    finally:
        xtbridge._config.set_force_remote_data(False)

    # 退出强制远程模式后，首次直通访问按需懒加载原生 xtquant.xtdata
    fake_pkg: Any = types.ModuleType("xtquant")
    fake_native: Any = types.ModuleType("xtquant.xtdata")
    fake_native.marker = "lazy_loaded"
    fake_pkg.xtdata = fake_native
    monkeypatch.setitem(sys.modules, "xtquant", fake_pkg)
    monkeypatch.setitem(sys.modules, "xtquant.xtdata", fake_native)

    assert mod.marker == "lazy_loaded"
    assert mod._xtbridge_native is fake_native


# ======================== 3. 多实例隔离与共用实例告警 ========================


def test_dual_instances_isolated_and_pure_xtdata_rejects_trader() -> None:
    with (
        MockQmtKernel(account_id="8880001") as trader_kernel,
        MockQmtKernel(account_id="") as data_kernel,
    ):
        assert trader_kernel.port != data_kernel.port
        assert trader_kernel.server is not None and data_kernel.server is not None
        assert trader_kernel.server.boot_id != data_kernel.server.boot_id
        assert trader_kernel.server.capabilities == ["trader", "xtdata", "native"]
        assert data_kernel.server.capabilities == ["xtdata", "native"]
        assert data_kernel.ctx.account_id == ""

        # XtQuantTrader 误连纯行情实例应明确失败
        xtbridge.connect(ip=data_kernel.host, trade_port=data_kernel.port)
        with _trader_client(1) as bad_trader:
            assert bad_trader.connect() == -1

        # 正确分离部署：交易连 trader_kernel，行情连 data_kernel，应零警告
        xtbridge.connect(
            ip=trader_kernel.host,
            trade_port=trader_kernel.port,
            data_port=data_kernel.port,
        )
        with _trader_client(2) as trader, _remote_client(auto_connect=False) as remote:
            with _capture_runtime_warnings() as runtime_warns:
                assert trader.connect() == 0
                remote.connect()
                ticks = remote.get_full_tick(["600000.SH"])
                assert "600000.SH" in ticks
            assert not runtime_warns

            # 重启纯行情实例不应干扰交易实例
            data_kernel.restart_kernel(keep_port=True)
            assert trader_kernel.server.closed is False
            asset = trader.query_stock_asset(StockAccount("8880001"))
            assert asset is not None and asset.total_asset == 100_000.0


def test_shared_instance_warning_both_orders_and_cross_process() -> None:
    with MockQmtKernel(account_id="8880001") as kernel:
        # 顺序 A：先连 XtQuantTrader，再连 RemoteXtData -> 告警
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port, data_port=kernel.port)
        with (
            _trader_client(10, auto_connect=True) as trader,
            _remote_client(auto_connect=False) as remote,
        ):
            assert trader.query_stock_asset(StockAccount("8880001")) is not None
            with _capture_runtime_warnings() as runtime_warns:
                remote.connect()
            assert len(runtime_warns) == 1
            assert "同一个大 QMT 策略实例" in str(runtime_warns[0].message)
            # 内核在收到行情请求后也标记共用告警
            remote.get_full_tick(["600000.SH"])
            assert kernel.server is not None and kernel.server._shared_warned is True

        # 顺序 B：重置本地状态，模拟跨进程（无本地 XtQuantTrader，但服务端 trader_active=True）
        _state.reset_instance_state()
        with _remote_client(auto_connect=False) as remote2:
            with _capture_runtime_warnings() as runtime_warns2:
                remote2.connect()
            assert len(runtime_warns2) == 1

    # 顺序 C：全新内核，先连 RemoteXtData，再连 XtQuantTrader -> 反向同样告警
    with MockQmtKernel(account_id="8880001") as kernel2:
        _state.reset_instance_state()
        xtbridge.connect(ip=kernel2.host, trade_port=kernel2.port, data_port=kernel2.port)
        with _remote_client(auto_connect=False) as remote3, _trader_client(11) as trader3:
            with _capture_runtime_warnings() as warns_pre:
                remote3.connect()
            assert not warns_pre

            with _capture_runtime_warnings() as warns_post:
                assert trader3.connect() == 0
            assert len(warns_post) == 1


# ======================== 4. 行情/财务查询、分片与下载 ========================


def test_remote_xtdata_queries_chunking_and_downloads() -> None:
    import numpy as np
    import pandas as pd

    with MockQmtKernel(account_id="") as kernel:
        backend = kernel.mock_xtdata
        xtbridge.connect(ip=kernel.host, data_port=kernel.port)
        with _remote_client(
            market_chunk_size=2,
            tick_chunk_size=2,
            financial_chunk_size=2,
        ) as remote:
            # 1. get_full_tick 分片（5 只股票，分片大小 2 -> 3 次 RPC）
            codes5 = [f"60000{i}.SH" for i in range(5)]
            ticks = remote.get_full_tick(codes5)
            assert set(ticks.keys()) == set(codes5)
            tick_calls = [c for c in backend.call_log if c[0] == "get_full_tick"]
            assert len(tick_calls) == 3

            # 2. get_market_data_ex（1d + 空表 + datetime 参数 + 分片）
            ex_res = remote.get_market_data_ex(
                [],
                ["600000.SH", "000001.SZ", "EMPTY.SH"],
                period="1d",
                start_time=datetime.datetime(2026, 12, 1),
                count=3,
            )
            assert set(ex_res.keys()) == {"600000.SH", "000001.SZ", "EMPTY.SH"}
            assert ex_res["600000.SH"].shape == (3, 5)
            assert np.isnan(ex_res["600000.SH"]["close"].iloc[1])
            assert ex_res["EMPTY.SH"].shape == (0, 2)

            # 3. get_market_data_ex tick（含嵌套列表列）
            tick_df_map = remote.get_market_data_ex([], ["600000.SH"], period="tick", count=2)
            assert tick_df_map["600000.SH"]["askPrice"].iloc[0] == [10.51, 10.52]

            # 4. get_local_data
            local_res = remote.get_local_data([], ["600000.SH"], period="1d", count=2)
            assert local_res["600000.SH"].shape == (2, 5)

            # 5. get_market_data（K 线多批 concat 与 tick structured ndarray）
            md_kline = remote.get_market_data(
                ["close", "volume"], ["600000.SH", "000001.SZ", "601668.SH"], period="1d"
            )
            assert list(md_kline["close"].index) == ["600000.SH", "000001.SZ", "601668.SH"]
            assert md_kline["volume"].shape == (3, 2)

            md_tick = remote.get_market_data(
                [], ["600000.SH", "000001.SZ", "601668.SH"], period="tick"
            )
            assert isinstance(md_tick["600000.SH"], np.ndarray)
            assert md_tick["600000.SH"]["lastPrice"][0] == pytest.approx(10.5)

            # 6. 合约、板块、日历、除权
            detail = remote.get_instrument_detail("600000.SH", iscomplete=True)
            assert detail is not None and detail["IsComplete"] is True
            detail_list = remote.get_instrument_detail_list(["600000.SH", "000001.SZ", "601668.SH"])
            assert len(detail_list) == 3
            assert remote.get_instrument_type("600000.SH") == {"stock": True}
            assert remote.get_stock_list_in_sector("沪深A股") == [
                "600000.SH",
                "000001.SZ",
                "601668.SH",
            ]
            assert "沪深A股" in remote.get_sector_list()
            assert len(remote.get_trading_dates("SH", count=2)) == 2
            assert remote.get_trading_calendar("SH") == ["20261218", "20261221"]
            assert remote.get_holidays() == ["20260101", "20261001"]
            assert remote.get_market_last_trade_date("SH") == 1797436800000
            divid = remote.get_divid_factors("600000.SH")
            assert isinstance(divid, pd.DataFrame) and divid.shape == (1, 3)

            # 7. 财务与扩展元数据
            fin = remote.get_financial_data(["600000.SH", "000001.SZ", "EMPTY.SH"], ["Income"])
            assert fin["600000.SH"]["Income"]["net_profit"].iloc[0] == pytest.approx(123.45)
            assert fin["EMPTY.SH"]["Income"].shape == (0, 0)
            assert remote.get_index_weight("000300.SH")["600000.SH"] == pytest.approx(0.85)
            assert "510300.SH" in remote.get_etf_info()
            assert remote.get_cb_info("110059.SH")["convert_price"] == pytest.approx(10.5)
            assert "609999.SH" in remote.get_ipo_info()
            assert remote.get_his_st_data("600000.SH") == {}
            assert remote.get_main_contract("IF00.IF") == "IF2612.IF"
            main_series = remote.get_main_contract("IF00.IF", "20261201", "20261221")
            assert isinstance(main_series, pd.Series) and len(main_series) == 2
            assert remote.get_sec_main_contract("IF00.IF") == "IF2701.IF"
            assert "1d" in remote.get_period_list()
            assert "SH" in remote.get_markets()
            assert remote.is_stock_type("600000.SH", "stock") is True

            # 8. 下载与逐股进度回调
            progress_events: list[dict[str, Any]] = []
            remote.download_history_data("600000.SH", "1d", "20261201")
            dl2 = remote.download_history_data2(
                ["600000.SH", "000001.SZ"],
                "1d",
                callback=progress_events.append,
            )
            assert set(dl2.keys()) == {"600000.SH", "000001.SZ"}
            assert dl2["600000.SH"]["start_time"] == datetime.datetime(2026, 12, 1, 0, 0, 0)
            assert dl2["600000.SH"]["end_time"] == datetime.datetime(2026, 12, 21, 0, 0, 0)
            assert [e["finished"] for e in progress_events] == [1, 2]
            assert all(e["total"] == 2 for e in progress_events)

            # tuple 周期经 JSON 往返后仍以 tuple 传入原生后端
            remote.get_market_data_ex([], ["600000.SH"], period=(3001, 60000), count=1)
            last_ex = [c[1] for c in backend.call_log if c[0] == "get_market_data_ex"][-1]
            assert last_ex["period"] == (3001, 60000)
            assert isinstance(last_ex["period"], tuple)

            fin_prog: list[dict[str, Any]] = []
            remote.download_financial_data(["600000.SH"], ["Income"])
            remote.download_financial_data2(
                ["600000.SH"], ["Income", "Balance"], callback=fin_prog.append
            )
            assert [e["finished"] for e in fin_prog] == [1, 2]
            remote.download_sector_data()
            remote.download_index_weight()

            # 9. 本地时间工具函数与不支持接口检查
            tt = _xtdata_remote.datetime_to_timetag("20261221")
            assert _xtdata_remote.timetag_to_datetime(tt, "%Y%m%d") == "20261221"
            with pytest.raises(NotImplementedError):
                _xtdata_remote.read_feather("a.fe")


# ======================== 5. 实时订阅、重连重订阅与僵尸回收 ========================


def test_realtime_subscribe_coalesce_resubscribe_and_unsubscribe() -> None:
    with MockQmtKernel(account_id="") as kernel:
        backend = kernel.mock_xtdata
        xtbridge.connect(ip=kernel.host, data_port=kernel.port)
        quote_events: list[dict[str, Any]] = []
        whole_events: list[dict[str, Any]] = []
        with _remote_client(reconnect_delays=(0.05, 0.1)) as remote:
            seq_q = remote.subscribe_quote(
                "600000.SH", period="1m", count=1, callback=quote_events.append
            )
            seq_w = remote.subscribe_whole_quote(
                ["600000.SH", "000001.SZ"], callback=whole_events.append
            )
            assert seq_q > 0 and seq_w > 0
            assert len(backend.active_subs) == 2

            # 模拟全市场订阅告警
            with _capture_runtime_warnings() as runtime_warns:
                seq_heavy = remote.subscribe_whole_quote(["SH", "SZ"])
            assert runtime_warns
            remote.unsubscribe_quote(seq_heavy)

            # 推送单股 K 线与全推快照（来自独立后台线程）
            backend.push_to_all("quote", {"600000.SH": [{"time": 1000, "close": 10.1}]})
            backend.push_to_all("whole_quote", {"600000.SH": {"time": 1000, "lastPrice": 10.2}})

            assert wait_until(lambda: len(quote_events) >= 1 and len(whole_events) >= 1)
            assert quote_events[0]["600000.SH"][0]["close"] == pytest.approx(10.1)
            assert whole_events[0]["600000.SH"]["lastPrice"] == pytest.approx(10.2)

            # 内核重启（新 boot_id）：行情 SSE 自动重连并重订阅，原 client_seq 保持不变
            kernel.restart_kernel(keep_port=True)
            assert wait_until(lambda: len(backend.active_subs) == 2, timeout=4.0)

            before_q = len(quote_events)
            backend.push_to_all("quote", {"600000.SH": [{"time": 2000, "close": 10.8}]})
            assert wait_until(lambda: len(quote_events) > before_q, timeout=3.0)
            assert quote_events[-1]["600000.SH"][0]["close"] == pytest.approx(10.8)

            # 退订后远端订阅清空，行情 SSE 自动停止
            remote.unsubscribe_quote(seq_q)
            remote.unsubscribe_quote(seq_w)
            assert len(backend.active_subs) == 0
            assert remote._sse is None


def test_zombie_subscription_reaped_after_grace_period() -> None:
    with MockQmtKernel(account_id="", data_sub_grace_sec=0.15) as kernel:
        backend = kernel.mock_xtdata
        xtbridge.connect(ip=kernel.host, data_port=kernel.port)
        with _remote_client(reconnect_delays=(5.0,)) as remote:
            try:
                seq = remote.subscribe_quote("600000.SH", period="1m", callback=lambda _: None)
                assert seq > 0
                assert len(backend.active_subs) == 1

                # 模拟客户端异常掉线（直接掐断 SSE 不再重连，也不发 unsubscribe）
                assert remote._sse is not None
                remote._sse.stop()
                remote._sse = None

                # 超过宽限期 0.15s 后内核应自动调用 unsubscribe_quote 回收僵尸订阅
                assert wait_until(lambda: len(backend.active_subs) == 0, timeout=2.0)
                assert len(backend.unsubscribed_seqs) >= 1
            finally:
                # 避免 disconnect 再次请求已回收订阅报错
                remote._subs.clear()


def test_subscribe_without_callback_not_reaped_and_same_boot_resub_dedups() -> None:
    with MockQmtKernel(account_id="", data_sub_grace_sec=0.15) as kernel:
        backend = kernel.mock_xtdata
        xtbridge.connect(ip=kernel.host, data_port=kernel.port)
        with (
            _remote_client() as remote_no_cb,
            _remote_client(auto_connect=False, reconnect_delays=(0.05, 0.1)) as remote_cb,
        ):
            seq_no_cb = remote_no_cb.subscribe_quote("600000.SH", period="1m", callback=None)
            assert seq_no_cb > 0
            time.sleep(0.3)
            # 无回调订阅不建 SSE，不应被 30s/0.15s 僵尸回收误退订
            assert len(backend.active_subs) == 1
            remote_no_cb.unsubscribe_quote(seq_no_cb)
            assert len(backend.active_subs) == 0

            # 同一 boot_id 下 SSE 闪断重连，应退订旧 remote_sub_id 避免重复订阅
            remote_cb.connect()
            events: list[dict[str, Any]] = []
            seq_cb = remote_cb.subscribe_quote("600000.SH", period="1m", callback=events.append)
            assert seq_cb > 0
            assert len(backend.active_subs) == 1
            old_seqs = set(backend.active_subs.keys())

            assert remote_cb._sse is not None
            remote_cb._sse.abort_connection()
            assert wait_until(
                lambda: (
                    len(backend.active_subs) == 1 and set(backend.active_subs.keys()) != old_seqs
                ),
                timeout=3.0,
            )
            assert old_seqs.issubset(set(backend.unsubscribed_seqs))
            remote_cb.unsubscribe_quote(seq_cb)
            assert len(backend.active_subs) == 0


def test_reap_stale_data_client_retries_when_queue_full(monkeypatch: pytest.MonkeyPatch) -> None:
    with MockQmtKernel(account_id="", data_sub_grace_sec=0.05) as kernel:
        assert kernel.server is not None
        srv = kernel.server
        calls: list[str] = []
        results = iter([False, True])

        def _fake_cleanup(cid: str) -> bool:
            calls.append(cid)
            return next(results)

        monkeypatch.setattr(srv.data_service, "cleanup_client", _fake_cleanup)
        srv._data_client_disconnected_at["client-a"] = time.monotonic() - 1.0

        srv._reap_stale_data_clients(time.monotonic())
        assert calls == ["client-a"]
        assert "client-a" in srv._data_client_disconnected_at

        srv._reap_stale_data_clients(time.monotonic())
        assert calls == ["client-a", "client-a"]
        assert "client-a" not in srv._data_client_disconnected_at


# ======================== 6. 工作线程异步不阻塞交易主线程 ========================


def test_slow_xtdata_query_does_not_block_trade_main_thread() -> None:
    with MockQmtKernel(account_id="8880001") as kernel:
        kernel.mock_xtdata.delay_sec = 0.25
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port, data_port=kernel.port)
        with _trader_client(20) as trader, _remote_client(auto_connect=False) as remote:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", RuntimeWarning)
                assert trader.connect() == 0
                remote.connect()

            tick_result: dict[str, Any] = {}

            def _slow_query() -> None:
                tick_result["data"] = remote.get_full_tick(["600000.SH"])

            t = threading.Thread(target=_slow_query, daemon=True)
            t.start()
            time.sleep(0.04)  # 确保慢查询已进入 xtdata 工作线程睡眠

            t0 = time.perf_counter()
            asset = trader.query_stock_asset(StockAccount("8880001"))
            trade_elapsed = time.perf_counter() - t0

            t.join(timeout=3.0)
            assert asset is not None
            assert "600000.SH" in tick_result["data"]
            # 交易查询不应等待 0.25s 的行情慢查询完成
            assert trade_elapsed < 0.15


def test_remote_xtdata_auth_and_token_rejection() -> None:
    with MockQmtKernel(account_id="", token="secret-token") as kernel:
        xtbridge.connect(ip=kernel.host, data_port=kernel.port, token="wrong")
        with _remote_client(auto_connect=False) as bad_remote:
            with pytest.raises(BridgeError) as exc_info:
                bad_remote.connect()
            assert exc_info.value.code == "UNAUTHORIZED"

        xtbridge.connect(ip=kernel.host, data_port=kernel.port, token="secret-token")
        with _remote_client() as good_remote:
            assert "600000.SH" in good_remote.get_full_tick(["600000.SH"])


def test_xtdata_read_timeout_does_not_duplicate_retry_and_skips_cancelled() -> None:
    import pandas  # noqa: F401  # 避免冷导入耗时挤占 0.15s 读超时窗口

    with MockQmtKernel(account_id="") as kernel:
        backend = kernel.mock_xtdata
        backend.delay_sec = 0.45
        xtbridge.connect(ip=kernel.host, data_port=kernel.port)
        with _remote_client(timeout=0.15) as remote1, _remote_client(timeout=0.08) as remote2:
            # 启动第 2 个并发请求并在排队期间超时断连，应被工作线程跳过
            err2: list[Exception] = []

            def _queued_call() -> None:
                time.sleep(0.03)
                try:
                    remote2.get_full_tick(["000001.SZ"])
                except Exception as exc:
                    err2.append(exc)

            t2 = threading.Thread(target=_queued_call, daemon=True)
            t2.start()

            t0 = time.perf_counter()
            with pytest.raises(BridgeError) as exc_info:
                remote1.get_market_data_ex([], ["600000.SH"], period="1d", count=5)
            elapsed = time.perf_counter() - t0
            assert exc_info.value.code == "NETWORK_ERROR"
            # 不应将 TimeoutError 当作断连自动重试，耗时应接近单次 0.15s
            assert elapsed < 0.35

            t2.join(timeout=2.0)
            assert len(err2) == 1
            assert isinstance(err2[0], BridgeError) and err2[0].code == "NETWORK_ERROR"

            # 等待首个慢任务在工作线程结束，确认未被重复调用且第 2 个排队任务已被取消跳过
            assert wait_until(
                lambda: any(c[0] == "get_market_data_ex" for c in backend.call_log),
                timeout=2.0,
            )
            time.sleep(0.05)
            market_calls = [c for c in backend.call_log if c[0] == "get_market_data_ex"]
            tick_calls = [c for c in backend.call_log if c[0] == "get_full_tick"]
            assert len(market_calls) == 1
            assert len(tick_calls) == 0


# ======================== 7. 队列关闭、退订清理与分片边界测试 ========================


def test_data_service_close_drains_full_queue_and_cleans_subs() -> None:
    backend = MockXtDataBackend()
    svc = XtDataService(
        AuditLogger(enabled=False, echo=False),
        max_queue_size=2,
        xtdata_provider=lambda: backend,
    )
    try:
        # 先建立一个活跃订阅
        assert svc.submit(
            DataTask(
                req_id=1,
                action="subscribe",
                params={"client_id": "c1", "kind": "quote", "stock_code": "600000.SH"},
            )
        )
        assert wait_until(lambda: len(backend.active_subs) == 1, timeout=2.0)

        # 注入阻塞任务并塞满有界队列
        gate = threading.Event()
        entered = threading.Event()
        orig_full_tick = backend.get_full_tick

        def _blocking_tick(code_list: list[str]) -> dict[str, Any]:
            if code_list == ["BLOCK.SH"]:
                entered.set()
                gate.wait(timeout=3.0)
            return orig_full_tick(code_list)

        backend.get_full_tick = _blocking_tick  # type: ignore[method-assign]
        assert svc.submit(
            DataTask(req_id=2, action="full_tick", params={"code_list": ["BLOCK.SH"]})
        )
        assert entered.wait(timeout=2.0)
        for req_id, code in ((3, "SKIP1.SH"), (4, "SKIP2.SH")):
            assert svc.submit(
                DataTask(req_id=req_id, action="full_tick", params={"code_list": [code]})
            )

        # 在另一个线程放行当前任务，主线程立即 close()
        threading.Timer(0.05, gate.set).start()
        svc.close(timeout=2.0)

        # 排队任务被清空跳过，工作线程退出并自动退订活跃订阅
        assert len(backend.active_subs) == 0
        assert len(backend.unsubscribed_seqs) == 1
        called_codes = [c[1]["code_list"] for c in backend.call_log if c[0] == "get_full_tick"]
        assert ["SKIP1.SH"] not in called_codes
        assert ["SKIP2.SH"] not in called_codes
    finally:
        svc.close()


def test_unsubscribe_quote_stops_sse_even_when_rpc_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    with MockQmtKernel(account_id="") as kernel:
        xtbridge.connect(ip=kernel.host, data_port=kernel.port)
        with _remote_client() as remote:
            seq = remote.subscribe_quote("600000.SH", period="1m", callback=lambda _: None)
            assert remote._sse is not None
            sse_thread = remote._sse._thread
            assert sse_thread is not None and sse_thread.is_alive()

            assert remote.client is not None

            monkeypatch.setattr(
                remote.client,
                "request_json",
                raiser(BridgeError("NETWORK_ERROR", "simulated disconnect")),
            )
            with pytest.raises(BridgeError, match="simulated disconnect"):
                remote.unsubscribe_quote(seq)

            assert remote._sse is None
            assert not sse_thread.is_alive()


def test_sse_hello_same_boot_does_not_leak_data_refcount() -> None:
    with MockQmtKernel(account_id="8880001") as kernel:
        backend = kernel.mock_xtdata
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port, data_port=kernel.port)
        with (
            _trader_client(401) as trader,
            _remote_client(auto_connect=False, reconnect_delays=(0.05, 0.1)) as remote,
        ):
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", RuntimeWarning)
                assert trader.connect() == 0
                assert trader.query_stock_asset(StockAccount("8880001")) is not None
                remote.connect()
                seq = remote.subscribe_quote("600000.SH", period="1m", callback=lambda _: None)
                assert seq > 0
                assert remote._sse is not None
                remote._sse.abort_connection()
                assert wait_until(lambda: len(backend.unsubscribed_seqs) >= 1, timeout=3.0)

            boot_id = remote.boot_id
            assert boot_id is not None
            assert _state._DATA_BOOT_IDS.get(boot_id) == 1
            remote.disconnect()
            assert boot_id not in _state._DATA_BOOT_IDS


def test_zombie_subscription_reaped_when_sse_drops_during_subscribe() -> None:
    backend = MockXtDataBackend()
    sub_entered = threading.Event()
    sub_release = threading.Event()
    orig_sub = backend.subscribe_quote

    def _slow_sub(*args: Any, **kwargs: Any) -> int:
        sub_entered.set()
        sub_release.wait(timeout=3.0)
        return orig_sub(*args, **kwargs)

    backend.subscribe_quote = _slow_sub  # type: ignore[method-assign]
    with MockQmtKernel(account_id="", data_sub_grace_sec=0.1, mock_xtdata=backend) as kernel:
        xtbridge.connect(ip=kernel.host, data_port=kernel.port)
        with _remote_client(reconnect_delays=(5.0,)) as remote:
            try:
                sub_result: list[int] = []

                def _do_sub() -> None:
                    sub_result.append(
                        remote.subscribe_quote("600000.SH", period="1m", callback=lambda _: None)
                    )

                t = threading.Thread(target=_do_sub, daemon=True)
                t.start()
                assert sub_entered.wait(timeout=2.0)

                # 在 subscribe 尚未落入 _client_subs 前掐断行情 SSE，再放行 subscribe 完成
                assert remote._sse is not None
                remote._sse.stop()
                remote._sse = None
                sub_release.set()
                t.join(timeout=3.0)
                assert sub_result and sub_result[0] > 0

                # 宽限期过后必须仍能回收该僵尸订阅
                assert wait_until(lambda: len(backend.active_subs) == 0, timeout=2.0)
                assert len(backend.unsubscribed_seqs) >= 1
            finally:
                remote._subs.clear()


def test_download_timeout_override_batching_and_chunked_market_data_sorted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pandas as pd

    backend = MockXtDataBackend()
    orig_get_market_data = backend.get_market_data

    def _skewed_market_data(
        field_list: list[str] | None = None,
        stock_list: list[str] | None = None,
        period: str = "1d",
        *args: Any,
        **kwargs: Any,
    ) -> dict[str, Any]:
        stocks = list(stock_list or [])
        if period == "1d" and len(stocks) == 2 and stocks[0] == "600000.SH":
            return {
                "close": pd.DataFrame(
                    [[10.0, 10.2], [11.0, 11.2]],
                    index=stocks,
                    columns=["20261215", "20261217"],
                )
            }
        if period == "1d" and stocks == ["601668.SH"]:
            return {
                "close": pd.DataFrame(
                    [[5.0, 5.1, 5.2]],
                    index=stocks,
                    columns=["20261215", "20261216", "20261217"],
                )
            }
        return orig_get_market_data(field_list, stock_list, period, *args, **kwargs)

    backend.get_market_data = _skewed_market_data  # type: ignore[method-assign]
    with MockQmtKernel(account_id="", mock_xtdata=backend) as kernel:
        monkeypatch.setenv("XTBRIDGE_DATA_TIMEOUT", "120")
        xtbridge.connect(ip=kernel.host, data_port=kernel.port)
        with _remote_client(market_chunk_size=2) as remote:
            assert remote.client is not None
            assert remote.client.order_timeout == pytest.approx(120.0)

            # 捕获 _post_download 实际传给 request_raw/request_json 的 timeout
            seen_timeouts: list[float | None] = []
            orig_raw = remote.client.request_raw

            def _spy_raw(*args: Any, **kwargs: Any) -> tuple[str, bytes]:
                seen_timeouts.append(kwargs.get("timeout"))
                return orig_raw(*args, **kwargs)

            monkeypatch.setattr(remote.client, "request_raw", _spy_raw)

            # callback=None 时按 market_chunk_size=2 分片批量下载（3 只股仅 2 次请求而非 3 次）
            dl = remote.download_history_data2(["600000.SH", "000001.SZ", "601668.SH"], "1d")
            assert set(dl.keys()) == {"600000.SH", "000001.SZ", "601668.SH"}
            dl_calls = [c for c in backend.call_log if c[0] == "download_history_data2"]
            assert len(dl_calls) == 2
            assert seen_timeouts == [120.0, 120.0]

            # 分片合并 get_market_data 必须保证时间列按升序排列
            md = remote.get_market_data(
                ["close"], ["600000.SH", "000001.SZ", "601668.SH"], period="1d"
            )
            assert list(md["close"].columns) == ["20261215", "20261216", "20261217"]

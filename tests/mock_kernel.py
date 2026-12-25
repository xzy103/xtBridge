"""本地仿真大 QMT 内核宿主，用于在无大 QMT 环境下运行真实 ``xtbridge.kernel``。"""

from __future__ import annotations

import contextlib
import datetime
import http.client
import json
import queue
import sys
import threading
import time
from collections.abc import Callable, Generator
from dataclasses import dataclass, field
from typing import Any

import xtbridge
from xtbridge.kernel import RUNTIMES_ATTR, KernelServer, mount
from xtbridge.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtbridge.xttype import (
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


class MockXtDataBackend:
    """模拟大 QMT 内置 ``xtquant.xtdata``，用于离线验证远程行情、编码与实时推送。"""

    def __init__(self) -> None:
        self.enable_hello = True
        self.connected = False
        self.call_log: list[tuple[str, dict[str, Any]]] = []
        self.delay_sec: float = 0.0
        self._sub_seq = 0
        self.active_subs: dict[int, tuple[str, Any, Callable[[dict[str, Any]], None] | None]] = {}
        self.unsubscribed_seqs: list[int] = []
        self._lock = threading.Lock()

    def connect(self) -> MockXtDataBackend:
        self.connected = True
        return self

    def _maybe_delay(self) -> None:
        if self.delay_sec > 0:
            time.sleep(self.delay_sec)

    def get_full_tick(self, code_list: list[str]) -> dict[str, Any]:
        self._maybe_delay()
        self.call_log.append(("get_full_tick", {"code_list": list(code_list)}))
        return {
            code: {
                "time": 1797833340000,
                "timetag": "20261221 14:09:00",
                "lastPrice": 10.5 + idx * 0.1,
                "open": 10.2,
                "high": 10.8,
                "low": 10.1,
                "volume": 1000 + idx,
                "askPrice": [10.51, 10.52, 10.53, 10.54, 10.55],
                "bidPrice": [10.49, 10.48, 10.47, 10.46, 10.45],
            }
            for idx, code in enumerate(code_list)
        }

    def get_market_data_ex(
        self,
        field_list: list[str] | None = None,
        stock_list: list[str] | None = None,
        period: str = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = True,
    ) -> dict[str, Any]:
        import numpy as np
        import pandas as pd

        self._maybe_delay()
        stocks = list(stock_list or [])
        fields = list(field_list or [])
        self.call_log.append(
            (
                "get_market_data_ex",
                {
                    "field_list": fields,
                    "stock_list": stocks,
                    "period": period,
                    "start_time": start_time,
                    "end_time": end_time,
                    "count": count,
                    "dividend_type": dividend_type,
                    "fill_data": fill_data,
                },
            )
        )
        out: dict[str, Any] = {}
        for idx, code in enumerate(stocks):
            if code == "EMPTY.SH":
                out[code] = pd.DataFrame(
                    {
                        "time": pd.Series([], dtype="int64"),
                        "close": pd.Series([], dtype="float64"),
                    }
                )
                continue
            if period == "tick":
                df = pd.DataFrame(
                    {
                        "time": np.array([1797833340000, 1797833343000], dtype=np.int64),
                        "lastPrice": np.array([10.5 + idx, np.nan], dtype=np.float64),
                        "askPrice": [[10.51, 10.52], [10.52, 10.53]],
                        "bidVol": [[100, 200], [150, 250]],
                    },
                    index=["20261221140900", "20261221140903"],
                )
            else:
                n = count if count > 0 else 3
                dates = [f"202612{10 + i:02d}" for i in range(n)]
                df = pd.DataFrame(
                    {
                        "time": np.arange(n, dtype=np.int64) * 86400000 + 1797000000000,
                        "open": np.linspace(10.0 + idx, 10.5 + idx, n, dtype=np.float64),
                        "close": np.array(
                            [10.2 + idx if i != 1 else np.nan for i in range(n)],
                            dtype=np.float64,
                        ),
                        "volume": np.arange(1, n + 1, dtype=np.int64) * 100,
                        "note": [f"bar_{i}" for i in range(n)],
                    },
                    index=dates,
                )
            if fields:
                df = df[[c for c in fields if c in df.columns]]
            out[code] = df
        return out

    def get_local_data(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        self.call_log.append(("get_local_data", dict(kwargs)))
        return self.get_market_data_ex(*args, **kwargs)

    def get_market_data(
        self,
        field_list: list[str] | None = None,
        stock_list: list[str] | None = None,
        period: str = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = True,
    ) -> dict[str, Any]:
        import numpy as np
        import pandas as pd

        self._maybe_delay()
        stocks = list(stock_list or [])
        fields = list(field_list or ["close", "volume"])
        self.call_log.append(("get_market_data", {"stock_list": stocks, "period": period}))
        if period == "tick":
            dt = np.dtype([("time", "<i8"), ("lastPrice", "<f8"), ("volume", "<i8")])
            return {
                code: np.array([(1797833340000, 10.5 + i, 100)], dtype=dt)
                for i, code in enumerate(stocks)
            }
        cols = ["20261215", "20261216"]
        res: dict[str, Any] = {}
        for f in fields:
            data = np.array(
                [[10.0 + i, 10.5 + i] for i in range(len(stocks))],
                dtype=np.float64 if f != "volume" else np.int64,
            )
            res[f] = pd.DataFrame(data, index=stocks, columns=cols)
        return res

    def get_instrument_detail(self, stock_code: str, iscomplete: bool = False) -> dict[str, Any]:
        self.call_log.append(("get_instrument_detail", {"stock_code": stock_code}))
        return {
            "ExchangeID": stock_code.split(".")[-1],
            "InstrumentID": stock_code.split(".")[0],
            "InstrumentName": f"模拟_{stock_code}",
            "PreClose": 10.0,
            "UpStopPrice": 11.0,
            "DownStopPrice": 9.0,
            "IsComplete": iscomplete,
        }

    def get_instrument_detail_list(
        self, stock_list: list[str], iscomplete: bool = False
    ) -> dict[str, Any]:
        return {s: self.get_instrument_detail(s, iscomplete=iscomplete) for s in stock_list}

    def get_instrument_type(
        self, stock_code: str, variety_list: list[str] | None = None
    ) -> dict[str, bool]:
        if variety_list:
            return {v: (v == "stock") for v in variety_list}
        return {"stock": True}

    def get_stock_list_in_sector(self, sector_name: str, real_timetag: int | str = -1) -> list[str]:
        self.call_log.append(("get_stock_list_in_sector", {"sector_name": sector_name}))
        return ["600000.SH", "000001.SZ", "601668.SH"]

    def get_sector_list(self) -> list[str]:
        return ["沪深A股", "上证A股", "深证A股"]

    def get_trading_dates(
        self, market: str, start_time: str = "", end_time: str = "", count: int = -1
    ) -> list[int]:
        dates = [1797264000000, 1797350400000, 1797436800000]
        return dates[-count:] if count > 0 else dates

    def get_trading_calendar(
        self, market: str, start_time: str = "", end_time: str = ""
    ) -> list[str]:
        return ["20261218", "20261221"]

    def get_holidays(self) -> list[str]:
        return ["20260101", "20261001"]

    def get_market_last_trade_date(self, market: str) -> int:
        return 1797436800000

    def get_divid_factors(self, stock_code: str, start_time: str = "", end_time: str = "") -> Any:
        import pandas as pd

        return pd.DataFrame(
            {"time": [1700000000000.0], "interest": [0.32], "dr": [1.03]},
            index=["20260615"],
        )

    def get_financial_data(
        self,
        stock_list: list[str],
        table_list: list[str] | None = None,
        start_time: str = "",
        end_time: str = "",
        report_type: str = "report_time",
    ) -> dict[str, dict[str, Any]]:
        import pandas as pd

        tables = list(table_list or ["Income"])
        return {
            s: {
                t: pd.DataFrame({"m_anntime": ["20260430"], "net_profit": [123.45]})
                if s != "EMPTY.SH"
                else pd.DataFrame()
                for t in tables
            }
            for s in stock_list
        }

    def get_index_weight(self, index_code: str) -> dict[str, float]:
        return {"600000.SH": 0.85, "000001.SZ": 0.65}

    def get_etf_info(self) -> dict[str, Any]:
        return {"510300.SH": {"name": "沪深300ETF"}}

    def get_cb_info(self, stockcode: str) -> dict[str, Any]:
        return {"code": stockcode, "convert_price": 10.5}

    def get_ipo_info(self, start_time: str = "", end_time: str = "") -> dict[str, Any]:
        return {"609999.SH": {"issuePrice": 12.0}}

    def get_his_st_data(self, stock_code: str) -> dict[str, Any]:
        return {}

    def get_main_contract(self, code_market: str, start_time: str = "", end_time: str = "") -> Any:
        if start_time and end_time:
            import pandas as pd

            return pd.Series(["IF2612.IF", "IF2701.IF"], index=[1797264000000, 1797436800000])
        return "IF2612.IF"

    def get_sec_main_contract(
        self, code_market: str, start_time: str = "", end_time: str = ""
    ) -> Any:
        return "IF2701.IF"

    def get_period_list(self) -> list[str]:
        return ["tick", "1m", "5m", "1d"]

    def get_markets(self) -> list[str]:
        return ["SH", "SZ", "BJ"]

    def is_stock_type(self, stock: str, tag: str) -> bool:
        return tag == "stock"

    def download_history_data(
        self,
        stock_code: str,
        period: str,
        start_time: Any = "",
        end_time: Any = "",
        incrementally: bool | None = None,
    ) -> None:
        self.call_log.append(
            ("download_history_data", {"stock_code": stock_code, "period": period})
        )

    def download_history_data2(
        self,
        stock_list: list[str],
        period: str,
        start_time: Any = "",
        end_time: Any = "",
        callback: Any = None,
        incrementally: bool | None = None,
    ) -> dict[str, Any]:
        self.call_log.append(
            ("download_history_data2", {"stock_list": list(stock_list), "period": period})
        )
        return {
            s: {
                "start_time": datetime.datetime(2026, 12, 1, 0, 0, 0),
                "end_time": datetime.datetime(2026, 12, 21, 0, 0, 0),
            }
            for s in stock_list
        }

    def download_financial_data(
        self,
        stock_list: list[str],
        table_list: list[str] | None = None,
        start_time: Any = "",
        end_time: Any = "",
        incrementally: bool | None = None,
    ) -> None:
        self.call_log.append(
            (
                "download_financial_data",
                {"stock_list": list(stock_list), "table_list": list(table_list or [])},
            )
        )

    def download_sector_data(self) -> None:
        self.call_log.append(("download_sector_data", {}))

    def download_index_weight(self) -> None:
        self.call_log.append(("download_index_weight", {}))

    def download_holiday_data(self, incrementally: bool = True) -> dict[str, Any]:
        return {"ok": True}

    def download_cb_data(self) -> dict[str, Any]:
        return {"ok": True}

    def download_etf_info(self) -> dict[str, Any]:
        return {"ok": True}

    def download_his_st_data(self) -> dict[str, Any]:
        return {"ok": True}

    def download_history_contracts(self, incrementally: bool = True) -> dict[str, Any]:
        return {"ok": True}

    def _register_sub(
        self,
        kind: str,
        target: Any,
        callback: Callable[[dict[str, Any]], None] | None,
    ) -> int:
        with self._lock:
            self._sub_seq += 1
            seq = self._sub_seq
            self.active_subs[seq] = (kind, target, callback)
        return seq

    def subscribe_quote(
        self,
        stock_code: str,
        period: str = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = 0,
        callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> int:
        return self._register_sub("quote", (stock_code, period), callback)

    def subscribe_quote2(
        self,
        stock_code: str,
        period: str = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = 0,
        dividend_type: str | None = None,
        callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> int:
        return self._register_sub("quote2", (stock_code, period, dividend_type), callback)

    def subscribe_whole_quote(
        self,
        code_list: list[str],
        callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> int:
        return self._register_sub("whole_quote", list(code_list), callback)

    def unsubscribe_quote(self, seq: int) -> None:
        with self._lock:
            self.active_subs.pop(seq, None)
            self.unsubscribed_seqs.append(seq)

    def push_to_all(self, kind: str, data: dict[str, Any]) -> int:
        """从独立后台线程触发指定类型的活跃订阅回调（还原大 QMT 后台 C++ 回调线程）。"""
        match_kinds = ("whole_quote",) if kind == "whole_quote" else ("quote", "quote2")
        with self._lock:
            callbacks = [
                cb
                for sub_kind, _, cb in self.active_subs.values()
                if cb is not None and sub_kind in match_kinds
            ]
        for cb in callbacks:
            t = threading.Thread(target=cb, args=(data,), daemon=True)
            t.start()
            t.join(timeout=2.0)
        return len(callbacks)


@dataclass
class MockQmtAccount:
    m_strAccountID: str = "8880001"
    m_nBrokerType: int = 2
    m_strStatus: str = "登录成功"
    m_dAvailable: float = 100_000.0
    m_dFrozenCash: float = 0.0
    m_dInstrumentValue: float = 0.0
    m_dBalance: float = 100_000.0
    m_dFetchBalance: float = 100_000.0
    m_nPlatformID: int = 0
    m_nAccountClassification: int = 0


@dataclass
class MockQmtOrderTag:
    m_strStrategyName: str = ""
    m_strRemark: str = ""


@dataclass
class MockQmtOrder:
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
    m_nOrderStatus: int = 50
    m_strInsertDate: str = "20261221"
    m_strInsertTime: str = "100000"
    m_strCancelInfo: str = ""
    m_strErrorMsg: str = ""
    m_strOptName: str = "限价买入"
    m_strRemark: str = ""
    m_strInstrumentName: str = "测试股票"
    m_xtTag: MockQmtOrderTag | None = None


@dataclass
class MockQmtPosition:
    m_strAccountID: str
    m_strInstrumentID: str
    m_strExchangeID: str
    m_nVolume: int
    m_nCanUseVolume: int
    m_dOpenPrice: float
    m_dMarketValue: float
    m_nFrozenVolume: int = 0
    m_nOnRoadVolume: int = 0
    m_nYesterdayVolume: int = 0
    m_dAvgOpenPrice: float = 0.0
    m_nDirection: int = 48
    m_dLastPrice: float = 0.0
    m_dProfitRate: float = 0.0
    m_strStockHolder: str = "A123456789"
    m_strInstrumentName: str = "测试股票"
    m_dFloatProfit: float = 0.0
    m_dPositionProfit: float = 0.0
    m_strOpenDate: str = ""


@dataclass
class MockQmtDeal:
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
    m_strInstrumentName: str = "测试股票"
    m_xtTag: MockQmtOrderTag | None = None


@dataclass
class MockQmtCancelError:
    m_strAccountID: str = ""
    m_strOrderSysID: str = ""
    m_strExchangeID: str = "SH"
    m_strRemark: str = ""


@dataclass
class MockPassorderArguments:
    accountID: str
    orderCode: str
    opType: int
    prType: int
    modelPrice: float
    modelVolume: float
    strategyName: str  # 大 QMT 此字段实际存放 userOrderId 备注
    orderType: int = 2_147_483_647
    currentTime: int = 9_223_372_036_854_775_807


@dataclass
class MockContextInfo:
    account_id: str = ""
    stockcode: str = "000001.SZ"
    period: str = "1d"
    barpos: int = 0
    do_back_test: bool = False
    _is_last_bar: bool = False
    set_account_calls: list[str] = field(default_factory=list)
    run_time_calls: list[tuple[str, str, str, str]] = field(default_factory=list)
    full_tick_calls: list[list[str]] = field(default_factory=list)
    instrument_details: dict[str, dict[str, Any]] = field(default_factory=dict)
    scheduled_runs: dict[int, Callable[..., Any]] = field(default_factory=dict)
    cancelled_schedules: list[int | str] = field(default_factory=list)
    _sched_seq: int = 0
    _on_run_time_registered: Callable[[str], None] | None = None

    def __deepcopy__(self, memo: dict[int, Any]) -> MockContextInfo:
        import copy

        cls = self.__class__
        cloned = cls.__new__(cls)
        memo[id(self)] = cloned
        for k, v in self.__dict__.items():
            if k == "_on_run_time_registered":
                cloned.__dict__[k] = None
            else:
                cloned.__dict__[k] = copy.deepcopy(v, memo)
        return cloned

    def set_account(self, account_id: str) -> None:
        self.account_id = account_id
        self.set_account_calls.append(account_id)

    def run_time(self, func_name: str, interval: str, start_time: str, market: str) -> None:
        self.run_time_calls.append((func_name, interval, start_time, market))
        if self._on_run_time_registered is not None:
            self._on_run_time_registered(func_name)

    def schedule_run(
        self,
        func: Callable[..., Any],
        time_point: Any,
        repeat_times: int = 0,
        interval: Any = None,
        name: str = "",
    ) -> int:
        self._sched_seq += 1
        key = self._sched_seq
        self.scheduled_runs[key] = func
        return key

    def cancel_schedule_run(self, key: int | str) -> bool:
        self.cancelled_schedules.append(key)
        if isinstance(key, int) and key in self.scheduled_runs:
            self.scheduled_runs.pop(key, None)
            return True
        return False

    def get_stock_name(self, stock: str) -> str:
        return f"名称_{stock}"

    def is_last_bar(self) -> bool:
        return self._is_last_bar

    def get_full_tick(self, code_list: list[str]) -> dict[str, Any]:
        self.full_tick_calls.append(list(code_list))
        return {code: {"lastPrice": 1.0} for code in code_list}

    def get_instrumentdetail(self, stock_code: str) -> dict[str, Any]:
        return dict(self.instrument_details.get(stock_code, {}))


def _split_code(stock_code: str) -> tuple[str, str]:
    if "." in stock_code:
        inst, exch = stock_code.rsplit(".", 1)
        return inst, exch
    return stock_code, "SH"


_PRICE_TYPE_MAP = {11: 50, 5: 49}


def _mini_to_broker_price_type(pr_type: int) -> int:
    return _PRICE_TYPE_MAP.get(pr_type, pr_type)


class MockQmtKernel:
    """用后台单线程定时器模拟大 QMT 主线程，完整驱动真实的 ``xtbridge.kernel``。"""

    def __init__(
        self,
        account_id: str = "8880001",
        *,
        account_ids: tuple[str, ...] | list[str] | None = None,
        port: int = 0,
        token: str = "",
        allowed_ips: tuple[str, ...] = (),
        read_only: bool = False,
        extra_globals: dict[str, Any] | None = None,
        max_order_value: float = 0.0,
        max_order_volume: int = 0,
        max_orders_per_minute: int = 0,
        max_orders_per_day: int = 0,
        poll_interval_sec: float = 0.01,
        order_callback_delay_sec: float = 0.05,
        cancel_callback_delay_sec: float = 0.03,
        initial_status: str = "登录成功",
        auto_fill_volume: bool = False,
        pending_cancel_timeout: float = 10.0,
        sse_heartbeat_sec: float = 10.0,
        sse_buffer_size: int = 2000,
        data_sub_grace_sec: float = 30.0,
        mock_xtdata: MockXtDataBackend | None = None,
        initial_dt: datetime.datetime | None = None,
    ) -> None:
        if account_ids is not None:
            self.account_ids: tuple[str, ...] = tuple(
                dict.fromkeys(s for a in account_ids if (s := str(a).strip()))
            )
        else:
            cleaned = account_id.strip()
            self.account_ids = (cleaned,) if cleaned else ()
        self.account_id = self.account_ids[0] if self.account_ids else ""
        self.host = "127.0.0.1"
        self.requested_port = port
        self.token = token
        self.allowed_ips = allowed_ips
        self.read_only = read_only
        self.extra_globals = dict(extra_globals) if extra_globals else {}
        self.max_order_value = max_order_value
        self.max_order_volume = max_order_volume
        self.max_orders_per_minute = max_orders_per_minute
        self.max_orders_per_day = max_orders_per_day
        self.poll_interval_sec = poll_interval_sec
        self.order_callback_delay_sec = order_callback_delay_sec
        self.cancel_callback_delay_sec = cancel_callback_delay_sec
        self.pending_cancel_timeout = pending_cancel_timeout
        self.sse_heartbeat_sec = sse_heartbeat_sec
        self.sse_buffer_size = sse_buffer_size
        self.data_sub_grace_sec = data_sub_grace_sec
        self.mock_xtdata = mock_xtdata if mock_xtdata is not None else MockXtDataBackend()
        self._clock_dt: datetime.datetime | None = initial_dt

        self.accounts: dict[str, MockQmtAccount] = {
            aid: MockQmtAccount(m_strAccountID=aid, m_strStatus=initial_status)
            for aid in self.account_ids
        }
        self.account = (
            self.accounts[self.account_ids[0]]
            if self.account_ids
            else MockQmtAccount(m_strAccountID="", m_strStatus=initial_status)
        )
        self.positions: list[MockQmtPosition] = []
        self.orders: list[MockQmtOrder] = []
        self.deals: list[MockQmtDeal] = []

        self.passorder_calls: list[dict[str, Any]] = []
        self.cancel_calls: list[dict[str, Any]] = []

        # 可注入行为开关
        self.passorder_behavior: Callable[[dict[str, Any]], int] | None = None
        self.cancel_behavior: Callable[[str], Any] | None = None
        self.reject_msg: str | None = None
        self.reject_delay_sec: float = 0.02
        self.reject_sync: bool = False
        self.reject_concat_strategy: bool = False
        self.emit_order_junk_after_error: bool = True
        self.suppress_order_callback: bool = False
        self.auto_fill_volume: bool = auto_fill_volume
        self.passorder_sleep_sec: float = 0.0
        self.on_passorder_hook: Callable[[MockQmtKernel], None] | None = None

        self._sysid_seq = 100000
        self._trade_seq = 500000
        self._scheduled: list[tuple[float, Callable[[], None]]] = []
        self._actions: queue.Queue[Callable[[], None]] = queue.Queue()
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._globals: dict[str, Any] = {}
        self._cached_timer_fns: dict[str, list[Callable[..., Any]]] = {}
        self.ctx = MockContextInfo()
        self.ctx._on_run_time_registered = self._record_cached_timer_fn
        self.server: KernelServer | None = None
        self.port: int = 0
        self.url: str = ""

    def _next_sysid(self) -> str:
        self._sysid_seq += 1
        return str(self._sysid_seq)

    def _next_trade_id(self) -> str:
        self._trade_seq += 1
        return f"T{self._trade_seq}"

    def _schedule_on_poll(self, delay_sec: float, fn: Callable[[], None]) -> None:
        self._scheduled.append((time.monotonic() + max(0.0, delay_sec), fn))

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
        call = {
            "op_type": op_type,
            "order_type": order_type,
            "account_id": account_id,
            "stock_code": stock_code,
            "pr_type": pr_type,
            "price": price,
            "volume": volume,
            "strategy_name": strategy_name,
            "quick_trade": quick_trade,
            "user_order_id": user_order_id,
        }
        self.passorder_calls.append(call)

        if self.on_passorder_hook is not None:
            self.on_passorder_hook(self)
        if self.passorder_sleep_sec > 0:
            time.sleep(self.passorder_sleep_sec)
        if self.passorder_behavior is not None:
            return self.passorder_behavior(call)

        inst, exch = _split_code(stock_code)
        now_dt = datetime.datetime.now()
        date_s = now_dt.strftime("%Y%m%d")
        time_s = now_dt.strftime("%H%M%S")
        offset_flag = 48 if op_type == 23 else 49
        broker_pt = _mini_to_broker_price_type(pr_type)
        opt_name = "限价买入" if op_type == 23 else "限价卖出"

        def _make_order(sysid: str, *, order_status: int, cancel_info: str = "") -> MockQmtOrder:
            return MockQmtOrder(
                m_strAccountID=account_id,
                m_strInstrumentID=inst,
                m_strExchangeID=exch,
                m_strOrderSysID=sysid,
                m_nOpType=op_type,
                m_nOffsetFlag=offset_flag,
                m_nDirection=48,
                m_nOrderPriceType=broker_pt,
                m_dLimitPrice=price,
                m_nVolumeTotalOriginal=volume,
                m_nOrderStatus=order_status,
                m_strInsertDate=date_s,
                m_strInsertTime=time_s,
                m_strCancelInfo=cancel_info,
                m_strOptName=opt_name,
                m_strRemark=user_order_id,
                m_xtTag=MockQmtOrderTag(m_strStrategyName=strategy_name, m_strRemark=user_order_id),
            )

        if self.reject_msg is not None:
            msg = self.reject_msg
            err_strategy = (
                f"{strategy_name}_&&&_{user_order_id}"
                if self.reject_concat_strategy and strategy_name
                else user_order_id
            )
            pass_args = MockPassorderArguments(
                accountID=account_id,
                orderCode=stock_code,
                opType=op_type,
                prType=broker_pt,
                modelPrice=price,
                modelVolume=float(volume),
                strategyName=err_strategy,
            )

            def _emit_reject() -> None:
                self._globals["orderError_callback"](ctx, pass_args, msg)
                if self.emit_order_junk_after_error:
                    junk_order = _make_order(
                        f"xt{self._next_sysid()}", order_status=57, cancel_info=msg
                    )
                    self.orders.append(junk_order)
                    self._globals["order_callback"](ctx, junk_order)

            if self.reject_sync:
                _emit_reject()
            else:
                self._schedule_on_poll(self.reject_delay_sec, _emit_reject)
            return 0

        if self.suppress_order_callback:
            return 0

        sysid = self._next_sysid()
        order = _make_order(sysid, order_status=50)

        def _emit_report() -> None:
            self.orders.append(order)
            self._globals["order_callback"](ctx, order)
            if self.auto_fill_volume:
                order.m_nVolumeTraded = volume
                order.m_dTradedPrice = price
                order.m_nOrderStatus = 56
                deal = MockQmtDeal(
                    m_strAccountID=account_id,
                    m_strInstrumentID=inst,
                    m_strExchangeID=exch,
                    m_nOpType=op_type,
                    m_nOffsetFlag=offset_flag,
                    m_nDirection=48,
                    m_strTradeID=self._next_trade_id(),
                    m_strTradeDate=date_s,
                    m_strTradeTime=time_s,
                    m_dPrice=price,
                    m_nVolume=volume,
                    m_dTradeAmount=round(price * volume, 2),
                    m_strOrderSysID=sysid,
                    m_strRemark=user_order_id,
                    m_dCommission=0.1,
                )
                self.deals.append(deal)
                self._globals["order_callback"](ctx, order)
                self._globals["deal_callback"](ctx, deal)

        self._schedule_on_poll(self.order_callback_delay_sec, _emit_report)
        return 0

    def _handle_cancel(self, order_sysid: str, account_id: str, account_type: str, ctx: Any) -> Any:
        self.cancel_calls.append(
            {
                "order_sysid": order_sysid,
                "account_id": account_id,
                "account_type": account_type,
            }
        )
        if self.cancel_behavior is not None:
            return self.cancel_behavior(order_sysid)

        target = next((o for o in self.orders if o.m_strOrderSysID == order_sysid), None)
        if target is None or target.m_nOrderStatus in (53, 54, 56, 57):
            return False

        def _emit_cancel() -> None:
            target.m_nOrderStatus = 54
            self._globals["order_callback"](ctx, target)

        self._schedule_on_poll(self.cancel_callback_delay_sec, _emit_cancel)
        return True

    def _handle_get_trade_detail_data(
        self, account_id: str, account_type: str, data_type: str
    ) -> list[Any]:
        acct = self.accounts.get(account_id)
        if acct is None:
            return []
        match data_type:
            case "account":
                return [acct]
            case "position":
                return [p for p in self.positions if p.m_strAccountID == account_id]
            case "order":
                return [o for o in self.orders if o.m_strAccountID == account_id]
            case "deal":
                return [d for d in self.deals if d.m_strAccountID == account_id]
            case _:
                return []

    def _record_cached_timer_fn(self, func_name: str) -> None:
        """还原大 QMT 真实行为：注册 run_time 时捕获并永久缓存函数对象引用，重复注册叠加触发。"""
        fn = self._globals.get(func_name)
        if callable(fn):
            self._cached_timer_fns.setdefault(func_name, []).append(fn)

    def _build_globals(self) -> dict[str, Any]:
        base: dict[str, Any] = {
            "passorder": self._handle_passorder,
            "cancel": self._handle_cancel,
            "get_trade_detail_data": self._handle_get_trade_detail_data,
            "timetag_to_datetime": lambda ts, fmt="%Y%m%d %H:%M:%S": (
                datetime.datetime.fromtimestamp(ts / 1000.0).strftime(fmt)
            ),
        }
        base.update(self.extra_globals)
        return base

    def __enter__(self) -> MockQmtKernel:
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    def start(self) -> None:
        self._stop_event.clear()
        self._ready_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="mock-qmt-kernel",
            daemon=True,
        )
        self._thread.start()
        if not self._ready_event.wait(timeout=5.0):
            raise RuntimeError("MockQmtKernel failed to start")

    def stop(self) -> None:
        self._stop_event.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)
        self._thread = None

    def _dispatch_on_poll_thread(self, fn: Callable[[], None], wait_timeout: float) -> bool:
        done = threading.Event()

        def _wrapped() -> None:
            try:
                fn()
            finally:
                done.set()

        self._actions.put(_wrapped)
        return done.wait(timeout=wait_timeout)

    def run_on_poll_thread(self, fn: Callable[[], None], wait_timeout: float = 2.0) -> None:
        self._dispatch_on_poll_thread(fn, wait_timeout)

    def _now_dt(self) -> datetime.datetime:
        return self._clock_dt if self._clock_dt is not None else datetime.datetime.now()

    def _now_ts(self) -> float:
        return self._clock_dt.timestamp() if self._clock_dt is not None else time.time()

    def set_clock(self, dt: datetime.datetime) -> None:
        """设置内核虚拟时钟（用于跨秒重启与跨日演练）。"""
        self._clock_dt = dt

    def advance_clock(self, **delta_kwargs: float) -> datetime.datetime:
        """向前推进内核虚拟时钟。"""
        base = self._now_dt()
        self._clock_dt = base + datetime.timedelta(**delta_kwargs)
        return self._clock_dt

    def _mount_and_init(self) -> None:
        prev_server = self.server
        self._globals = self._build_globals()
        mount(
            self._globals,
            account_ids=self.account_ids,
            version="0.1.0",
            port=self.requested_port,
            token=self.token,
            allowed_ips=self.allowed_ips,
            read_only=self.read_only,
            max_order_value=self.max_order_value,
            max_order_volume=self.max_order_volume,
            max_orders_per_minute=self.max_orders_per_minute,
            max_orders_per_day=self.max_orders_per_day,
            pending_cancel_timeout=self.pending_cancel_timeout,
            sse_heartbeat_sec=self.sse_heartbeat_sec,
            sse_buffer_size=self.sse_buffer_size,
            data_sub_grace_sec=self.data_sub_grace_sec,
            skip_upgrade=True,
            enable_audit_log=False,
            audit_echo=False,
            xtdata_provider=lambda: self.mock_xtdata,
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

    def restart_kernel(self, *, keep_port: bool = True) -> None:
        """模拟大 QMT 策略重载（保留柜台 orders/deals，新建 KernelServer 与 boot_id）。"""
        if keep_port:
            self.requested_port = self.port
        if not self._dispatch_on_poll_thread(self._mount_and_init, wait_timeout=5.0):
            raise RuntimeError("MockQmtKernel restart timed out")

    def emit_after_init(self) -> None:
        self.run_on_poll_thread(lambda: self._globals["after_init"](self.ctx))

    def emit_handlebar(self, barpos: int | None = None) -> None:
        def _fire() -> None:
            if barpos is not None:
                self.ctx.barpos = barpos
            self._globals["handlebar"](self.ctx)

        self.run_on_poll_thread(_fire)

    def fire_run_time(self, func_name: str) -> int:
        """按大 QMT 真实行为触发已注册的所有缓存定时器函数，返回触发次数。"""
        fired = 0

        def _fire() -> None:
            nonlocal fired
            for fn in list(self._cached_timer_fns.get(func_name, ())):
                fn(self.ctx)
                fired += 1

        self.run_on_poll_thread(_fire)
        return fired

    def emit_account_callback(self, account_id: str | None = None) -> None:
        target = self.accounts[account_id] if account_id else self.account
        self.run_on_poll_thread(lambda: self._globals["account_callback"](self.ctx, target))

    def emit_position_callback(self, pos: MockQmtPosition) -> None:
        self.run_on_poll_thread(lambda: self._globals["position_callback"](self.ctx, pos))

    def emit_cancel_error_callback(self, cancel_info: Any, msg: str = "") -> None:
        self.run_on_poll_thread(
            lambda: self._globals["cancelError_callback"](self.ctx, cancel_info, msg)
        )

    def emit_order_and_deal(self, order: MockQmtOrder, deal: MockQmtDeal | None = None) -> None:
        def _emit() -> None:
            self.orders.append(order)
            self._globals["order_callback"](self.ctx, order)
            if deal is not None:
                self.deals.append(deal)
                self._globals["deal_callback"](self.ctx, deal)

        self.run_on_poll_thread(_emit)

    def _run_loop(self) -> None:
        self._mount_and_init()
        self._ready_event.set()

        try:
            while not self._stop_event.is_set():
                while True:
                    try:
                        action = self._actions.get_nowait()
                    except queue.Empty:
                        break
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


def wait_until(
    predicate: Callable[[], object],
    timeout: float = 3.0,
    interval: float = 0.01,
) -> bool:
    """轮询等待条件成立，超时返回当前求值结果。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


def raiser(exc: Exception) -> Callable[..., Any]:
    """构造调用即抛出指定异常的测试桩函数。"""

    def _fn(*_args: Any, **_kwargs: Any) -> Any:
        raise exc

    return _fn


def raw_http(
    kernel: MockQmtKernel,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, Any]]:
    """向仿真内核发送原始 HTTP 请求并解析 JSON 响应。"""
    with contextlib.closing(http.client.HTTPConnection(kernel.host, kernel.port, timeout=3.0)) as c:
        c.request(method, path, body=body, headers=headers or {})
        resp = c.getresponse()
        return resp.status, json.loads(resp.read().decode("utf-8"))


def make_mock_order(
    *,
    sysid: str,
    account_id: str = "8880001",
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
        m_strAccountID=account_id,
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


def make_mock_deal(
    *,
    trade_id: str,
    sysid: str,
    account_id: str = "8880001",
    instrument: str = "600000",
    exchange: str = "SH",
    price: float = 10.0,
    volume: int = 100,
    trade_date: str = "20261221",
    trade_time: str = "103000",
    remark: str = "",
) -> MockQmtDeal:
    return MockQmtDeal(
        m_strAccountID=account_id,
        m_strInstrumentID=instrument,
        m_strExchangeID=exchange,
        m_nOpType=23,
        m_nOffsetFlag=48,
        m_nDirection=48,
        m_strTradeID=trade_id,
        m_strTradeDate=trade_date,
        m_strTradeTime=trade_time,
        m_dPrice=price,
        m_nVolume=volume,
        m_dTradeAmount=price * volume,
        m_strOrderSysID=sysid,
        m_strRemark=remark,
    )


def make_filled_pair(
    *,
    trade_id: str,
    sysid: str,
    account_id: str = "8880001",
    remark: str = "",
    instrument: str = "600000",
    exchange: str = "SH",
    price: float = 10.0,
    volume: int = 100,
    trade_date: str = "20261221",
    trade_time: str = "103000",
    strategy: str | None = None,
) -> tuple[MockQmtOrder, MockQmtDeal]:
    return (
        make_mock_order(
            sysid=sysid,
            account_id=account_id,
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
        make_mock_deal(
            trade_id=trade_id,
            sysid=sysid,
            account_id=account_id,
            instrument=instrument,
            exchange=exchange,
            price=price,
            volume=volume,
            trade_date=trade_date,
            trade_time=trade_time,
            remark=remark,
        ),
    )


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

        return wait_until(_matched, timeout=timeout)

    def wait_trade(self, traded_id: str, timeout: float = 2.0) -> bool:
        def _matched() -> bool:
            with self.lock:
                return any(t.traded_id == traded_id for t in self.trades)

        return wait_until(_matched, timeout=timeout)

    def timeline_kinds(self, *kinds: str) -> list[str]:
        with self.lock:
            return [k for k, _, _ in self.timeline if k in kinds]


@contextlib.contextmanager
def bridge_session(
    kernel: MockQmtKernel | None = None,
    *,
    session: int = 0,
    auto_start: bool = True,
    attach_callback: bool = True,
    relaxed: bool | None = None,
    connect_timeout: float = 3.0,
    **trader_kwargs: Any,
) -> Generator[tuple[MockQmtKernel, XtQuantTrader, TraderEventCollector], None, None]:
    """启动仿真内核并连接 ``XtQuantTrader``，退出时自动释放资源。"""
    k = kernel if kernel is not None else MockQmtKernel()
    cb = TraderEventCollector()
    with k:
        xtbridge.connect(ip=k.host, trade_port=k.port)
        trader = XtQuantTrader(
            session=session,
            callback=cb if attach_callback else None,
            **trader_kwargs,
        )
        if relaxed is not None:
            trader.set_relaxed_response_order_enabled(relaxed)
        try:
            if auto_start:
                trader.start()
                assert trader.connect() == 0
                if attach_callback:
                    assert cb.connected.wait(timeout=connect_timeout)
            yield k, trader, cb
        finally:
            if cb.block_push_event is not None:
                cb.block_push_event.set()
                cb.block_push_event = None
            trader.stop()

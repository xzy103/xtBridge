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
from .kernel import RUNTIMES_ATTR, KernelServer, mount

DEFAULT_DRY_RUN_PORT = 18766
DEFAULT_DRY_RUN_ACCOUNT = "8880001"
DEFAULT_DRY_RUN_CASH = 1_000_000.0
DEFAULT_DRY_RUN_PRICE = 10.0
DEFAULT_COMMISSION_RATE = 0.0003


def _split_code(stock_code: str) -> tuple[str, str]:
    if "." in stock_code:
        inst, exch = stock_code.rsplit(".", 1)
        return inst, exch.upper()
    return stock_code, "SH"


def _normalize_accounts(account_id: str | Sequence[str]) -> tuple[str, ...]:
    if isinstance(account_id, str):
        cleaned = account_id.strip()
        return (cleaned,) if cleaned else ()
    return tuple(dict.fromkeys(s for item in account_id if (s := str(item).strip())))


_PRICE_TYPE_MAP = {11: 50, 5: 49}


def _mini_to_broker_price_type(pr_type: int) -> int:
    return _PRICE_TYPE_MAP.get(pr_type, pr_type)


class DryRunXtDataBackend:
    """离线仿真 ``xtquant.xtdata`` 后端，仅在实际调用 DataFrame 接口时懒加载 pandas/numpy。"""

    def __init__(self, prices: Mapping[str, float] | None = None) -> None:
        self.enable_hello = True
        self.connected = False
        self._lock = threading.Lock()
        self._prices: dict[str, float] = {
            str(k).strip().upper(): float(v) for k, v in (prices or {}).items()
        }
        self._sub_seq = 0
        self.active_subs: dict[int, tuple[str, Any, Callable[[dict[str, Any]], None] | None]] = {}

    def connect(self) -> DryRunXtDataBackend:
        self.connected = True
        return self

    def has_price(self, stock_code: str) -> bool:
        code = stock_code.strip().upper()
        with self._lock:
            return code in self._prices

    def get_price(self, stock_code: str) -> float:
        code = stock_code.strip().upper()
        with self._lock:
            return self._prices.get(code, DEFAULT_DRY_RUN_PRICE)

    def set_price(self, stock_code: str, price: float) -> None:
        code = stock_code.strip().upper()
        with self._lock:
            self._prices[code] = float(price)

    def _tick_dict(self, stock_code: str, *, volume: int = 1000) -> dict[str, Any]:
        price = self.get_price(stock_code)
        now_ms = int(time.time() * 1000)
        timetag = datetime.datetime.now().strftime("%Y%m%d %H:%M:%S")
        return {
            "time": now_ms,
            "timetag": timetag,
            "lastPrice": price,
            "open": round(price * 0.99, 4),
            "high": round(price * 1.02, 4),
            "low": round(price * 0.98, 4),
            "lastClose": price,
            "volume": volume,
            "amount": round(price * volume, 2),
            "askPrice": [round(price + 0.01 * i, 4) for i in range(1, 6)],
            "bidPrice": [round(max(0.01, price - 0.01 * i), 4) for i in range(1, 6)],
            "askVol": [100, 200, 300, 400, 500],
            "bidVol": [100, 200, 300, 400, 500],
        }

    def get_full_tick(self, code_list: Sequence[str]) -> dict[str, Any]:
        return {str(code): self._tick_dict(str(code)) for code in code_list}

    def get_market_data_ex(
        self,
        field_list: Sequence[str] = (),
        stock_list: Sequence[str] = (),
        period: Any = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = True,
    ) -> dict[str, Any]:
        del start_time, end_time, dividend_type, fill_data
        import numpy as np
        import pandas as pd

        fields = list(field_list)
        n = count if count > 0 else 5
        today = datetime.date.today()
        out: dict[str, Any] = {}
        for code in stock_list:
            code_s = str(code)
            base_price = self.get_price(code_s)
            if period == "tick":
                now_ms = int(time.time() * 1000)
                df = pd.DataFrame(
                    {
                        "time": np.array([now_ms - 3000, now_ms], dtype=np.int64),
                        "lastPrice": np.array([base_price, base_price], dtype=np.float64),
                        "volume": np.array([100, 200], dtype=np.int64),
                    }
                )
            else:
                days = [today - datetime.timedelta(days=n - 1 - i) for i in range(n)]
                dates = [d.strftime("%Y%m%d") for d in days]
                ts = np.array(
                    [
                        int(datetime.datetime(d.year, d.month, d.day).timestamp() * 1000)
                        for d in days
                    ],
                    dtype=np.int64,
                )
                closes = np.full(n, base_price, dtype=np.float64)
                df = pd.DataFrame(
                    {
                        "time": ts,
                        "open": closes,
                        "high": np.round(closes * 1.01, 4),
                        "low": np.round(closes * 0.99, 4),
                        "close": closes,
                        "volume": np.full(n, 1000, dtype=np.int64),
                        "amount": np.round(closes * 1000, 2),
                    },
                    index=dates,
                )
            if fields:
                df = df[[c for c in fields if c in df.columns]]
            out[code_s] = df
        return out

    def get_local_data(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        return self.get_market_data_ex(*args, **kwargs)

    def get_market_data(
        self,
        field_list: Sequence[str] = (),
        stock_list: Sequence[str] = (),
        period: Any = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = True,
    ) -> dict[str, Any]:
        del start_time, end_time, dividend_type, fill_data
        import numpy as np
        import pandas as pd

        stocks = [str(s) for s in stock_list]
        fields = list(field_list) or ["open", "high", "low", "close", "volume"]
        if period == "tick":
            dt = np.dtype([("time", "<i8"), ("lastPrice", "<f8"), ("volume", "<i8")])
            now_ms = int(time.time() * 1000)
            return {
                code: np.array([(now_ms, self.get_price(code), 100)], dtype=dt) for code in stocks
            }
        n = count if count > 0 else 5
        today = datetime.date.today()
        cols = [(today - datetime.timedelta(days=n - 1 - i)).strftime("%Y%m%d") for i in range(n)]
        res: dict[str, Any] = {}
        for f in fields:
            if f == "volume":
                data = np.full((len(stocks), n), 1000, dtype=np.int64)
            elif stocks:
                data = np.array(
                    [[self.get_price(code)] * n for code in stocks],
                    dtype=np.float64,
                )
            else:
                data = np.empty((0, n), dtype=np.float64)
            res[f] = pd.DataFrame(data, index=stocks, columns=cols)
        return res

    def get_instrument_detail(self, stock_code: str, iscomplete: bool = False) -> dict[str, Any]:
        inst, exch = _split_code(stock_code)
        price = self.get_price(stock_code)
        return {
            "ExchangeID": exch,
            "InstrumentID": inst,
            "InstrumentName": f"仿真_{stock_code}",
            "PreClose": price,
            "UpStopPrice": round(price * 1.1, 4),
            "DownStopPrice": round(price * 0.9, 4),
            "IsComplete": bool(iscomplete),
        }

    def get_instrument_detail_list(
        self, stock_list: Sequence[str], iscomplete: bool = False
    ) -> dict[str, Any]:
        return {
            str(s): self.get_instrument_detail(str(s), iscomplete=iscomplete) for s in stock_list
        }

    def get_instrument_type(
        self, stock_code: str, variety_list: Sequence[str] | None = None
    ) -> dict[str, bool]:
        del stock_code
        if variety_list:
            return {str(v): (str(v) == "stock") for v in variety_list}
        return {"stock": True}

    def get_stock_list_in_sector(self, sector_name: str, real_timetag: int | str = -1) -> list[str]:
        del sector_name, real_timetag
        with self._lock:
            custom = list(self._prices.keys())
        defaults = ["600000.SH", "000001.SZ", "601668.SH"]
        return list(dict.fromkeys([*defaults, *custom]))

    def get_sector_list(self) -> list[str]:
        return ["沪深A股", "上证A股", "深证A股"]

    def get_trading_dates(
        self, market: str, start_time: str = "", end_time: str = "", count: int = -1
    ) -> list[int]:
        del market, start_time, end_time
        today = datetime.date.today()
        n = count if count > 0 else 5
        dates = [
            int(
                datetime.datetime.combine(
                    today - datetime.timedelta(days=n - 1 - i), datetime.time()
                ).timestamp()
                * 1000
            )
            for i in range(n)
        ]
        return dates

    def get_trading_calendar(
        self, market: str, start_time: str = "", end_time: str = ""
    ) -> list[str]:
        del market, start_time, end_time
        today = datetime.date.today()
        return [(today - datetime.timedelta(days=4 - i)).strftime("%Y%m%d") for i in range(5)]

    def get_holidays(self) -> list[str]:
        return []

    def get_market_last_trade_date(self, market: str) -> int:
        del market
        today = datetime.date.today()
        return int(datetime.datetime.combine(today, datetime.time()).timestamp() * 1000)

    def get_divid_factors(self, stock_code: str, start_time: str = "", end_time: str = "") -> Any:
        del stock_code, start_time, end_time
        import pandas as pd

        return pd.DataFrame(columns=["time", "interest", "stockBonus", "stockGift", "dr"])

    def get_financial_data(
        self,
        stock_list: Sequence[str],
        table_list: Sequence[str] = (),
        start_time: str = "",
        end_time: str = "",
        report_type: str = "report_time",
    ) -> dict[str, dict[str, Any]]:
        del start_time, end_time, report_type
        import pandas as pd

        tables = list(table_list) or ["Income"]
        return {str(s): {str(t): pd.DataFrame() for t in tables} for s in stock_list}

    def get_index_weight(self, index_code: str) -> dict[str, float]:
        del index_code
        return {"600000.SH": 0.5, "000001.SZ": 0.5}

    def get_etf_info(self) -> dict[str, Any]:
        return {}

    def get_cb_info(self, stockcode: str) -> dict[str, Any]:
        return {"code": stockcode}

    def get_ipo_info(self, start_time: str = "", end_time: str = "") -> dict[str, Any]:
        del start_time, end_time
        return {}

    def get_his_st_data(self, stock_code: str) -> dict[str, Any]:
        del stock_code
        return {}

    def get_main_contract(self, code_market: str, start_time: str = "", end_time: str = "") -> str:
        del start_time, end_time
        return code_market

    def get_sec_main_contract(
        self, code_market: str, start_time: str = "", end_time: str = ""
    ) -> str:
        del start_time, end_time
        return code_market

    def get_period_list(self) -> list[str]:
        return ["tick", "1m", "5m", "15m", "30m", "60m", "1d"]

    def get_markets(self) -> list[str]:
        return ["SH", "SZ", "BJ"]

    def is_stock_type(self, stock: str, tag: str) -> bool:
        del stock
        return tag == "stock"

    def download_history_data(self, *args: Any, **kwargs: Any) -> None:
        del args, kwargs

    def download_history_data2(
        self,
        stock_list: Sequence[str],
        *args: Any,
        **kwargs: Any,
    ) -> dict[str, Any]:
        del args, kwargs
        now = datetime.datetime.now()
        return {str(s): {"start_time": now, "end_time": now} for s in stock_list}

    def download_financial_data(self, *args: Any, **kwargs: Any) -> None:
        del args, kwargs

    def download_sector_data(self) -> None:
        return None

    def download_index_weight(self) -> None:
        return None

    def download_holiday_data(self, incrementally: bool = True) -> dict[str, Any]:
        del incrementally
        return {"ok": True}

    def download_cb_data(self) -> dict[str, Any]:
        return {"ok": True}

    def download_etf_info(self) -> dict[str, Any]:
        return {"ok": True}

    def download_his_st_data(self) -> dict[str, Any]:
        return {"ok": True}

    def download_history_contracts(self, incrementally: bool = True) -> dict[str, Any]:
        del incrementally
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
        period: Any = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = 0,
        callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> int:
        del start_time, end_time, count
        return self._register_sub("quote", (stock_code.upper(), period), callback)

    def subscribe_quote2(
        self,
        stock_code: str,
        period: Any = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = 0,
        dividend_type: str | None = None,
        callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> int:
        del start_time, end_time, count
        return self._register_sub("quote2", (stock_code.upper(), period, dividend_type), callback)

    def subscribe_whole_quote(
        self,
        code_list: Sequence[str],
        callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> int:
        codes = [str(c).upper() for c in code_list]
        return self._register_sub("whole_quote", codes, callback)

    def unsubscribe_quote(self, seq: int) -> None:
        with self._lock:
            self.active_subs.pop(seq, None)

    def push_quote(self, stock_code: str, price: float, *, volume: int = 1000) -> int:
        """更新标的最新价并向匹配的活跃行情订阅推送一次实时回调。"""
        code = stock_code.strip().upper()
        self.set_price(code, price)
        tick = self._tick_dict(code, volume=volume)
        bar = {
            "time": tick["time"],
            "open": tick["open"],
            "high": tick["high"],
            "low": tick["low"],
            "close": price,
            "volume": volume,
            "amount": tick["amount"],
        }
        to_fire: list[tuple[Callable[[dict[str, Any]], None], dict[str, Any]]] = []
        with self._lock:
            for kind, target, cb in self.active_subs.values():
                if cb is None:
                    continue
                if kind == "whole_quote":
                    if not target or code in target or any("." not in c for c in target):
                        to_fire.append((cb, {code: tick}))
                elif isinstance(target, tuple) and target and target[0] == code:
                    to_fire.append((cb, {code: [bar]}))

        for cb, payload in to_fire:
            t = threading.Thread(target=cb, args=(payload,), daemon=True)
            t.start()
            t.join(timeout=2.0)
        return len(to_fire)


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
    m_nOrderStatus: int = 50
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


@dataclass
class _SimPosition:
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


class DryRunEnv:
    """离线 ``dry-run`` 仿真内核环境句柄。

    既支持 ``with xtbridge.dry_run(...) as env:`` 上下文自动清理并还原配置，
    也支持单行 ``xtbridge.dry_run(...)`` 启动并在进程退出时由 ``atexit`` 自动释放。
    """

    def __init__(
        self,
        account_id: str | Sequence[str] = DEFAULT_DRY_RUN_ACCOUNT,
        *,
        cash: float | Mapping[str, float] = DEFAULT_DRY_RUN_CASH,
        positions: (
            Sequence[Mapping[str, Any]] | Mapping[str, Sequence[Mapping[str, Any]]] | None
        ) = None,
        prices: Mapping[str, float] | None = None,
        auto_fill: bool = False,
        commission_rate: float = DEFAULT_COMMISSION_RATE,
        t_plus_one: bool = False,
        port: int = 0,
        token: str = "",
        allowed_ips: Sequence[str] = (),
        read_only: bool = False,
        max_order_value: float = 0.0,
        max_order_volume: int = 0,
        max_orders_per_minute: int = 0,
        max_orders_per_day: int = 0,
        poll_interval_sec: float = 0.01,
        order_delay_sec: float = 0.02,
        cancel_delay_sec: float = 0.02,
        auto_connect: bool = True,
        initial_dt: datetime.datetime | None = None,
    ) -> None:
        self.account_ids: tuple[str, ...] = _normalize_accounts(account_id)
        self.requested_port = int(port)
        self.token = str(token)
        self.allowed_ips = tuple(allowed_ips)
        self.read_only = bool(read_only)
        self.max_order_value = float(max_order_value)
        self.max_order_volume = int(max_order_volume)
        self.max_orders_per_minute = int(max_orders_per_minute)
        self.max_orders_per_day = int(max_orders_per_day)
        self.auto_fill = bool(auto_fill)
        self.commission_rate = max(0.0, float(commission_rate))
        self.t_plus_one = bool(t_plus_one)
        self.poll_interval_sec = max(0.002, float(poll_interval_sec))
        self.order_delay_sec = max(0.0, float(order_delay_sec))
        self.cancel_delay_sec = max(0.0, float(cancel_delay_sec))
        self.auto_connect = bool(auto_connect)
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
        self._saved_config: tuple[str | None, int | None, int | None, str | None, bool] | None = (
            None
        )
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

            pos_items: Sequence[Mapping[str, Any]] = ()
            if isinstance(positions, Mapping):
                pos_items = positions.get(aid, ())
            elif positions is not None and idx == 0:
                pos_items = positions

            for item in pos_items:
                code = str(item.get("stock_code", "")).strip().upper()
                if not code:
                    continue
                inst, exch = _split_code(code)
                vol = int(item.get("volume", 0))
                can_use = int(item.get("can_use_volume", vol))
                has_explicit_price = self.xtdata_backend.has_price(code)
                avg_price = float(item.get("avg_price", self.xtdata_backend.get_price(code)))
                if "last_price" in item:
                    last_price = float(item["last_price"])
                    self.xtdata_backend.set_price(code, last_price)
                elif has_explicit_price:
                    last_price = self.xtdata_backend.get_price(code)
                else:
                    last_price = avg_price
                    self.xtdata_backend.set_price(code, last_price)
                mkt_val = round(vol * last_price, 2)
                profit = round((last_price - avg_price) * vol, 2)
                rate = ((last_price - avg_price) / avg_price) if avg_price > 0 else 0.0
                self._positions[aid][code] = _SimPosition(
                    m_strAccountID=aid,
                    m_strInstrumentID=inst,
                    m_strExchangeID=exch,
                    m_nVolume=vol,
                    m_nCanUseVolume=can_use,
                    m_dOpenPrice=avg_price,
                    m_dAvgOpenPrice=avg_price,
                    m_dMarketValue=mkt_val,
                    m_nYesterdayVolume=can_use,
                    m_dLastPrice=last_price,
                    m_dProfitRate=round(rate, 6),
                    m_strInstrumentName=f"仿真_{code}",
                    m_dFloatProfit=profit,
                    m_dPositionProfit=profit,
                )
            self._recalc_account(aid)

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

    def _emit_reject(
        self,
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
        inst, exch = _split_code(stock_code)
        now_dt = self._now_dt()
        pass_args = _SimPassorderArguments(
            accountID=account_id,
            orderCode=stock_code,
            opType=op_type,
            prType=broker_pt,
            modelPrice=price,
            modelVolume=float(volume),
            strategyName=user_order_id,
        )
        junk = _SimOrder(
            m_strAccountID=account_id,
            m_strInstrumentID=inst,
            m_strExchangeID=exch,
            m_strOrderSysID=f"xt{self._next_sysid()}",
            m_nOpType=op_type,
            m_nOffsetFlag=48 if op_type == 23 else 49,
            m_nDirection=48,
            m_nOrderPriceType=broker_pt,
            m_dLimitPrice=price,
            m_nVolumeTotalOriginal=volume,
            m_nOrderStatus=57,
            m_strInsertDate=now_dt.strftime("%Y%m%d"),
            m_strInsertTime=now_dt.strftime("%H%M%S"),
            m_strCancelInfo=msg,
            m_strErrorMsg=msg,
            m_strOptName="限价买入" if op_type == 23 else "限价卖出",
            m_strRemark=user_order_id,
            m_strInstrumentName=f"仿真_{stock_code}",
            m_xtTag=_SimOrderTag(m_strStrategyName=strategy_name, m_strRemark=user_order_id),
        )

        def _fire() -> None:
            self._globals["orderError_callback"](ctx, pass_args, msg)
            self._orders[account_id].append(junk)
            self._globals["order_callback"](ctx, junk)

        self._schedule_on_poll(self.order_delay_sec, _fire)

    def _apply_fill_on_poll(
        self,
        order: _SimOrder,
        fill_volume: int,
        fill_price: float,
        ctx: Any,
    ) -> bool:
        if order.m_nOrderStatus in (53, 54, 56, 57):
            return False
        remaining = order.m_nVolumeTotalOriginal - order.m_nVolumeTraded
        if remaining <= 0:
            return False
        qty = min(remaining, max(1, int(fill_volume)))
        price = float(fill_price) if fill_price > 0 else order._exec_price
        account_id = order.m_strAccountID
        code = f"{order.m_strInstrumentID}.{order.m_strExchangeID}"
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
        order.m_nOrderStatus = 56 if is_complete else 55

        closed_pos: _SimPosition | None = None
        if order.m_nOpType == 23:
            # 买入：释放对应冻结资金并按实际成交扣款，增加持仓
            actual_cost = amount + commission
            if is_complete:
                released = order._frozen_cash_remaining
                order._frozen_cash_remaining = 0.0
            else:
                ratio = qty / remaining
                released = round(order._frozen_cash_remaining * ratio, 2)
                order._frozen_cash_remaining = max(
                    0.0, round(order._frozen_cash_remaining - released, 2)
                )
            acct.m_dFrozenCash = max(0.0, round(acct.m_dFrozenCash - released, 2))
            acct.m_dAvailable = round(acct.m_dAvailable + released - actual_cost, 2)

            pos_map = self._positions[account_id]
            pos = pos_map.get(code)
            if pos is None:
                pos = _SimPosition(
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
                pos_map[code] = pos
            else:
                total_vol = pos.m_nVolume + qty
                new_avg = round((pos.m_dOpenPrice * pos.m_nVolume + price * qty) / total_vol, 4)
                pos.m_nVolume = total_vol
                if not self.t_plus_one:
                    pos.m_nCanUseVolume += qty
                pos.m_dOpenPrice = new_avg
                pos.m_dAvgOpenPrice = new_avg
        else:
            # 卖出：扣减冻结持仓，回笼资金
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

        self._recalc_account(account_id)
        now_dt = self._now_dt()
        deal = _SimDeal(
            m_strAccountID=account_id,
            m_strInstrumentID=order.m_strInstrumentID,
            m_strExchangeID=order.m_strExchangeID,
            m_nOpType=order.m_nOpType,
            m_nOffsetFlag=order.m_nOffsetFlag,
            m_nDirection=48,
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

        reject_reason = self._reject_once_msg or self._reject_msg
        if self._reject_once_msg is not None:
            self._reject_once_msg = None
        if reject_reason is not None:
            self._emit_reject(
                account_id,
                code,
                op_type,
                broker_pt,
                exec_price,
                volume,
                strategy_name,
                user_order_id,
                reject_reason,
                ctx,
            )
            return 0

        acct = self._accounts.get(account_id)
        if acct is None:
            self._emit_reject(
                account_id,
                code,
                op_type,
                broker_pt,
                exec_price,
                volume,
                strategy_name,
                user_order_id,
                f"未知账号: {account_id}",
                ctx,
            )
            return 0

        frozen_cash = 0.0
        if op_type == 23:
            need = round(exec_price * volume * (1.0 + self.commission_rate), 2)
            if acct.m_dAvailable + 1e-6 < need:
                self._emit_reject(
                    account_id,
                    code,
                    op_type,
                    broker_pt,
                    exec_price,
                    volume,
                    strategy_name,
                    user_order_id,
                    f"可用资金不足: 需要 {need:.2f}, 可用 {acct.m_dAvailable:.2f}",
                    ctx,
                )
                return 0
            acct.m_dAvailable = round(acct.m_dAvailable - need, 2)
            acct.m_dFrozenCash = round(acct.m_dFrozenCash + need, 2)
            frozen_cash = need
            self._recalc_account(account_id)
        else:
            pos = self._positions[account_id].get(code)
            if pos is None or pos.m_nCanUseVolume < volume:
                avail_vol = pos.m_nCanUseVolume if pos is not None else 0
                self._emit_reject(
                    account_id,
                    code,
                    op_type,
                    broker_pt,
                    exec_price,
                    volume,
                    strategy_name,
                    user_order_id,
                    f"可用持仓不足: 卖出 {volume}, 可用 {avail_vol}",
                    ctx,
                )
                return 0
            pos.m_nCanUseVolume -= volume
            pos.m_nFrozenVolume += volume

        inst, exch = _split_code(code)
        now_dt = self._now_dt()
        sysid = self._next_sysid()
        order = _SimOrder(
            m_strAccountID=account_id,
            m_strInstrumentID=inst,
            m_strExchangeID=exch,
            m_strOrderSysID=sysid,
            m_nOpType=op_type,
            m_nOffsetFlag=48 if op_type == 23 else 49,
            m_nDirection=48,
            m_nOrderPriceType=broker_pt,
            m_dLimitPrice=float(price) if price > 0 else exec_price,
            m_nVolumeTotalOriginal=volume,
            m_nOrderStatus=50,
            m_strInsertDate=now_dt.strftime("%Y%m%d"),
            m_strInsertTime=now_dt.strftime("%H%M%S"),
            m_strOptName="限价买入" if op_type == 23 else "限价卖出",
            m_strRemark=user_order_id,
            m_strInstrumentName=f"仿真_{code}",
            m_xtTag=_SimOrderTag(m_strStrategyName=strategy_name, m_strRemark=user_order_id),
            _frozen_cash_remaining=frozen_cash,
            _exec_price=exec_price,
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
        orders = self._orders.get(account_id, ())
        target = next((o for o in orders if o.m_strOrderSysID == order_sysid), None)
        if target is None or target.m_nOrderStatus in (53, 54, 56, 57):
            return False

        def _emit_cancel() -> None:
            if target.m_nOrderStatus in (53, 54, 56, 57):
                return
            rem_vol = target.m_nVolumeTotalOriginal - target.m_nVolumeTraded
            target.m_nOrderStatus = 53 if target.m_nVolumeTraded > 0 else 54
            acct = self._accounts[account_id]
            code = f"{target.m_strInstrumentID}.{target.m_strExchangeID}"
            if target.m_nOpType == 23:
                released = target._frozen_cash_remaining
                target._frozen_cash_remaining = 0.0
                acct.m_dFrozenCash = max(0.0, round(acct.m_dFrozenCash - released, 2))
                acct.m_dAvailable = round(acct.m_dAvailable + released, 2)
                self._recalc_account(account_id)
            else:
                if (pos := self._positions[account_id].get(code)) is not None:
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
            max_order_value=self.max_order_value,
            max_order_volume=self.max_order_volume,
            max_orders_per_minute=self.max_orders_per_minute,
            max_orders_per_day=self.max_orders_per_day,
            skip_upgrade=True,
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

    def start(self) -> DryRunEnv:
        if self._started:
            return self
        self._closed = False
        self._start_error = None
        self._stop_event.clear()
        self._ready_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="xtbridge-dry-run",
            daemon=True,
        )
        self._thread.start()
        if not self._ready_event.wait(timeout=5.0):
            self._stop_event.set()
            raise RuntimeError("dry-run 内核启动超时")
        if self._start_error is not None:
            self._stop_event.set()
            raise self._start_error
        self._started = True

        if self.auto_connect:
            self._saved_config = _config.snapshot_explicit_config()
            _config.connect(
                ip=self.host,
                trade_port=self.port,
                data_port=self.port,
                token=self.token,
            )
            _config.set_force_remote_data(True)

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

        if self.auto_connect:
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

        if self._saved_config is not None:
            _config.restore_explicit_config(self._saved_config)
            self._saved_config = None
            _state.reset_instance_state()

    stop = close

    def __enter__(self) -> DryRunEnv:
        return self.start()

    def __exit__(self, *_: object) -> None:
        self.close()

    # ======================== 演练与控制接口 ========================

    def restart(self, *, keep_port: bool = True) -> None:
        """模拟大 QMT 策略重载（保留柜台委托/成交/持仓，轮换 ``boot_id`` 触发重连与对账）。"""
        if keep_port and self.port > 0:
            self.requested_port = self.port
        self._run_on_poll(self._mount_and_init, timeout=5.0)

    def fill_order(
        self,
        order_id: int,
        *,
        volume: int | None = None,
        price: float | None = None,
        account_id: str | None = None,
    ) -> bool:
        """手动撮合指定委托（支持部分成交或全部成交，适用于 ``auto_fill=False`` 场景）。"""

        def _do() -> bool:
            if self.server is None:
                return False
            target_accts = [account_id] if account_id else list(self.account_ids)
            for aid in target_accts:
                reg = self.server.registries.get(aid)
                if reg is None:
                    continue
                sysid = reg.get_sysid(order_id)
                if not sysid:
                    continue
                order = next(
                    (o for o in self._orders.get(aid, ()) if o.m_strOrderSysID == sysid),
                    None,
                )
                if order is None:
                    continue
                rem = order.m_nVolumeTotalOriginal - order.m_nVolumeTraded
                fill_vol = rem if volume is None else int(volume)
                fill_px = order._exec_price if price is None else float(price)
                return self._apply_fill_on_poll(order, fill_vol, fill_px, self.ctx)
            return False

        return bool(self._run_on_poll(_do))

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


def dry_run(
    account_id: str | Sequence[str] = DEFAULT_DRY_RUN_ACCOUNT,
    *,
    cash: float | Mapping[str, float] = DEFAULT_DRY_RUN_CASH,
    positions: (
        Sequence[Mapping[str, Any]] | Mapping[str, Sequence[Mapping[str, Any]]] | None
    ) = None,
    prices: Mapping[str, float] | None = None,
    auto_fill: bool = False,
    commission_rate: float = DEFAULT_COMMISSION_RATE,
    t_plus_one: bool = False,
    port: int = 0,
    token: str = "",
    allowed_ips: Sequence[str] = (),
    read_only: bool = False,
    max_order_value: float = 0.0,
    max_order_volume: int = 0,
    max_orders_per_minute: int = 0,
    max_orders_per_day: int = 0,
    auto_connect: bool = True,
) -> DryRunEnv:
    """启动本地离线 ``dry-run`` 仿真大 QMT 内核并返回控制句柄。

    既支持上下文用法（退出自动关闭并还原连接配置），
    也支持单行调用（进程退出时由 ``atexit`` 自动清理）。
    """
    env = DryRunEnv(
        account_id=account_id,
        cash=cash,
        positions=positions,
        prices=prices,
        auto_fill=auto_fill,
        commission_rate=commission_rate,
        t_plus_one=t_plus_one,
        port=port,
        token=token,
        allowed_ips=allowed_ips,
        read_only=read_only,
        max_order_value=max_order_value,
        max_order_volume=max_order_volume,
        max_orders_per_minute=max_orders_per_minute,
        max_orders_per_day=max_orders_per_day,
        auto_connect=auto_connect,
    )
    return env.start()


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
        default=False,
        help="报单后自动按委托价/参考价全部成交（默认关闭）",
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
    parser.add_argument("--max-order-value", type=float, default=0.0, help="单笔金额上限")
    parser.add_argument("--max-order-volume", type=int, default=0, help="单笔股数上限")
    parser.add_argument("--max-orders-per-minute", type=int, default=0, help="每分钟下单上限")
    parser.add_argument("--max-orders-per-day", type=int, default=0, help="当日下单总上限")
    return parser


def _parse_cli_accounts(raw_accounts: list[str] | None) -> tuple[str, ...]:
    if raw_accounts is None:
        return (DEFAULT_DRY_RUN_ACCOUNT,)
    out: list[str] = []
    for item in raw_accounts:
        for part in item.split(","):
            if cleaned := part.strip():
                out.append(cleaned)
    return tuple(dict.fromkeys(out))


def run_dry_run(argv: Sequence[str] | None = None) -> int:
    """CLI 入口：``xtbridge dry-run [选项]``。"""
    parser = _build_cli_parser()
    try:
        ns = parser.parse_args(list(argv) if argv is not None else [])
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    accounts = _parse_cli_accounts(ns.account)
    env = DryRunEnv(
        account_id=accounts,
        cash=ns.cash,
        auto_fill=bool(ns.auto_fill),
        commission_rate=ns.commission_rate,
        t_plus_one=bool(ns.t_plus_one),
        port=ns.port,
        token=ns.token,
        allowed_ips=tuple(ns.allowed_ip or ()),
        read_only=bool(ns.read_only),
        max_order_value=ns.max_order_value,
        max_order_volume=ns.max_order_volume,
        max_orders_per_minute=ns.max_orders_per_minute,
        max_orders_per_day=ns.max_orders_per_day,
        auto_connect=False,
    )

    stop_flag = threading.Event()

    def _on_signal(_signum: int, _frame: Any) -> None:
        stop_flag.set()

    with env:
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
    print("xtBridge Dry-Run 已停止。")
    return 0

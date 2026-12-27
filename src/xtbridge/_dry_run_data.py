"""离线 ``dry-run`` 仿真 ``xtquant.xtdata`` 后端（顶层零第三方依赖）。"""

from __future__ import annotations

import datetime
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

DEFAULT_DRY_RUN_PRICE = 10.0


def _recent_days(count: int, *, default: int = 5) -> list[datetime.date]:
    n = count if count > 0 else default
    today = datetime.date.today()
    return [today - datetime.timedelta(days=n - 1 - i) for i in range(n)]


def _date_to_ms(day: datetime.date) -> int:
    return int(datetime.datetime.combine(day, datetime.time()).timestamp() * 1000)


def split_stock_code(stock_code: str) -> tuple[str, str]:
    if "." in stock_code:
        inst, exch = stock_code.rsplit(".", 1)
        return inst, exch.upper()
    return stock_code, "SH"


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
        out: dict[str, Any] = {}
        if period == "tick":
            now_ms = int(time.time() * 1000)
            for code in stock_list:
                code_s = str(code)
                base_price = self.get_price(code_s)
                df = pd.DataFrame(
                    {
                        "time": np.array([now_ms - 3000, now_ms], dtype=np.int64),
                        "lastPrice": np.array([base_price, base_price], dtype=np.float64),
                        "volume": np.array([100, 200], dtype=np.int64),
                    }
                )
                out[code_s] = df[[c for c in fields if c in df.columns]] if fields else df
            return out

        days = _recent_days(count)
        n = len(days)
        dates = [d.strftime("%Y%m%d") for d in days]
        ts = np.array([_date_to_ms(d) for d in days], dtype=np.int64)
        for code in stock_list:
            code_s = str(code)
            closes = np.full(n, self.get_price(code_s), dtype=np.float64)
            df = pd.DataFrame(
                {
                    "time": ts.copy(),
                    "open": closes,
                    "high": np.round(closes * 1.01, 4),
                    "low": np.round(closes * 0.99, 4),
                    "close": closes,
                    "volume": np.full(n, 1000, dtype=np.int64),
                    "amount": np.round(closes * 1000, 2),
                },
                index=dates,
            )
            out[code_s] = df[[c for c in fields if c in df.columns]] if fields else df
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
        days = _recent_days(count)
        n = len(days)
        cols = [d.strftime("%Y%m%d") for d in days]
        prices = [self.get_price(code) for code in stocks]
        res: dict[str, Any] = {}
        for f in fields:
            if f == "volume":
                data = np.full((len(stocks), n), 1000, dtype=np.int64)
            elif prices:
                data = np.array([[p] * n for p in prices], dtype=np.float64)
            else:
                data = np.empty((0, n), dtype=np.float64)
            res[f] = pd.DataFrame(data, index=stocks, columns=cols)
        return res

    def get_instrument_detail(self, stock_code: str, iscomplete: bool = False) -> dict[str, Any]:
        inst, exch = split_stock_code(stock_code)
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
        return [_date_to_ms(d) for d in _recent_days(count)]

    def get_trading_calendar(
        self, market: str, start_time: str = "", end_time: str = ""
    ) -> list[str]:
        del market, start_time, end_time
        return [d.strftime("%Y%m%d") for d in _recent_days(5)]

    def get_holidays(self) -> list[str]:
        return []

    def get_market_last_trade_date(self, market: str) -> int:
        del market
        return _date_to_ms(datetime.date.today())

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

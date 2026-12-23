"""非 Windows 平台（Linux / macOS 等）的远程 ``xtdata`` 客户端与模块门面。

特性：
- 经 ``HTTP/1.1 Keep-Alive``（JSON + ``gzip`` / ``XTB1`` 列式二进制帧）调用大 QMT 内核
- 仅在调用返回 ``DataFrame`` / ``ndarray`` 的接口时懒导入 ``pandas`` / ``numpy``
- 大批量请求自动分片合并，避免单次大包拖慢大 QMT 或触发超时
- 独立行情 SSE 通道 ``/v1/data/events`` 消费实时推送，支持断线重连自动重订阅
- 与本地 ``XtQuantTrader`` 或服务端 ``trader_active`` 命中同一策略实例时输出明确警告
"""

from __future__ import annotations

import contextlib
import datetime
import http.client
import json
import logging
import os
import socket
import threading
import time
import urllib.parse
import uuid
import warnings
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from . import __version__
from ._config import get_config_generation, resolve_remote_data_endpoint
from ._state import notify_data_trader_active, register_data_instance, unregister_data_instance
from .client import BridgeError, BridgeHttpClient, open_nodelay_connection
from .codec import FRAME_CONTENT_TYPE, decode_frame
from .sse import DEFAULT_RECONNECT_DELAYS, DEFAULT_SSE_READ_TIMEOUT

logger = logging.getLogger("xtbridge.xtdata")

DEFAULT_DATA_TIMEOUT = 60.0
DEFAULT_DOWNLOAD_TIMEOUT = 60.0

MARKET_DATA_CHUNK_SIZE = 50
TICK_DETAIL_CHUNK_SIZE = 200
FINANCIAL_CHUNK_SIZE = 20
WHOLE_QUOTE_WARN_THRESHOLD = 200

_KLINE_PERIODS = frozenset(
    {"1m", "5m", "15m", "30m", "60m", "1h", "1d", "1w", "1mon", "1q", "1hy", "1y"}
)
_DEFAULT_FINANCIAL_TABLES = (
    "Balance",
    "Income",
    "CashFlow",
    "Capital",
    "Top10FlowHolder",
    "Top10Holder",
    "HolderNum",
    "PershareIndex",
)

_UNSUPPORTED_LOCAL_APIS = frozenset(
    {
        "get_data_dir",
        "read_feather",
        "write_feather",
        "create_formula",
        "import_formula",
        "del_formula",
        "get_formulas",
        "subscribe_formula",
        "get_formula_result",
        "bind_formula",
        "unsubscribe_formula",
        "call_formula",
        "gen_factor_index",
        "generate_index_data",
        "get_l2_quote",
        "get_l2_order",
        "get_l2_transaction",
        "subscribe_l2thousand",
        "subscribe_l2thousand_queue",
        "get_l2thousand_queue",
        "create_sector_folder",
        "create_sector",
        "add_sector",
        "remove_stock_from_sector",
        "remove_sector",
        "reset_sector",
        "get_sector_info",
    }
)

# 兼容 xtquant.xtdata 模块级开关
enable_hello: bool = True


def _serialize_time_arg(val: Any) -> Any:
    if isinstance(val, datetime.datetime):
        return {"__dt__": val.isoformat()}
    return val


def _as_list(val: Any) -> list[Any]:
    return list(val) if isinstance(val, list) else []


def _as_dict(val: Any) -> dict[str, Any]:
    return dict(val) if isinstance(val, dict) else {}


def _call_user_callback(
    callback: Callable[[dict[str, Any]], None],
    payload: dict[str, Any],
    context: str,
) -> None:
    try:
        callback(payload)
    except Exception:
        logger.exception("%s callback raised an exception", context)


def _build_market_base_body(
    field_list: Sequence[str],
    period: Any,
    start_time: Any,
    end_time: Any,
    count: int,
    dividend_type: str,
    fill_data: bool,
    *,
    local_only: bool | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "field_list": list(field_list),
        "period": period,
        "start_time": _serialize_time_arg(start_time),
        "end_time": _serialize_time_arg(end_time),
        "count": int(count),
        "dividend_type": dividend_type,
        "fill_data": bool(fill_data),
    }
    if local_only is not None:
        body["local_only"] = local_only
    return body


def _unsubscribe_quietly(client: BridgeHttpClient, client_id: str, sub_id: int) -> None:
    with contextlib.suppress(Exception):
        client.request_json(
            "POST",
            "/v1/data/unsubscribe",
            json_body={"client_id": client_id, "sub_id": sub_id},
            timeout=2.0,
        )


def _chunks(items: Sequence[Any], size: int) -> list[list[Any]]:
    if size <= 0 or len(items) <= size:
        return [list(items)]
    return [list(items[i : i + size]) for i in range(0, len(items), size)]


def _resolve_data_timeout(timeout: float | None = None) -> float:
    if timeout is not None and timeout > 0:
        return float(timeout)
    raw = os.environ.get("XTBRIDGE_DATA_TIMEOUT", "").strip()
    if raw:
        with contextlib.suppress(ValueError):
            val = float(raw)
            if val > 0:
                return val
    return DEFAULT_DATA_TIMEOUT


@dataclass
class _ClientSub:
    client_seq: int
    remote_sub_id: int
    kind: str  # "quote" | "quote2" | "whole_quote"
    params: dict[str, Any]
    callback: Callable[[dict[str, Any]], None] | None


class _DataSseConsumer:
    """消费大 QMT 内核 ``GET /v1/data/events?client_id=...`` 的后台线程。"""

    def __init__(
        self,
        client: BridgeHttpClient,
        client_id: str,
        *,
        on_event: Callable[[int, dict[str, Any]], None],
        on_hello: Callable[[dict[str, Any], bool], None],
        read_timeout: float = DEFAULT_SSE_READ_TIMEOUT,
        reconnect_delays: tuple[float, ...] = DEFAULT_RECONNECT_DELAYS,
    ) -> None:
        self.client = client
        self.client_id = client_id
        self._on_event = on_event
        self._on_hello = on_hello
        self.read_timeout = read_timeout
        self.reconnect_delays = reconnect_delays or DEFAULT_RECONNECT_DELAYS

        self._stop_event = threading.Event()
        self._first_hello_event = threading.Event()
        self._conn_lock = threading.Lock()
        self._active_conn: http.client.HTTPConnection | None = None
        self._active_sock: socket.socket | None = None
        self._active_resp: http.client.HTTPResponse | None = None
        self._thread: threading.Thread | None = None
        self._ever_connected = False
        self._connected = False

    @property
    def is_connected(self) -> bool:
        return self._connected

    def start(self, wait_hello_timeout: float = 2.0) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._stop_event.clear()
            self._first_hello_event.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name="xtbridge-data-sse",
                daemon=True,
            )
            self._thread.start()
        if wait_hello_timeout > 0:
            self._first_hello_event.wait(timeout=wait_hello_timeout)

    def stop(self, timeout: float = 3.0) -> None:
        self._stop_event.set()
        self._abort_active_conn()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        self._thread = None
        self._connected = False

    def abort_connection(self) -> None:
        """主动断开当前行情 SSE 连接（供测试断线重订阅使用）。"""
        self._abort_active_conn()

    def _abort_active_conn(self) -> None:
        with self._conn_lock:
            conn, sock, resp = self._active_conn, self._active_sock, self._active_resp
            self._active_conn = self._active_sock = self._active_resp = None
        if sock is None and conn is not None:
            sock = conn.sock
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                sock.close()
        for resource in (resp, conn):
            if resource is not None:
                with contextlib.suppress(OSError):
                    resource.close()

    def _run_loop(self) -> None:
        backoff_idx = 0
        while not self._stop_event.is_set():
            was_connected = False
            try:
                was_connected = self._stream_once()
            except Exception as exc:
                if not self._stop_event.is_set():
                    logger.warning("data sse connection error: %s", exc)

            if was_connected or self._connected:
                self._connected = False
                backoff_idx = 0

            if self._stop_event.is_set():
                break
            delay = self.reconnect_delays[min(backoff_idx, len(self.reconnect_delays) - 1)]
            backoff_idx += 1
            self._stop_event.wait(delay)

    def _stream_once(self) -> bool:
        conn = open_nodelay_connection(
            self.client.scheme,
            self.client.host,
            self.client.port,
            self.read_timeout,
        )
        with self._conn_lock:
            if self._stop_event.is_set():
                conn.close()
                return False
            self._active_conn = conn

        headers = {
            "Accept": "text/event-stream",
            "Cache-Control": "no-cache",
            "X-Bridge-Version": __version__,
        }
        if self.client.token:
            headers["X-Bridge-Token"] = self.client.token

        query = urllib.parse.urlencode({"client_id": self.client_id})
        target = f"{self.client.base_path}/v1/data/events?{query}"
        try:
            conn.request("GET", target, headers=headers)
            with self._conn_lock:
                if self._active_conn is conn:
                    self._active_sock = conn.sock
            resp = conn.getresponse()
            with self._conn_lock:
                if self._active_conn is conn:
                    self._active_resp = resp
            if resp.status != 200:
                body = resp.read().decode("utf-8", errors="replace")
                raise BridgeError(
                    f"HTTP_{resp.status}",
                    f"data sse rejected (status={resp.status}): {body[:200]}",
                    status=resp.status,
                )

            event_name = "message"
            data_lines: list[str] = []
            connected_fired = False

            while not self._stop_event.is_set():
                raw_line = resp.readline()
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                if not line:
                    if data_lines:
                        connected_fired = (
                            self._handle_frame(event_name, "\n".join(data_lines)) or connected_fired
                        )
                    event_name = "message"
                    data_lines = []
                    continue
                if line.startswith(":"):
                    continue
                field, sep, value = line.partition(":")
                if sep and value.startswith(" "):
                    value = value[1:]
                if field == "event":
                    event_name = value
                elif field == "data":
                    data_lines.append(value)
            return connected_fired
        finally:
            self._abort_active_conn()

    def _handle_frame(self, event_name: str, raw_data: str) -> bool:
        try:
            payload = json.loads(raw_data)
        except Exception as exc:
            logger.warning("invalid data sse json event=%s err=%s", event_name, exc)
            return False
        if not isinstance(payload, dict):
            return False

        if event_name == "hello":
            ver = str(payload.get("version", ""))
            if ver and ver != __version__:
                raise BridgeError("VERSION_MISMATCH", f"data sse version {ver}")
            is_reconnect = self._ever_connected
            self._ever_connected = True
            self._connected = True
            self._first_hello_event.set()
            self._on_hello(payload, is_reconnect)
            return True

        if event_name in ("quote", "whole_quote"):
            sub_id = int(payload.get("sub_id", 0))
            data = payload.get("data")
            if sub_id > 0 and isinstance(data, dict):
                self._on_event(sub_id, data)
        return False


class RemoteXtData:
    """远程 ``xtdata`` 客户端实例（支持单元测试直接实例化，也由非 Windows 模块门面默认持有）。"""

    def __init__(
        self,
        *,
        timeout: float | None = None,
        sse_read_timeout: float = DEFAULT_SSE_READ_TIMEOUT,
        reconnect_delays: tuple[float, ...] = DEFAULT_RECONNECT_DELAYS,
        market_chunk_size: int = MARKET_DATA_CHUNK_SIZE,
        tick_chunk_size: int = TICK_DETAIL_CHUNK_SIZE,
        financial_chunk_size: int = FINANCIAL_CHUNK_SIZE,
        enable_hello_getter: Callable[[], bool] | None = None,
    ) -> None:
        self._timeout = timeout
        self._sse_read_timeout = sse_read_timeout
        self._reconnect_delays = reconnect_delays
        self._market_chunk_size = market_chunk_size
        self._tick_chunk_size = tick_chunk_size
        self._financial_chunk_size = financial_chunk_size
        self._enable_hello_getter = enable_hello_getter

        self._lock = threading.RLock()
        self._client: BridgeHttpClient | None = None
        self._synced_gen: int = -1
        self._registered_boot_id: str | None = None
        self._client_id: str = uuid.uuid4().hex

        self._sub_seq = 0
        self._subs: dict[int, _ClientSub] = {}
        self._remote_to_client: dict[int, int] = {}
        self._sse: _DataSseConsumer | None = None
        self._cb_executor: ThreadPoolExecutor | None = None
        self._resub_executor: ThreadPoolExecutor | None = None

    @property
    def client(self) -> BridgeHttpClient | None:
        return self._client

    @property
    def client_id(self) -> str:
        return self._client_id

    @property
    def boot_id(self) -> str | None:
        return self._client.boot_id if self._client is not None else None

    def _should_hello(self) -> bool:
        if self._enable_hello_getter is not None:
            return bool(self._enable_hello_getter())
        return enable_hello

    # ======================== 连接与生命周期 ========================

    def connect(
        self,
        ip: str = "",
        port: int | None = None,
        remember_if_success: bool = True,
    ) -> RemoteXtData:
        del ip, port, remember_if_success
        with self._lock:
            target_url, eff_token = resolve_remote_data_endpoint()
            eff_timeout = _resolve_data_timeout(self._timeout)
            cur_gen = get_config_generation()

            if (
                self._client is not None
                and self._client.base_url == target_url
                and self._client.token == eff_token
            ):
                self._synced_gen = cur_gen
                return self

            self.disconnect()
            http_client = BridgeHttpClient(
                target_url,
                token=eff_token,
                query_timeout=eff_timeout,
                order_timeout=max(eff_timeout, DEFAULT_DOWNLOAD_TIMEOUT),
            )
            try:
                ping_data = http_client.ping()
                caps = ping_data.get("capabilities")
                if isinstance(caps, list) and "xtdata" not in caps:
                    raise BridgeError(
                        "XTDATA_DISABLED",
                        f"网关 {target_url} 未启用 xtdata 服务 (capabilities={caps})",
                    )
            except Exception:
                http_client.close()
                raise

            boot_id = str(ping_data.get("boot_id", ""))
            trader_active = bool(ping_data.get("trader_active", False))
            self._client = http_client
            self._synced_gen = cur_gen
            self._client_id = uuid.uuid4().hex
            self._registered_boot_id = boot_id

            register_data_instance(boot_id, trader_active=trader_active)
            if self._should_hello():
                self.hello(ping_data)
            return self

    def reconnect(
        self,
        ip: str = "",
        port: int | None = None,
        remember_if_success: bool = True,
    ) -> RemoteXtData:
        with self._lock:
            self.disconnect()
            return self.connect(ip, port, remember_if_success)

    def disconnect(self) -> None:
        with self._lock:
            client = self._client
            client_id = self._client_id
            sse = self._sse
            cb_exec = self._cb_executor
            resub_exec = self._resub_executor
            subs = list(self._subs.values())
            boot_id = self._registered_boot_id

            self._client = None
            self._synced_gen = -1
            self._sse = None
            self._cb_executor = None
            self._resub_executor = None
            self._subs.clear()
            self._remote_to_client.clear()
            self._registered_boot_id = None

        if client is not None:
            for sub in subs:
                if sub.remote_sub_id > 0:
                    _unsubscribe_quietly(client, client_id, sub.remote_sub_id)
        if sse is not None:
            sse.stop()
        for executor in (resub_exec, cb_exec):
            if executor is not None:
                executor.shutdown(wait=False)
        if client is not None:
            client.close()
        unregister_data_instance(boot_id)

    def hello(self, ping_data: dict[str, Any] | None = None) -> None:
        if not self._should_hello():
            return
        client = self._ensure_client()
        info = ping_data if ping_data is not None else client.ping()
        now_s = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        print(
            f"***** xtbridge 远程 xtdata 连接成功 {now_s} *****\n"
            f"服务地址: {client.base_url}\n"
            f"内核版本: {info.get('version', __version__)} (boot_id={info.get('boot_id', '')})\n"
            "设置 xtdata.enable_hello = False 可隐藏此消息"
        )

    def _ensure_client(self) -> BridgeHttpClient:
        with self._lock:
            target_url, eff_token = resolve_remote_data_endpoint()
            cur_gen = get_config_generation()
            if (
                self._client is not None
                and self._synced_gen == cur_gen
                and self._client.base_url == target_url
                and self._client.token == eff_token
            ):
                return self._client
            self.connect()
            assert self._client is not None
            return self._client

    def run(self) -> None:
        """阻塞当前线程以维持行情订阅回调接收。"""
        self._ensure_client()
        with contextlib.suppress(KeyboardInterrupt):
            while self._client is not None:
                time.sleep(1.0)

    # ======================== 底层 RPC 辅助 ========================

    def _post_json(
        self,
        path: str,
        body: dict[str, Any],
        *,
        timeout: float | None = None,
        retry_on_disconnect: bool = True,
    ) -> Any:
        client = self._ensure_client()
        resp = client.request_json(
            "POST",
            path,
            json_body=body,
            timeout=timeout,
            retry_on_disconnect=retry_on_disconnect,
        )
        return resp.get("data")

    def _get_json(self, path: str, *, timeout: float | None = None) -> Any:
        return self._ensure_client().request_json("GET", path, timeout=timeout).get("data")

    def _post_frame(
        self,
        path: str,
        body: dict[str, Any],
        *,
        timeout: float | None = None,
        retry_on_disconnect: bool = True,
    ) -> Any:
        client = self._ensure_client()
        content_type, raw = client.request_raw(
            "POST",
            path,
            json_body=body,
            timeout=timeout,
            accept=FRAME_CONTENT_TYPE,
            retry_on_disconnect=retry_on_disconnect,
        )
        if content_type != FRAME_CONTENT_TYPE:
            raise BridgeError(
                "BAD_RESPONSE",
                f"expected {FRAME_CONTENT_TYPE}, got {content_type!r}",
            )
        return decode_frame(raw)

    def _post_op(
        self,
        path: str,
        op: str,
        *,
        frame: bool = False,
        **params: Any,
    ) -> Any:
        body = {"op": op, **params}
        return self._post_frame(path, body) if frame else self._post_json(path, body)

    def _post_download(self, body: dict[str, Any], *, frame: bool = False) -> Any:
        client = self._ensure_client()
        sender = self._post_frame if frame else self._post_json
        return sender(
            "/v1/data/download",
            body,
            timeout=client.order_timeout,
            retry_on_disconnect=False,
        )

    def _chunked_dict(
        self,
        items: Sequence[str],
        chunk_size: int,
        fetch: Callable[[list[str]], Any],
    ) -> dict[str, Any]:
        codes = list(items)
        if not codes:
            return {}
        merged: dict[str, Any] = {}
        for batch in _chunks(codes, chunk_size):
            part = fetch(batch)
            if isinstance(part, dict):
                merged.update(part)
        return merged

    # ======================== P0 行情与基础数据查询 ========================

    def get_full_tick(self, code_list: Sequence[str]) -> dict[str, Any]:
        return self._chunked_dict(
            code_list,
            self._tick_chunk_size,
            lambda batch: self._post_json("/v1/data/full_tick", {"code_list": batch}),
        )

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
        base = _build_market_base_body(
            field_list,
            period,
            start_time,
            end_time,
            count,
            dividend_type,
            fill_data,
            local_only=False,
        )
        return self._chunked_dict(
            stock_list,
            self._market_chunk_size,
            lambda batch: self._post_frame("/v1/data/market_ex", {**base, "stock_list": batch}),
        )

    def get_local_data(
        self,
        field_list: Sequence[str] = (),
        stock_list: Sequence[str] = (),
        period: Any = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = True,
        data_dir: str | None = None,
    ) -> dict[str, Any]:
        del data_dir  # 远程模式使用大 QMT 宿主本地数据目录
        base = _build_market_base_body(
            field_list,
            period,
            start_time,
            end_time,
            count,
            dividend_type,
            fill_data,
            local_only=True,
        )
        return self._chunked_dict(
            stock_list,
            self._market_chunk_size,
            lambda batch: self._post_frame("/v1/data/market_ex", {**base, "stock_list": batch}),
        )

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
        stocks = list(stock_list)
        if not stocks:
            return {}
        base = _build_market_base_body(
            field_list, period, start_time, end_time, count, dividend_type, fill_data
        )
        parts: list[dict[str, Any]] = []
        for batch in _chunks(stocks, self._market_chunk_size):
            part = self._post_frame("/v1/data/market", {**base, "stock_list": batch})
            if isinstance(part, dict):
                parts.append(part)
        if not parts:
            return {}
        if len(parts) == 1:
            return parts[0]

        if period not in _KLINE_PERIODS:
            merged_raw: dict[str, Any] = {}
            for part in parts:
                merged_raw.update(part)
            return merged_raw

        import pandas as pd

        merged: dict[str, Any] = {}
        for field in dict.fromkeys(k for part in parts for k in part):
            dfs = [part[field] for part in parts if field in part]
            merged[field] = pd.concat(dfs, axis=0, sort=True) if len(dfs) > 1 else dfs[0]
        return merged

    def get_instrument_detail(
        self, stock_code: str, iscomplete: bool = False
    ) -> dict[str, Any] | None:
        return self._post_json(
            "/v1/data/instrument_detail",
            {"stock_code": stock_code, "iscomplete": bool(iscomplete)},
        )

    def get_instrument_detail_list(
        self, stock_list: Sequence[str], iscomplete: bool = False
    ) -> dict[str, Any]:
        return self._chunked_dict(
            stock_list,
            self._tick_chunk_size,
            lambda batch: self._post_json(
                "/v1/data/instrument_detail",
                {"stock_list": batch, "iscomplete": bool(iscomplete)},
            ),
        )

    def get_instrument_type(
        self, stock_code: str, variety_list: Sequence[str] | None = None
    ) -> dict[str, bool]:
        return _as_dict(
            self._post_json(
                "/v1/data/instrument_type",
                {
                    "stock_code": stock_code,
                    "variety_list": list(variety_list) if variety_list is not None else None,
                },
            )
        )

    def get_stock_list_in_sector(self, sector_name: str, real_timetag: int | str = -1) -> list[str]:
        return _as_list(
            self._post_json(
                "/v1/data/sector/stocks",
                {"sector_name": sector_name, "real_timetag": real_timetag},
            )
        )

    def get_sector_list(self) -> list[str]:
        return _as_list(self._get_json("/v1/data/sector/list"))

    def get_trading_dates(
        self,
        market: str,
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
    ) -> list[int]:
        return _as_list(
            self._post_op(
                "/v1/data/trading_dates",
                "trading_dates",
                market=market,
                start_time=start_time,
                end_time=end_time,
                count=int(count),
            )
        )

    def get_trading_calendar(
        self, market: str, start_time: str = "", end_time: str = ""
    ) -> list[str]:
        return _as_list(
            self._post_op(
                "/v1/data/trading_dates",
                "trading_calendar",
                market=market,
                start_time=start_time,
                end_time=end_time,
            )
        )

    def get_holidays(self) -> list[str]:
        return _as_list(self._post_op("/v1/data/trading_dates", "holidays"))

    def get_market_last_trade_date(self, market: str) -> Any:
        return self._post_op("/v1/data/trading_dates", "last_trade_date", market=market)

    def get_divid_factors(self, stock_code: str, start_time: str = "", end_time: str = "") -> Any:
        return self._post_frame(
            "/v1/data/divid_factors",
            {"stock_code": stock_code, "start_time": start_time, "end_time": end_time},
        )

    # ======================== P1 财务与扩展查询 ========================

    def get_financial_data(
        self,
        stock_list: Sequence[str],
        table_list: Sequence[str] = (),
        start_time: str = "",
        end_time: str = "",
        report_type: str = "report_time",
    ) -> dict[str, dict[str, Any]]:
        tables = list(table_list)
        return self._chunked_dict(
            stock_list,
            self._financial_chunk_size,
            lambda batch: self._post_frame(
                "/v1/data/financial",
                {
                    "stock_list": batch,
                    "table_list": tables,
                    "start_time": start_time,
                    "end_time": end_time,
                    "report_type": report_type,
                },
            ),
        )

    def get_index_weight(self, index_code: str) -> dict[str, float]:
        return _as_dict(self._post_json("/v1/data/index_weight", {"index_code": index_code}))

    def get_etf_info(self) -> Any:
        return self._post_op("/v1/data/meta", "etf_info")

    def get_cb_info(self, stockcode: str) -> Any:
        return self._post_op("/v1/data/meta", "cb_info", stockcode=stockcode)

    def get_ipo_info(self, start_time: str = "", end_time: str = "") -> Any:
        return self._post_op("/v1/data/meta", "ipo_info", start_time=start_time, end_time=end_time)

    def get_his_st_data(self, stock_code: str) -> Any:
        return self._post_op("/v1/data/meta", "his_st_data", stock_code=stock_code)

    def get_main_contract(self, code_market: str, start_time: str = "", end_time: str = "") -> Any:
        return self._post_op(
            "/v1/data/meta",
            "main_contract",
            frame=True,
            code_market=code_market,
            start_time=start_time,
            end_time=end_time,
        )

    def get_sec_main_contract(
        self, code_market: str, start_time: str = "", end_time: str = ""
    ) -> Any:
        return self._post_op(
            "/v1/data/meta",
            "sec_main_contract",
            frame=True,
            code_market=code_market,
            start_time=start_time,
            end_time=end_time,
        )

    def get_period_list(self) -> list[Any]:
        return _as_list(self._post_op("/v1/data/meta", "period_list"))

    def get_markets(self) -> Any:
        return self._post_op("/v1/data/meta", "markets")

    def is_stock_type(self, stock: str, tag: str) -> bool:
        return bool(self._post_op("/v1/data/meta", "is_stock_type", stock=stock, tag=tag))

    # ======================== 历史数据下载 ========================

    def download_history_data(
        self,
        stock_code: str,
        period: Any,
        start_time: Any = "",
        end_time: Any = "",
        incrementally: bool | None = None,
    ) -> None:
        self._post_download(
            {
                "op": "history",
                "stock_code": stock_code,
                "period": period,
                "start_time": _serialize_time_arg(start_time),
                "end_time": _serialize_time_arg(end_time),
                "incrementally": incrementally,
            }
        )

    def download_history_data2(
        self,
        stock_list: str | Sequence[str],
        period: Any,
        start_time: Any = "",
        end_time: Any = "",
        callback: Callable[[dict[str, Any]], None] | None = None,
        incrementally: bool | None = None,
    ) -> dict[str, Any]:
        stocks = [stock_list] if isinstance(stock_list, str) else list(stock_list)
        base_body = {
            "op": "history2",
            "period": period,
            "start_time": _serialize_time_arg(start_time),
            "end_time": _serialize_time_arg(end_time),
            "incrementally": incrementally,
        }
        if not stocks:
            return _as_dict(self._post_download({**base_body, "stock_list": []}, frame=True))
        if callback is None:
            return self._chunked_dict(
                stocks,
                self._market_chunk_size,
                lambda batch: self._post_download({**base_body, "stock_list": batch}, frame=True),
            )

        merged: dict[str, Any] = {}
        total = len(stocks)
        for idx, code in enumerate(stocks, start=1):
            part = self._post_download({**base_body, "stock_list": [code]}, frame=True)
            if isinstance(part, dict):
                merged.update(part)
            _call_user_callback(
                callback,
                {"finished": idx, "total": total, "stockcode": code, "message": ""},
                "download_history_data2",
            )
        return merged

    def download_financial_data(
        self,
        stock_list: Sequence[str],
        table_list: Sequence[str] = (),
        start_time: Any = "",
        end_time: Any = "",
        incrementally: bool | None = None,
    ) -> None:
        base_body = {
            "op": "financial",
            "table_list": list(table_list),
            "start_time": _serialize_time_arg(start_time),
            "end_time": _serialize_time_arg(end_time),
            "incrementally": incrementally,
        }
        for batch in _chunks(list(stock_list), self._financial_chunk_size):
            self._post_download({**base_body, "stock_list": batch})

    def download_financial_data2(
        self,
        stock_list: Sequence[str],
        table_list: Sequence[str] = (),
        start_time: Any = "",
        end_time: Any = "",
        callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        stocks = list(stock_list)
        tables = list(table_list) or list(_DEFAULT_FINANCIAL_TABLES)
        base_body = {
            "op": "financial",
            "start_time": _serialize_time_arg(start_time),
            "end_time": _serialize_time_arg(end_time),
        }
        total = len(stocks) * len(tables)
        finished = 0
        for code in stocks:
            for table in tables:
                self._post_download({**base_body, "stock_list": [code], "table_list": [table]})
                finished += 1
                if callback is not None:
                    _call_user_callback(
                        callback,
                        {"finished": finished, "total": total},
                        "download_financial_data2",
                    )

    def download_sector_data(self) -> None:
        self._post_download({"op": "sector"})

    def download_index_weight(self) -> None:
        self._post_download({"op": "index_weight"})

    def download_holiday_data(self, incrementally: bool = True) -> Any:
        return self._post_download({"op": "holiday", "incrementally": bool(incrementally)})

    def download_cb_data(self) -> Any:
        return self._post_download({"op": "cb"})

    def download_etf_info(self) -> Any:
        return self._post_download({"op": "etf_info"})

    def download_his_st_data(self) -> Any:
        return self._post_download({"op": "his_st"})

    def download_history_contracts(self, incrementally: bool = True) -> Any:
        return self._post_download(
            {"op": "history_contracts", "incrementally": bool(incrementally)}
        )

    # ======================== 实时订阅与 SSE 回调 ========================

    def _ensure_data_sse(self) -> None:
        client = self._ensure_client()
        with self._lock:
            if self._cb_executor is None:
                self._cb_executor = ThreadPoolExecutor(
                    max_workers=1, thread_name_prefix="xtbridge-data-cb"
                )
            if self._resub_executor is None:
                self._resub_executor = ThreadPoolExecutor(
                    max_workers=1, thread_name_prefix="xtbridge-data-resub"
                )
            if self._sse is None:
                self._sse = _DataSseConsumer(
                    client,
                    self._client_id,
                    on_event=self._on_sse_quote,
                    on_hello=self._on_sse_hello,
                    read_timeout=self._sse_read_timeout,
                    reconnect_delays=self._reconnect_delays,
                )
            sse = self._sse
        sse.start(wait_hello_timeout=2.0)

    def _on_sse_hello(self, payload: dict[str, Any], is_reconnect: bool) -> None:
        new_boot_id = str(payload.get("boot_id", ""))
        trader_active = bool(payload.get("trader_active", False))
        with self._lock:
            same_boot = bool(new_boot_id and new_boot_id == self._registered_boot_id)
            if new_boot_id and not same_boot:
                old_boot_id = self._registered_boot_id
                self._registered_boot_id = new_boot_id
                if self._client is not None:
                    self._client.set_boot_id(new_boot_id)
                unregister_data_instance(old_boot_id)
                register_data_instance(new_boot_id, trader_active=trader_active)
            elif new_boot_id and trader_active:
                notify_data_trader_active(new_boot_id)
            resub_exec = self._resub_executor
            has_subs = bool(self._subs)

        if is_reconnect and has_subs and resub_exec is not None:
            with contextlib.suppress(RuntimeError):
                resub_exec.submit(self._resubscribe_all, same_boot=same_boot)

    def _resubscribe_all(self, *, same_boot: bool = False) -> None:
        with self._lock:
            subs = list(self._subs.values())
            client = self._client
            client_id = self._client_id
        if client is None or not subs:
            return
        for sub in subs:
            old_remote = sub.remote_sub_id
            try:
                resp = client.request_json(
                    "POST",
                    "/v1/data/subscribe",
                    json_body={
                        **sub.params,
                        "client_id": client_id,
                        "kind": sub.kind,
                        "need_callback": sub.callback is not None,
                    },
                    retry_on_disconnect=False,
                )
                data = resp.get("data") or {}
                new_remote = int(data.get("sub_id", -1))
                if new_remote <= 0:
                    continue
                with self._lock:
                    still_active = sub.client_seq in self._subs
                    if still_active:
                        self._remote_to_client.pop(old_remote, None)
                        sub.remote_sub_id = new_remote
                        self._remote_to_client[new_remote] = sub.client_seq
                if same_boot and old_remote > 0 and old_remote != new_remote:
                    _unsubscribe_quietly(client, client_id, old_remote)
                if not still_active:
                    _unsubscribe_quietly(client, client_id, new_remote)
            except Exception as exc:
                logger.warning("resubscribe client_seq=%s failed: %s", sub.client_seq, exc)

    def _on_sse_quote(self, remote_sub_id: int, data: dict[str, Any]) -> None:
        with self._lock:
            client_seq = self._remote_to_client.get(remote_sub_id)
            sub = self._subs.get(client_seq) if client_seq is not None else None
            executor = self._cb_executor
        if sub is None or sub.callback is None or executor is None:
            return
        with contextlib.suppress(RuntimeError):
            executor.submit(_call_user_callback, sub.callback, data, "xtdata subscribe")

    def _register_sub(
        self,
        *,
        kind: str,
        params: dict[str, Any],
        callback: Callable[[dict[str, Any]], None] | None,
    ) -> int:
        if callback is not None:
            self._ensure_data_sse()
        else:
            self._ensure_client()

        resp_data = self._post_json(
            "/v1/data/subscribe",
            {
                **params,
                "client_id": self._client_id,
                "kind": kind,
                "need_callback": callback is not None,
            },
            retry_on_disconnect=False,
        )
        remote_sub_id = int((resp_data or {}).get("sub_id", -1))
        if remote_sub_id <= 0:
            return remote_sub_id

        with self._lock:
            self._sub_seq += 1
            client_seq = self._sub_seq
            self._subs[client_seq] = _ClientSub(
                client_seq=client_seq,
                remote_sub_id=remote_sub_id,
                kind=kind,
                params=dict(params),
                callback=callback,
            )
            self._remote_to_client[remote_sub_id] = client_seq
        return client_seq

    def subscribe_quote(
        self,
        stock_code: str,
        period: Any = "1d",
        start_time: Any = "",
        end_time: Any = "",
        count: int = 0,
        callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> int:
        return self._register_sub(
            kind="quote",
            params={
                "stock_code": stock_code,
                "period": period,
                "start_time": _serialize_time_arg(start_time),
                "end_time": _serialize_time_arg(end_time),
                "count": int(count),
            },
            callback=callback,
        )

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
        return self._register_sub(
            kind="quote2",
            params={
                "stock_code": stock_code,
                "period": period,
                "start_time": _serialize_time_arg(start_time),
                "end_time": _serialize_time_arg(end_time),
                "count": int(count),
                "dividend_type": dividend_type,
            },
            callback=callback,
        )

    def subscribe_whole_quote(
        self,
        code_list: Iterable[str],
        callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> int:
        codes = list(code_list)
        if len(codes) > WHOLE_QUOTE_WARN_THRESHOLD or any("." not in str(c) for c in codes):
            msg = (
                f"远程 subscribe_whole_quote 订阅范围较大 (count={len(codes)}, "
                f"sample={codes[:3]})，全市场高频推送可能造成较高带宽与序列化压力，"
                "建议缩小标的列表或使用独立纯行情大 QMT 实例。"
            )
            logger.warning(msg)
            warnings.warn(msg, RuntimeWarning, stacklevel=2)
        return self._register_sub(
            kind="whole_quote",
            params={"code_list": codes},
            callback=callback,
        )

    def unsubscribe_quote(self, seq: int) -> None:
        with self._lock:
            sub = self._subs.pop(int(seq), None)
            if sub is not None:
                self._remote_to_client.pop(sub.remote_sub_id, None)
            sse = None
            if not self._subs:
                sse = self._sse
                self._sse = None
            client = self._client
            client_id = self._client_id

        try:
            if sub is not None and client is not None:
                client.request_json(
                    "POST",
                    "/v1/data/unsubscribe",
                    json_body={"client_id": client_id, "sub_id": sub.remote_sub_id},
                    retry_on_disconnect=True,
                )
        finally:
            if sse is not None:
                sse.stop()


# ======================== 纯本地工具函数（对齐原生 xtquant.xtdata） ========================


def datetime_to_timetag(dt_str: str, format: str = "%Y%m%d%H%M%S") -> float:
    fmt = "%Y%m%d" if len(dt_str) == 8 else format
    return time.mktime(time.strptime(dt_str, fmt)) * 1000


def timetagToDateTime(timetag: float | int, format: str) -> str | None:
    try:
        return time.strftime(format, time.localtime(timetag / 1000.0))
    except Exception:
        return None


timetag_to_datetime = timetagToDateTime


# ======================== 模块级默认门面（非 Windows xtdata） ========================

_DEFAULT = RemoteXtData(enable_hello_getter=lambda: enable_hello)

connect = _DEFAULT.connect
reconnect = _DEFAULT.reconnect
disconnect = _DEFAULT.disconnect
hello = _DEFAULT.hello
run = _DEFAULT.run

get_full_tick = _DEFAULT.get_full_tick
get_market_data_ex = _DEFAULT.get_market_data_ex
get_market_data = _DEFAULT.get_market_data
get_local_data = _DEFAULT.get_local_data
get_instrument_detail = _DEFAULT.get_instrument_detail
get_instrument_detail_list = _DEFAULT.get_instrument_detail_list
get_instrument_type = _DEFAULT.get_instrument_type
get_stock_type = _DEFAULT.get_instrument_type
get_stock_list_in_sector = _DEFAULT.get_stock_list_in_sector
get_sector_list = _DEFAULT.get_sector_list
get_trading_dates = _DEFAULT.get_trading_dates
get_trading_calendar = _DEFAULT.get_trading_calendar
get_holidays = _DEFAULT.get_holidays
get_market_last_trade_date = _DEFAULT.get_market_last_trade_date
get_divid_factors = _DEFAULT.get_divid_factors

get_financial_data = _DEFAULT.get_financial_data
get_index_weight = _DEFAULT.get_index_weight
get_etf_info = _DEFAULT.get_etf_info
get_cb_info = _DEFAULT.get_cb_info
get_ipo_info = _DEFAULT.get_ipo_info
get_his_st_data = _DEFAULT.get_his_st_data
get_main_contract = _DEFAULT.get_main_contract
get_sec_main_contract = _DEFAULT.get_sec_main_contract
get_period_list = _DEFAULT.get_period_list
get_markets = _DEFAULT.get_markets
is_stock_type = _DEFAULT.is_stock_type

download_history_data = _DEFAULT.download_history_data
supply_history_data = _DEFAULT.download_history_data
download_history_data2 = _DEFAULT.download_history_data2
download_financial_data = _DEFAULT.download_financial_data
download_financial_data2 = _DEFAULT.download_financial_data2
download_sector_data = _DEFAULT.download_sector_data
download_index_weight = _DEFAULT.download_index_weight
download_holiday_data = _DEFAULT.download_holiday_data
download_cb_data = _DEFAULT.download_cb_data
download_etf_info = _DEFAULT.download_etf_info
download_his_st_data = _DEFAULT.download_his_st_data
download_history_contracts = _DEFAULT.download_history_contracts

subscribe_quote = _DEFAULT.subscribe_quote
subscribe_quote2 = _DEFAULT.subscribe_quote2
subscribe_whole_quote = _DEFAULT.subscribe_whole_quote
unsubscribe_quote = _DEFAULT.unsubscribe_quote


def __getattr__(name: str) -> Any:
    if name in _UNSUPPORTED_LOCAL_APIS:

        def _unsupported(*args: Any, **kwargs: Any) -> Any:
            raise NotImplementedError(f"xtbridge 远程 xtdata 暂不支持接口 {name!r}")

        _unsupported.__name__ = name
        return _unsupported
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

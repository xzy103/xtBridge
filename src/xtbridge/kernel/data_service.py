"""大 QMT 内核侧异步 ``xtdata`` 行情服务（专属单工作线程 + 跨线程订阅合批队列）。

设计要点：
- 顶层零第三方依赖：仅在工作线程中懒加载大 QMT 内置 ``xtquant.xtdata``；
- 所有 ``xtquant.xtdata`` 查询、列式二进制编码（``XTB1``）、``gzip`` 压缩与下载均在
  单一 daemon 工作线程串行执行，避免阻塞大 QMT 共享主线程；
- 订阅回调（探针实测运行在后台 C++ 线程）仅向 ``SimpleQueue`` 投递原始载荷，
  由 ``KernelServer.poll()`` 主线程排空并按类型合批刷出至行情 SSE；
- 支持按 ``client_id`` 回收断连超时后的僵尸订阅，并在 ``close()`` 时清理本实例全部订阅。
"""

from __future__ import annotations

import contextlib
import datetime
import importlib
import json
import queue
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from ..codec import (
    FRAME_CONTENT_TYPE,
    encode_frame,
    maybe_gzip,
    sanitize_json_value,
)
from .audit import AuditLogger

DEFAULT_DATA_QUEUE_SIZE = 64
WHOLE_QUOTE_WARN_THRESHOLD = 200
SLOW_TASK_WARN_MS = 3000.0
_JSON_CONTENT_TYPE = "application/json; charset=utf-8"


@dataclass(frozen=True)
class DataTask:
    req_id: int
    action: str
    params: dict[str, Any]
    accept_gzip: bool = False


@dataclass(frozen=True)
class DataResult:
    req_id: int
    http_status: int
    content_type: str
    body: bytes
    gzipped: bool = False
    action: str = ""
    elapsed_ms: float = 0.0
    api_ms: float = 0.0
    encode_ms: float = 0.0


@dataclass(frozen=True)
class _QuotePush:
    client_id: str
    sub_id: int
    kind: str  # "quote" | "whole_quote"
    data: dict[str, Any]


@dataclass
class _SubRecord:
    sub_id: int
    client_id: str
    remote_seq: int
    kind: str


def _parse_time_arg(val: Any) -> Any:
    if isinstance(val, dict) and val.get("__dt__"):
        return datetime.datetime.fromisoformat(str(val["__dt__"]))
    return val


def _parse_period_arg(val: Any) -> Any:
    return tuple(val) if isinstance(val, list) else val


def _list_param(p: dict[str, Any], key: str) -> list[Any]:
    return list(p.get(key) or [])


def _time_range_str(p: dict[str, Any]) -> dict[str, str]:
    return {
        "start_time": str(p.get("start_time", "")),
        "end_time": str(p.get("end_time", "")),
    }


def _time_range_parsed(p: dict[str, Any]) -> dict[str, Any]:
    return {
        "start_time": _parse_time_arg(p.get("start_time", "")),
        "end_time": _parse_time_arg(p.get("end_time", "")),
    }


def _drain_queue[T](q: queue.Queue[T] | queue.SimpleQueue[T]) -> list[T]:
    items: list[T] = []
    while True:
        try:
            items.append(q.get_nowait())
        except queue.Empty:
            return items


def _market_query_kwargs(p: dict[str, Any]) -> dict[str, Any]:
    return {
        "field_list": _list_param(p, "field_list"),
        "stock_list": _list_param(p, "stock_list"),
        "period": _parse_period_arg(p.get("period", "1d")),
        **_time_range_parsed(p),
        "count": int(p.get("count", -1)),
        "dividend_type": str(p.get("dividend_type", "none")),
        "fill_data": bool(p.get("fill_data", True)),
    }


def _is_heavy_whole_quote(code_list: list[str]) -> bool:
    return len(code_list) > WHOLE_QUOTE_WARN_THRESHOLD or any(
        "." not in str(code) for code in code_list
    )


def _merge_quote_bars(existing: list[Any], incoming: list[Any]) -> list[Any]:
    if not existing:
        return list(incoming)
    merged = list(existing)
    for bar in incoming:
        if (
            merged
            and isinstance(merged[-1], dict)
            and isinstance(bar, dict)
            and "time" in merged[-1]
            and "time" in bar
            and merged[-1]["time"] == bar["time"]
        ):
            merged[-1] = bar
        else:
            merged.append(bar)
    return merged


class XtDataService:
    """封装大 QMT 内置 ``xtquant.xtdata`` 的单工作线程异步行情服务。"""

    def __init__(
        self,
        logger: AuditLogger,
        *,
        max_queue_size: int = DEFAULT_DATA_QUEUE_SIZE,
        xtdata_provider: Callable[[], Any] | None = None,
        now_fn: Callable[[], float] | None = None,
    ) -> None:
        self.logger = logger
        self._xtdata_provider = xtdata_provider
        self._now_fn = now_fn if now_fn is not None else time.time

        self._lock = threading.Lock()
        self._req_queue: queue.Queue[DataTask | None] = queue.Queue(maxsize=max(1, max_queue_size))
        self._done_queue: queue.SimpleQueue[DataResult] = queue.SimpleQueue()
        self._push_queue: queue.SimpleQueue[_QuotePush] = queue.SimpleQueue()

        self._worker: threading.Thread | None = None
        self._closed = False
        self._ready = False
        self._xtdata: Any = None

        self._sub_seq = 0
        self._subs_by_id: dict[int, _SubRecord] = {}
        self._client_subs: dict[str, set[int]] = {}
        self._cancelled_reqs: set[int] = set()

    @property
    def ready(self) -> bool:
        return self._ready

    @property
    def max_queue_size(self) -> int:
        return self._req_queue.maxsize

    @property
    def queue_depth(self) -> int:
        return self._req_queue.qsize()

    @property
    def subscription_count(self) -> int:
        with self._lock:
            return len(self._subs_by_id)

    def has_client_subscriptions(self, client_id: str) -> bool:
        with self._lock:
            return bool(self._client_subs.get(client_id))

    def _ensure_worker(self) -> bool:
        with self._lock:
            if self._closed:
                return False
            if self._worker is not None and self._worker.is_alive():
                return True
            self._worker = threading.Thread(
                target=self._worker_loop,
                name="xtbridge-xtdata-worker",
                daemon=True,
            )
            self._worker.start()
            return True

    def prewarm(self) -> None:
        """在后台工作线程预热加载 ``xtquant.xtdata``（供纯行情实例启动时调用，不阻塞主线程）。"""
        if not self._ensure_worker():
            return
        with contextlib.suppress(queue.Full):
            self._req_queue.put_nowait(DataTask(req_id=0, action="_prewarm", params={}))

    def submit(self, task: DataTask) -> bool:
        """向工作线程投递行情请求，队列满或已关闭时返回 ``False``。"""
        if not self._ensure_worker():
            return False
        try:
            self._req_queue.put_nowait(task)
            return True
        except queue.Full:
            return False

    def cancel(self, req_id: int) -> None:
        """标记已断连的排队请求取消，避免工作线程继续执行无效查询。"""
        if req_id <= 0:
            return
        with self._lock:
            self._cancelled_reqs.add(req_id)

    def cleanup_client(self, client_id: str) -> bool:
        """异步退订指定 ``client_id`` 名下所有活跃订阅（僵尸订阅回收）。

        返回 ``True`` 表示已完成判断或成功入队；队列满需延后重试时返回 ``False``。
        """
        if not client_id:
            return True
        with self._lock:
            if not self._client_subs.get(client_id) or self._closed:
                return True
        try:
            self._req_queue.put_nowait(
                DataTask(req_id=0, action="_cleanup_client", params={"client_id": client_id})
            )
            return True
        except queue.Full:
            self.logger.warning(f"xtdata queue full, deferring cleanup for client={client_id}")
            return False

    def drain_results(self) -> list[DataResult]:
        return _drain_queue(self._done_queue)

    def drain_pushes(self) -> list[tuple[str, int, str, dict[str, Any]]]:
        """排空订阅回调队列并按 ``(client_id, sub_id, kind)`` 合批。"""
        grouped: dict[tuple[str, int, str], dict[str, Any]] = {}
        for item in _drain_queue(self._push_queue):
            bucket = grouped.setdefault((item.client_id, item.sub_id, item.kind), {})
            if item.kind == "whole_quote":
                for code, tick in item.data.items():
                    bucket[str(code)] = tick
                continue
            for code, bars in item.data.items():
                code_s = str(code)
                if not isinstance(bars, list):
                    bucket[code_s] = bars
                    continue
                prev = bucket.get(code_s)
                bucket[code_s] = (
                    _merge_quote_bars(prev, bars) if isinstance(prev, list) else list(bars)
                )

        return [
            (cid, sub_id, kind, sanitize_json_value(data))
            for (cid, sub_id, kind), data in grouped.items()
        ]

    def close(self, timeout: float = 2.0) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            worker = self._worker
        _drain_queue(self._req_queue)
        if worker is not None and worker.is_alive():
            # 清空待办队列后投递哨兵，唤醒工作线程立即退出并清理全部订阅
            with contextlib.suppress(queue.Full):
                self._req_queue.put(None, timeout=0.5)
            if worker is not threading.current_thread():
                worker.join(timeout=timeout)

    # ======================== 工作线程主循环 ========================

    def _load_xtdata(self) -> Any:
        if self._xtdata is not None:
            return self._xtdata
        t0 = time.perf_counter()
        mod: Any = (
            self._xtdata_provider()
            if self._xtdata_provider is not None
            else importlib.import_module("xtquant.xtdata")
        )
        if hasattr(mod, "enable_hello"):
            mod.enable_hello = False
        if hasattr(mod, "connect"):
            mod.connect()
        self._xtdata = mod
        self._ready = True
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        self.logger.info(f"xtdata backend initialized in worker thread ({elapsed_ms}ms)")
        return mod

    def _consume_cancelled(self, req_id: int) -> bool:
        with self._lock:
            if req_id in self._cancelled_reqs:
                self._cancelled_reqs.discard(req_id)
                return True
            return False

    def _worker_loop(self) -> None:
        try:
            while True:
                task = self._req_queue.get()
                if task is None or self._closed:
                    break
                if task.action == "_prewarm":
                    try:
                        self._load_xtdata()
                    except Exception as exc:
                        self.logger.error(f"xtdata prewarm failed: {exc}")
                    continue
                if task.action == "_cleanup_client":
                    self._do_cleanup_client(str(task.params.get("client_id", "")))
                    continue
                if task.req_id > 0 and self._consume_cancelled(task.req_id):
                    self.logger.warning(
                        f"xtdata skipped cancelled queued task req_id={task.req_id} "
                        f"action={task.action}"
                    )
                    continue
                if self._closed:
                    break
                t0 = time.perf_counter()
                res = self._execute_task(task)
                elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
                if elapsed_ms >= SLOW_TASK_WARN_MS:
                    self.logger.warning(
                        f"slow xtdata task req_id={task.req_id} action={task.action} "
                        f"elapsed_ms={elapsed_ms} api_ms={res.api_ms} encode_ms={res.encode_ms}"
                    )
                if task.req_id > 0:
                    with self._lock:
                        self._cancelled_reqs.discard(task.req_id)
                    self._done_queue.put(replace(res, action=task.action, elapsed_ms=elapsed_ms))
        finally:
            self._cleanup_all_subs()

    def _unsubscribe_records(self, records: list[_SubRecord], *, label: str) -> None:
        mod = self._xtdata
        if mod is None or not records:
            return
        for rec in records:
            try:
                mod.unsubscribe_quote(rec.remote_seq)
            except Exception as exc:
                self.logger.warning(f"{label} unsubscribe_quote({rec.remote_seq}) error: {exc}")

    def _cleanup_all_subs(self) -> None:
        with self._lock:
            records = list(self._subs_by_id.values())
            self._subs_by_id.clear()
            self._client_subs.clear()
        self._unsubscribe_records(records, label="close")

    def _do_cleanup_client(self, client_id: str) -> None:
        with self._lock:
            sub_ids = list(self._client_subs.pop(client_id, set()))
            records = [
                rec for sid in sub_ids if (rec := self._subs_by_id.pop(sid, None)) is not None
            ]
        if not records or self._xtdata is None:
            return
        self._unsubscribe_records(records, label=f"reap client={client_id}")
        self.logger.info(f"reaped {len(records)} stale xtdata subscriptions for client={client_id}")

    def _json_ok(self, req_id: int, data: Any, *, accept_gzip: bool) -> DataResult:
        payload = {"ok": True, "data": sanitize_json_value(data), "ts": self._now_fn()}
        raw = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
        body, gzipped = maybe_gzip(raw, accept_gzip=accept_gzip)
        return DataResult(
            req_id=req_id,
            http_status=200,
            content_type=_JSON_CONTENT_TYPE,
            body=body,
            gzipped=gzipped,
        )

    def _json_err(self, req_id: int, code: str, msg: str, *, http_status: int = 200) -> DataResult:
        payload = {"ok": False, "code": code, "msg": msg, "ts": self._now_fn()}
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        return DataResult(
            req_id=req_id,
            http_status=http_status,
            content_type=_JSON_CONTENT_TYPE,
            body=raw,
            gzipped=False,
        )

    def _frame_ok(self, req_id: int, data: Any, *, api_ms: float = 0.0) -> DataResult:
        t0 = time.perf_counter()
        raw = encode_frame(data, compress=True)
        encode_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return DataResult(
            req_id=req_id,
            http_status=200,
            content_type=FRAME_CONTENT_TYPE,
            body=raw,
            gzipped=False,
            api_ms=api_ms,
            encode_ms=encode_ms,
        )

    def _execute_task(self, task: DataTask) -> DataResult:
        try:
            mod = self._load_xtdata()
        except Exception as exc:
            self.logger.error(f"xtdata backend load error: {exc}")
            return self._json_err(task.req_id, "XTDATA_UNAVAILABLE", str(exc))

        p = task.params
        try:
            match task.action:
                case "full_tick":
                    res = mod.get_full_tick(_list_param(p, "code_list"))
                case "market_ex":
                    t_api = time.perf_counter()
                    fn = mod.get_local_data if p.get("local_only") else mod.get_market_data_ex
                    res = fn(**_market_query_kwargs(p))
                    api_ms = round((time.perf_counter() - t_api) * 1000.0, 2)
                    return self._frame_ok(task.req_id, res, api_ms=api_ms)
                case "market":
                    return self._frame_ok(
                        task.req_id, mod.get_market_data(**_market_query_kwargs(p))
                    )
                case "instrument_detail":
                    iscomplete = bool(p.get("iscomplete", False))
                    if "stock_list" in p:
                        res = mod.get_instrument_detail_list(
                            _list_param(p, "stock_list"), iscomplete=iscomplete
                        )
                    else:
                        res = mod.get_instrument_detail(
                            str(p.get("stock_code", "")), iscomplete=iscomplete
                        )
                case "instrument_type":
                    res = mod.get_instrument_type(
                        str(p.get("stock_code", "")), variety_list=p.get("variety_list")
                    )
                case "sector_stocks":
                    res = mod.get_stock_list_in_sector(
                        str(p.get("sector_name", "")), real_timetag=p.get("real_timetag", -1)
                    )
                case "sector_list":
                    res = mod.get_sector_list()
                case "trading_dates":
                    return self._handle_trading_dates(task, mod)
                case "divid_factors":
                    res = mod.get_divid_factors(str(p.get("stock_code", "")), **_time_range_str(p))
                    return self._frame_ok(task.req_id, res)
                case "financial":
                    res = mod.get_financial_data(
                        stock_list=_list_param(p, "stock_list"),
                        table_list=_list_param(p, "table_list"),
                        **_time_range_str(p),
                        report_type=str(p.get("report_type", "report_time")),
                    )
                    return self._frame_ok(task.req_id, res)
                case "index_weight":
                    res = mod.get_index_weight(str(p.get("index_code", "")))
                case "meta":
                    return self._handle_meta(task, mod)
                case "download":
                    return self._handle_download(task, mod)
                case "subscribe":
                    return self._handle_subscribe(task, mod)
                case "unsubscribe":
                    return self._handle_unsubscribe(task, mod)
                case _:
                    return self._json_err(
                        task.req_id, "INVALID_PARAM", f"unknown data action: {task.action}"
                    )
            return self._json_ok(task.req_id, res, accept_gzip=task.accept_gzip)
        except Exception as exc:
            self.logger.error(f"xtdata action={task.action} error: {exc}")
            return self._json_err(task.req_id, "XTDATA_API_ERROR", str(exc))

    def _handle_trading_dates(self, task: DataTask, mod: Any) -> DataResult:
        p = task.params
        op = str(p.get("op", "trading_dates"))
        market = str(p.get("market", ""))
        match op:
            case "trading_dates":
                res = mod.get_trading_dates(
                    market, **_time_range_str(p), count=int(p.get("count", -1))
                )
            case "trading_calendar":
                res = mod.get_trading_calendar(market, **_time_range_str(p))
            case "holidays":
                res = mod.get_holidays()
            case "last_trade_date":
                res = mod.get_market_last_trade_date(market)
            case _:
                return self._json_err(
                    task.req_id, "INVALID_PARAM", f"unknown trading_dates op: {op}"
                )
        return self._json_ok(task.req_id, res, accept_gzip=task.accept_gzip)

    def _handle_meta(self, task: DataTask, mod: Any) -> DataResult:
        p = task.params
        op = str(p.get("op", ""))
        match op:
            case "main_contract" | "sec_main_contract":
                fn = mod.get_main_contract if op == "main_contract" else mod.get_sec_main_contract
                res = fn(str(p.get("code_market", "")), **_time_range_str(p))
                return self._frame_ok(task.req_id, res)
            case "etf_info":
                res = mod.get_etf_info()
            case "cb_info":
                res = mod.get_cb_info(str(p.get("stockcode", "")))
            case "ipo_info":
                res = mod.get_ipo_info(**_time_range_str(p))
            case "his_st_data":
                res = mod.get_his_st_data(str(p.get("stock_code", "")))
            case "period_list":
                res = mod.get_period_list()
            case "markets":
                res = mod.get_markets()
            case "is_stock_type":
                res = mod.is_stock_type(str(p.get("stock", "")), str(p.get("tag", "")))
            case _:
                return self._json_err(task.req_id, "INVALID_PARAM", f"unknown meta op: {op}")
        return self._json_ok(task.req_id, res, accept_gzip=task.accept_gzip)

    def _handle_download(self, task: DataTask, mod: Any) -> DataResult:
        p = task.params
        op = str(p.get("op", "history"))
        match op:
            case "history":
                res = mod.download_history_data(
                    str(p.get("stock_code", "")),
                    _parse_period_arg(p.get("period", "1d")),
                    **_time_range_parsed(p),
                    incrementally=p.get("incrementally"),
                )
            case "history2":
                res = mod.download_history_data2(
                    _list_param(p, "stock_list"),
                    _parse_period_arg(p.get("period", "1d")),
                    **_time_range_parsed(p),
                    callback=None,
                    incrementally=p.get("incrementally"),
                )
                return self._frame_ok(task.req_id, res)
            case "financial":
                res = mod.download_financial_data(
                    _list_param(p, "stock_list"),
                    table_list=_list_param(p, "table_list"),
                    **_time_range_parsed(p),
                    incrementally=p.get("incrementally"),
                )
            case "sector":
                res = mod.download_sector_data()
            case "index_weight":
                res = mod.download_index_weight()
            case "holiday":
                res = mod.download_holiday_data(incrementally=bool(p.get("incrementally", True)))
            case "cb":
                res = mod.download_cb_data()
            case "etf_info":
                res = mod.download_etf_info()
            case "his_st":
                res = mod.download_his_st_data()
            case "history_contracts":
                res = mod.download_history_contracts(
                    incrementally=bool(p.get("incrementally", True))
                )
            case _:
                return self._json_err(task.req_id, "INVALID_PARAM", f"unknown download op: {op}")
        return self._json_ok(task.req_id, res, accept_gzip=task.accept_gzip)

    def _handle_subscribe(self, task: DataTask, mod: Any) -> DataResult:
        p = task.params
        client_id = str(p.get("client_id", "")).strip()
        if not client_id:
            return self._json_err(task.req_id, "INVALID_PARAM", "client_id is required")
        kind = str(p.get("kind", "quote"))
        if kind not in ("whole_quote", "quote", "quote2"):
            return self._json_err(task.req_id, "INVALID_PARAM", f"unknown subscribe kind: {kind}")

        with self._lock:
            self._sub_seq += 1
            sub_id = self._sub_seq

        push_kind = "whole_quote" if kind == "whole_quote" else "quote"

        def _cb(datas: Any) -> None:
            if isinstance(datas, dict) and datas:
                self._push_queue.put(
                    _QuotePush(client_id=client_id, sub_id=sub_id, kind=push_kind, data=datas)
                )

        cb_arg = _cb if bool(p.get("need_callback", True)) else None
        if kind == "whole_quote":
            code_list = _list_param(p, "code_list")
            if _is_heavy_whole_quote(code_list):
                self.logger.warning(
                    f"subscribe_whole_quote heavy payload detected (count={len(code_list)}, "
                    f"sample={code_list[:3]}); consider narrowing stock list or using a dedicated "
                    "xtdata strategy instance."
                )
            remote_seq = int(mod.subscribe_whole_quote(code_list, callback=cb_arg))
        else:
            kwargs: dict[str, Any] = {
                "period": _parse_period_arg(p.get("period", "1d")),
                **_time_range_parsed(p),
                "count": int(p.get("count", 0)),
                "callback": cb_arg,
            }
            if kind == "quote2":
                kwargs["dividend_type"] = p.get("dividend_type")
                fn = mod.subscribe_quote2
            else:
                fn = mod.subscribe_quote
            remote_seq = int(fn(str(p.get("stock_code", "")), **kwargs))

        if remote_seq <= 0:
            return self._json_ok(task.req_id, {"sub_id": remote_seq}, accept_gzip=task.accept_gzip)

        rec = _SubRecord(sub_id=sub_id, client_id=client_id, remote_seq=remote_seq, kind=push_kind)
        with self._lock:
            self._subs_by_id[sub_id] = rec
            self._client_subs.setdefault(client_id, set()).add(sub_id)
        return self._json_ok(task.req_id, {"sub_id": sub_id}, accept_gzip=task.accept_gzip)

    def _handle_unsubscribe(self, task: DataTask, mod: Any) -> DataResult:
        p = task.params
        client_id = str(p.get("client_id", "")).strip()
        try:
            sub_id = int(p.get("sub_id", 0))
        except (TypeError, ValueError):
            return self._json_err(task.req_id, "INVALID_PARAM", "invalid sub_id")

        with self._lock:
            rec = self._subs_by_id.get(sub_id)
            if rec is None or (client_id and rec.client_id != client_id):
                return self._json_ok(task.req_id, {"unsubscribed": False}, accept_gzip=False)
            self._subs_by_id.pop(sub_id, None)
            if (cset := self._client_subs.get(rec.client_id)) is not None:
                cset.discard(sub_id)
                if not cset:
                    self._client_subs.pop(rec.client_id, None)

        mod.unsubscribe_quote(rec.remote_seq)
        return self._json_ok(task.req_id, {"unsubscribed": True}, accept_gzip=False)

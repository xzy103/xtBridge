"""大 QMT 原生策略（ContextInfo）热重载与远程编码子包。

同时提供：
1. 外部编码与热重载 Python API（``connect`` / ``NativeClient`` / ``NativeWatcher`` / ``push``）
2. 编辑器智能补全所需的 ``ContextInfo`` 与大 QMT 全局内置函数声明（免 ``TYPE_CHECKING`` 导入）
"""

from __future__ import annotations

import contextlib
import os
from typing import Any

from .client import (
    DEFAULT_NATIVE_PORT,
    DeployResult,
    EvalResult,
    NativeClient,
    NativeConfig,
    NativeLogEvent,
    NativeLogStream,
    collect_source_bundle,
    connect,
    resolve_native_config,
)
from .stubs import (
    CAccountDetail,
    CDealDetail,
    ContextInfo,
    COrderDetail,
    CPositionDetail,
    algo_passorder,
    buy_close_tdayfirst,
    buy_close_ydayfirst,
    buy_open,
    can_cancel_order,
    cancel,
    cancel_task,
    download_history_data,
    get_etf_info,
    get_etf_iopv,
    get_industry_name_of_stock,
    get_ipo_data,
    get_last_order_id,
    get_new_purchase_limit,
    get_sector_list,
    get_st_status,
    get_stock_list_in_sector,
    get_trade_detail_data,
    margincash_close,
    margincash_open,
    marginsec_close,
    marginsec_open,
    order,
    order_lots,
    order_percent,
    order_shares,
    order_target_percent,
    order_target_value,
    order_value,
    passorder,
    query_credit_account,
    sell_close_tdayfirst,
    sell_close_ydayfirst,
    sell_open,
    smart_algo_passorder,
    timetag_to_datetime,
)
from .watcher import NativeWatcher, format_log_event


def push(
    target: str | os.PathLike[str],
    *,
    entry: str = "",
    mode: str = "hot",
    run_init: bool | None = None,
    ip: str | None = None,
    port: int | None = None,
    token: str | None = None,
) -> DeployResult:
    """一次性推送本地单文件或目录到大 QMT 原生热重载内核。"""
    with contextlib.closing(connect(ip=ip, port=port, token=token)) as client:
        return client.push(target, entry=entry, mode=mode, run_init=run_init)


def eval_code(
    code: str,
    *,
    filename: str = "<native-eval>",
    ip: str | None = None,
    port: int | None = None,
    token: str | None = None,
) -> EvalResult:
    """一次性在大 QMT 当前策略上下文中求值代码片段。"""
    with contextlib.closing(connect(ip=ip, port=port, token=token)) as client:
        return client.eval(code, filename=filename)


def watch(
    target: str | os.PathLike[str],
    *,
    entry: str = "",
    mode: str = "hot",
    poll_interval: float = 0.25,
    debounce: float = 0.2,
    enable_logs: bool = True,
    ip: str | None = None,
    port: int | None = None,
    token: str | None = None,
    **kwargs: Any,
) -> int:
    """启动本地文件监听与自动热重载循环。"""
    with contextlib.closing(connect(ip=ip, port=port, token=token)) as client:
        watcher = NativeWatcher(
            client,
            target,
            entry=entry,
            mode=mode,
            poll_interval=poll_interval,
            debounce=debounce,
            enable_logs=enable_logs,
            **kwargs,
        )
        return watcher.run()


__all__ = [
    "DEFAULT_NATIVE_PORT",
    "CAccountDetail",
    "CDealDetail",
    "COrderDetail",
    "CPositionDetail",
    "ContextInfo",
    "DeployResult",
    "EvalResult",
    "NativeClient",
    "NativeConfig",
    "NativeLogEvent",
    "NativeLogStream",
    "NativeWatcher",
    "algo_passorder",
    "buy_close_tdayfirst",
    "buy_close_ydayfirst",
    "buy_open",
    "can_cancel_order",
    "cancel",
    "cancel_task",
    "collect_source_bundle",
    "connect",
    "download_history_data",
    "eval_code",
    "format_log_event",
    "get_etf_info",
    "get_etf_iopv",
    "get_industry_name_of_stock",
    "get_ipo_data",
    "get_last_order_id",
    "get_new_purchase_limit",
    "get_sector_list",
    "get_st_status",
    "get_stock_list_in_sector",
    "get_trade_detail_data",
    "margincash_close",
    "margincash_open",
    "marginsec_close",
    "marginsec_open",
    "order",
    "order_lots",
    "order_percent",
    "order_shares",
    "order_target_percent",
    "order_target_value",
    "order_value",
    "passorder",
    "push",
    "query_credit_account",
    "resolve_native_config",
    "sell_close_tdayfirst",
    "sell_close_ydayfirst",
    "sell_open",
    "smart_algo_passorder",
    "timetag_to_datetime",
    "watch",
]

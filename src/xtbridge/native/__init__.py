"""大 QMT 原生策略（ContextInfo）热重载、回测 Pull 与远程调试入口。

推荐用法：在策略脚本顶部调用 ``native.run(...)``，下方完全按大 QMT 原生方式编写。
在外部编辑器（如 VS Code）直接运行该脚本即可自动读取自身源码推送至大 QMT 执行、
启动回测 Pull 服务或开启远程调试；当代码被加载到大 QMT 进程内执行时，``native.run()``
自动为空操作，零侵入运行下方全部原生策略代码。
"""

from __future__ import annotations

import contextlib
import inspect
import os
import pathlib
import sys
import time
from collections.abc import Sequence
from typing import Any, Literal

from ..client import BridgeError as _BridgeError
from ._client import DEFAULT_PULL_PORT as _DEFAULT_PULL_PORT
from ._client import NativeClient as _NativeClient
from ._client import resolve_native_config as _resolve_native_config
from ._debug_client import RemotePdbClient as _RemotePdbClient
from ._debug_client import format_dap_launch_hint as _format_dap_launch_hint
from ._pull_server import NativePullServer as _NativePullServer
from ._watcher import NativeWatcher as _NativeWatcher
from ._watcher import format_log_event as _format_log_event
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
    snapshot,
    timetag_to_datetime,
)


def _resolve_debug_mode(debug: bool | Literal["pdb", "dap"] | None) -> str:
    if debug is False:
        return ""
    if debug is True:
        return "pdb"
    if isinstance(debug, str):
        cleaned = debug.strip().lower()
        if cleaned in ("", "0", "false", "off", "none"):
            return ""
        if cleaned in ("pdb", "dap"):
            return cleaned
        raise ValueError(f"debug 仅支持 True / False / 'pdb' / 'dap'，收到: {debug!r}")
    env_val = os.environ.get("XTBRIDGE_NATIVE_DEBUG", "").strip().lower()
    if env_val in ("1", "true", "yes", "pdb"):
        return "pdb"
    if env_val == "dap":
        return "dap"
    return ""


def _resolve_target_and_entry(
    script_path: pathlib.Path,
    project_dir: str | os.PathLike[str] | bool | None,
) -> tuple[pathlib.Path, str]:
    if not project_dir:
        return script_path, ""
    if project_dir is True:
        root = script_path.parent
    else:
        raw = pathlib.Path(project_dir).expanduser()
        root = (script_path.parent / raw).resolve() if not raw.is_absolute() else raw.resolve()
    try:
        rel_entry = str(script_path.relative_to(root))
    except ValueError:
        rel_entry = ""
    return root, rel_entry


def _parse_breakpoints(
    breakpoints: Sequence[int | str] | None,
    script_path: pathlib.Path,
    root_dir: pathlib.Path,
) -> list[dict[str, Any]]:
    if not breakpoints:
        return []
    result: list[dict[str, Any]] = []
    for item in breakpoints:
        if isinstance(item, int) and not isinstance(item, bool):
            result.append({"file": str(script_path), "line": item})
            continue
        text = str(item).strip()
        if not text:
            continue
        if text.isdigit():
            result.append({"file": str(script_path), "line": int(text)})
            continue
        file_part, sep, line_part = text.rpartition(":")
        if not sep or not line_part.strip().isdigit():
            raise ValueError(f"断点格式应为行号或 '文件:行号'，收到: {item!r}")
        fp = file_part.strip()
        candidate = pathlib.Path(fp)
        if not candidate.is_absolute():
            in_root = (root_dir / candidate).resolve()
            if in_root.is_file():
                fp = str(in_root)
        result.append({"file": fp, "line": int(line_part.strip())})
    return result


def _run_backtest_pull(
    target: pathlib.Path,
    *,
    entry: str,
    ip: str | None,
    port: int | None,
    token: str | None,
) -> int:
    host = (ip or "").strip() or "127.0.0.1"
    cfg = _resolve_native_config(
        ip=host,
        port=port,
        token=token,
        default_port=_DEFAULT_PULL_PORT,
    )
    server = _NativePullServer(
        target,
        entry=entry,
        host=cfg.ip,
        port=cfg.port,
        token=cfg.token,
    )
    return server.serve_forever()


def _run_push_with_optional_debug(
    target: pathlib.Path,
    *,
    entry: str,
    script_path: pathlib.Path,
    ip: str | None,
    port: int | None,
    token: str | None,
    watch: bool,
    reinit: bool,
    debug_mode: str,
    debug_port: int,
    debug_timeout: float,
    breakpoints: Sequence[int | str] | None,
    logs: bool,
    reset_on_exit: bool,
) -> int:
    mode = "reinit" if reinit else "hot"
    root_dir = target if target.is_dir() else script_path.parent
    bp_specs = _parse_breakpoints(breakpoints, script_path, root_dir)

    with contextlib.closing(_NativeClient(ip=ip, port=port, token=token)) as client:
        client.ping()

        if not debug_mode:
            try:
                if watch:
                    watcher = _NativeWatcher(
                        client,
                        target,
                        entry=entry,
                        mode=mode,
                        enable_logs=logs,
                    )
                    return watcher.run()

                res = client.push(target, entry=entry, mode=mode)
                print(
                    f"[xtbridge.native] 已推送 gen={res.generation} entry={res.entry} "
                    f"files={len(res.files)} hash={res.code_hash} "
                    f"hooks={','.join(res.hooks_called) or '-'} ({res.elapsed_ms}ms)"
                )
                for line in res.output:
                    print(f"  {line}")
                if res.hook_error:
                    print(f"[xtbridge.native] 钩子执行异常:\n{res.hook_error}", file=sys.stderr)
                    return 1
                return 0
            finally:
                if reset_on_exit:
                    with contextlib.suppress(Exception):
                        client.reset()

        # 开启远程调试：先推送最新策略，再按会话启动 RemotePdb 或 DAP
        res = client.push(target, entry=entry, mode=mode)
        print(
            f"[xtbridge.native] 已推送 gen={res.generation} entry={res.entry} "
            f"hash={res.code_hash} ({res.elapsed_ms}ms)"
        )
        eff_dbg_port = debug_port if debug_port > 0 else (5678 if debug_mode == "dap" else 0)
        dbg_info = client.start_debug(
            mode=debug_mode,
            breakpoints=bp_specs,
            timeout=debug_timeout,
            port=eff_dbg_port,
        )
        if warning := dbg_info.get("warning"):
            print(f"[xtbridge.native] WARNING: {warning}")

        log_stream = None
        try:
            if debug_mode == "pdb":
                if logs:
                    log_stream = client.start_log_stream(lambda ev: print(_format_log_event(ev)))
                    log_stream.wait_connected(timeout=1.5)
                print(
                    f"[xtbridge.native] RemotePdb 已就绪 -> {client.config.ip}:{dbg_info['port']} "
                    f"(断点超时自动恢复: {dbg_info['timeout']}s，输入 c 继续，:q 断开)"
                )
                pdb_client = _RemotePdbClient(
                    client.config.ip,
                    int(dbg_info["port"]),
                    str(dbg_info["token"]),
                )
                return pdb_client.interact()

            # DAP 模式：打印 VS Code launch.json Attach 指引并保持热重载监听/日志流
            print(
                f"[xtbridge.native] DAP 调试服务已就绪 -> {client.config.ip}:{dbg_info['port']} "
                f"(断点超时自动恢复: {dbg_info['timeout']}s)"
            )
            print("请在 VS Code .vscode/launch.json 中添加以下配置并点击 Attach：")
            print(_format_dap_launch_hint(client.config.ip, int(dbg_info["port"])))
            if watch:
                watcher = _NativeWatcher(
                    client,
                    target,
                    entry=entry,
                    mode=mode,
                    enable_logs=logs,
                )
                return watcher.run(initial_push=False)
            if logs:
                log_stream = client.start_log_stream(lambda ev: print(_format_log_event(ev)))
                log_stream.wait_connected(timeout=1.5)
            print("[xtbridge.native] 等待 VS Code DAP 调试连接（Ctrl+C 停止）...")
            try:
                while True:
                    time.sleep(0.5)
            except KeyboardInterrupt:
                print("\n[xtbridge.native] 已退出调试会话。")
            return 0
        finally:
            if log_stream is not None:
                log_stream.stop()
            with contextlib.suppress(Exception):
                client.stop_debug()
            if reset_on_exit:
                with contextlib.suppress(Exception):
                    client.reset()


def run(
    *,
    ip: str | None = None,
    port: int | None = None,
    token: str | None = None,
    watch: bool = True,
    reinit: bool = False,
    project_dir: str | os.PathLike[str] | bool | None = None,
    backtest: bool = False,
    debug: bool | Literal["pdb", "dap"] | None = None,
    debug_port: int = 0,
    debug_timeout: float = 60.0,
    breakpoints: Sequence[int | str] | None = None,
    logs: bool = True,
    reset_on_exit: bool = False,
) -> None:
    """在策略脚本顶部调用，直接运行当前脚本即可推送到大 QMT 执行、回测或远程调试。

    当同一脚本被加载到大 QMT 进程内执行时，本函数自动为空操作，继续执行下方的原生策略代码。
    """
    frame = inspect.currentframe()
    caller = frame.f_back if frame is not None else None
    try:
        if caller is None:
            raise RuntimeError("native.run() 无法定位调用脚本")
        caller_globals = caller.f_globals
        # 若被其他脚本以普通模块导入（非直接运行），直接跳过
        if caller_globals.get("__name__") != "__main__":
            return
        raw_file = caller_globals.get("__file__")
        if not isinstance(raw_file, str) or not raw_file.strip():
            raise RuntimeError("native.run() 需在 .py 策略脚本文件中直接运行")
        script_path = pathlib.Path(raw_file).expanduser().resolve()
    finally:
        del frame
        del caller

    target, entry = _resolve_target_and_entry(script_path, project_dir)
    try:
        if backtest:
            rc = _run_backtest_pull(
                target,
                entry=entry,
                ip=ip,
                port=port,
                token=token,
            )
        else:
            debug_mode = _resolve_debug_mode(debug)
            rc = _run_push_with_optional_debug(
                target,
                entry=entry,
                script_path=script_path,
                ip=ip,
                port=port,
                token=token,
                watch=watch,
                reinit=reinit,
                debug_mode=debug_mode,
                debug_port=debug_port,
                debug_timeout=debug_timeout,
                breakpoints=breakpoints,
                logs=logs,
                reset_on_exit=reset_on_exit,
            )
    except (_BridgeError, FileNotFoundError, ValueError, RuntimeError) as exc:
        print(f"[xtbridge.native] ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1) from None
    raise SystemExit(rc)


__all__ = [
    "CAccountDetail",
    "CDealDetail",
    "COrderDetail",
    "CPositionDetail",
    "ContextInfo",
    "algo_passorder",
    "buy_close_tdayfirst",
    "buy_close_ydayfirst",
    "buy_open",
    "can_cancel_order",
    "cancel",
    "cancel_task",
    "download_history_data",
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
    "query_credit_account",
    "run",
    "sell_close_tdayfirst",
    "sell_close_ydayfirst",
    "sell_open",
    "smart_algo_passorder",
    "snapshot",
    "timetag_to_datetime",
]

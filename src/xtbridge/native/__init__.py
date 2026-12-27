"""大 QMT 原生策略（ContextInfo）热重载、回测 Pull 与远程调试入口。

推荐用法：在策略脚本顶部调用 ``native.run(...)``，下方完全按大 QMT 原生方式编写。
在外部编辑器（如 VS Code）直接运行该脚本即可自动读取自身源码推送至大 QMT 执行、
启动回测 Pull 服务或开启远程调试；当代码被加载到大 QMT 进程内执行时，``native.run()``
自动为空操作，零侵入运行下方全部原生策略代码。
"""

from __future__ import annotations

import contextlib
import inspect
import math
import os
import pathlib
import sys
import threading
import time
from typing import Any, Literal, Protocol

from ..client import BridgeError as _BridgeError
from ._client import DEFAULT_DEPLOY_TIMEOUT as _DEFAULT_DEPLOY_TIMEOUT
from ._client import DEFAULT_PULL_PORT as _DEFAULT_PULL_PORT
from ._client import DeployResult as _DeployResult
from ._client import NativeClient as _NativeClient
from ._client import NativeLogEvent as _NativeLogEvent
from ._client import collect_source_bundle as _collect_source_bundle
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

_DEFAULT_DAP_PORT = 5678
_DEFAULT_DEBUG_TIMEOUT = 60.0

type DebugMode = Literal["off", "on", "vscode"]

_DEBUG_MODE_MAP: dict[str, str] = {
    "off": "",
    "on": "pdb",
    "vscode": "dap",
}


def _resolve_debug_mode(debug: Any) -> str:
    if isinstance(debug, str):
        mapped = _DEBUG_MODE_MAP.get(debug.strip().lower())
        if mapped is not None:
            return mapped
    raise ValueError(f"debug 仅支持 'off' / 'on' / 'vscode'，收到: {debug!r}")


def _resolve_debug_timeout(debug_timeout: Any) -> float:
    if isinstance(debug_timeout, bool) or not isinstance(debug_timeout, int | float):
        raise ValueError(f"debug_timeout 必须为正数秒数，收到: {debug_timeout!r}")
    val = float(debug_timeout)
    if not math.isfinite(val) or val <= 0:
        raise ValueError(f"debug_timeout 必须大于 0，收到: {debug_timeout!r}")
    return val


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


class _DebugStarter(Protocol):
    def start_debug(self, *, mode: str, timeout: float, port: int) -> dict[str, Any]: ...


def _start_debug_session(
    client: _DebugStarter,
    *,
    debug_mode: str,
    timeout: float = _DEFAULT_DEBUG_TIMEOUT,
) -> dict[str, Any]:
    if debug_mode != "dap":
        return client.start_debug(mode=debug_mode, timeout=timeout, port=0)
    try:
        return client.start_debug(mode=debug_mode, timeout=timeout, port=_DEFAULT_DAP_PORT)
    except _BridgeError as exc:
        if exc.code != "NATIVE_DEBUG_ERROR":
            raise
        return client.start_debug(mode=debug_mode, timeout=timeout, port=0)


def _run_backtest_pull(
    target: pathlib.Path,
    *,
    entry: str,
    ip: str | None,
    port: int | None,
    token: str | None,
) -> int:
    # 回测 Pull 服务默认仅监听本机回环，不继承可能指向远端内核的 XTBRIDGE_IP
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


def _print_deploy_result(res: _DeployResult, *, include_hooks: bool = False) -> bool:
    hooks_part = f" hooks={','.join(res.hooks_called) or '-'}" if include_hooks else ""
    files_part = f" files={len(res.files)}" if include_hooks else ""
    print(
        f"[xtbridge.native] 已推送 gen={res.generation} entry={res.entry}"
        f"{files_part} hash={res.code_hash}{hooks_part} ({res.elapsed_ms}ms)"
    )
    for line in res.output:
        print(f"  {line}")
    if res.hook_error:
        print(f"[xtbridge.native] 钩子执行异常:\n{res.hook_error}", file=sys.stderr)
        return False
    return True


def _run_push_no_debug(
    client: Any,
    target: pathlib.Path,
    *,
    entry: str,
    mode: str,
    watch: bool,
    reset_on_exit: bool,
) -> int:
    try:
        if watch:
            watcher = _NativeWatcher(client, target, entry=entry, mode=mode)
            return watcher.run()
        res = client.push(target, entry=entry, mode=mode)
        return 0 if _print_deploy_result(res, include_hooks=True) else 1
    finally:
        if reset_on_exit:
            with contextlib.suppress(Exception):
                client.reset()


def _run_pdb_debug(
    client: Any,
    dbg_info: dict[str, Any],
    files: dict[str, dict[str, str]],
    *,
    entry_mod: str,
    mode: str,
    ip: str | None,
    port: int | None,
    token: str | None,
    client_timeout: float,
) -> int:
    pdb_client = _RemotePdbClient(
        client.config.ip,
        int(dbg_info["port"]),
        str(dbg_info["token"]),
    )
    pdb_client.connect()

    def _on_pdb_log(ev: _NativeLogEvent) -> None:
        if not pdb_client.in_prompt:
            print(_format_log_event(ev))

    log_stream = client.start_log_stream(_on_pdb_log)
    log_stream.wait_connected(timeout=1.5)
    print(
        f"[xtbridge.native] RemotePdb 已就绪 -> {client.config.ip}:{dbg_info['port']} "
        f"(断点超时自动恢复: {dbg_info['timeout']}s，输入 c 继续，:q 断开)"
    )

    def _push_async() -> None:
        with contextlib.closing(
            _NativeClient(ip=ip, port=port, token=token, timeout=client_timeout)
        ) as push_client:
            try:
                res = push_client.push_bundle(files, entry=entry_mod, mode=mode)
            except (_BridgeError, OSError, ValueError) as exc:
                print(f"[xtbridge.native] 推送失败: {exc}", file=sys.stderr)
                return
            _print_deploy_result(res)

    push_thread = threading.Thread(
        target=_push_async,
        name="xtbridge-native-debug-push",
        daemon=True,
    )
    push_thread.start()
    try:
        return pdb_client.interact()
    finally:
        log_stream.stop()
        with contextlib.suppress(Exception):
            client.stop_debug()
        if push_thread.is_alive():
            push_thread.join(timeout=2.0)


def _run_dap_debug(
    client: Any,
    dbg_info: dict[str, Any],
    files: dict[str, dict[str, str]],
    target: pathlib.Path,
    *,
    entry: str,
    entry_mod: str,
    mode: str,
    watch: bool,
) -> int:
    print(
        f"[xtbridge.native] DAP 调试服务已就绪 -> {client.config.ip}:{dbg_info['port']} "
        f"(断点超时自动恢复: {dbg_info['timeout']}s)"
    )
    print("请在 VS Code .vscode/launch.json 中添加以下配置并点击 Attach：")
    print(_format_dap_launch_hint(client.config.ip, int(dbg_info["port"])))
    res = client.push_bundle(files, entry=entry_mod, mode=mode)
    _print_deploy_result(res)

    log_stream = None
    try:
        if watch:
            watcher = _NativeWatcher(client, target, entry=entry, mode=mode)
            return watcher.run(initial_push=False)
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


def _run_push_with_optional_debug(
    target: pathlib.Path,
    *,
    entry: str,
    ip: str | None,
    port: int | None,
    token: str | None,
    watch: bool,
    reinit: bool,
    debug_mode: str,
    debug_timeout: float,
    reset_on_exit: bool,
) -> int:
    mode = "reinit" if reinit else "hot"
    client_kwargs: dict[str, Any] = {"ip": ip, "port": port, "token": token}
    client_timeout = max(_DEFAULT_DEPLOY_TIMEOUT, debug_timeout + 15.0)
    if debug_mode:
        client_kwargs["timeout"] = client_timeout

    with contextlib.closing(_NativeClient(**client_kwargs)) as client:
        client.ping()
        if not debug_mode:
            return _run_push_no_debug(
                client,
                target,
                entry=entry,
                mode=mode,
                watch=watch,
                reset_on_exit=reset_on_exit,
            )

        # 开启远程调试：先本地打包并预检语法，再启动调试会话并推送策略（支持调试 init/after_init）
        files, entry_mod = _collect_source_bundle(target, entry=entry)
        for item in files.values():
            compile(item["code"], item["path"], "exec")

        dbg_info = _start_debug_session(client, debug_mode=debug_mode, timeout=debug_timeout)
        if warning := dbg_info.get("warning"):
            for warn_line in str(warning).splitlines():
                print(f"[xtbridge.native] WARNING: {warn_line}")

        try:
            if debug_mode == "pdb":
                return _run_pdb_debug(
                    client,
                    dbg_info,
                    files,
                    entry_mod=entry_mod,
                    mode=mode,
                    ip=ip,
                    port=port,
                    token=token,
                    client_timeout=client_timeout,
                )
            return _run_dap_debug(
                client,
                dbg_info,
                files,
                target,
                entry=entry,
                entry_mod=entry_mod,
                mode=mode,
                watch=watch,
            )
        finally:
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
    debug: DebugMode = "off",
    debug_timeout: float = 60,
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
            eff_debug_timeout = _resolve_debug_timeout(debug_timeout)
            rc = _run_push_with_optional_debug(
                target,
                entry=entry,
                ip=ip,
                port=port,
                token=token,
                watch=watch,
                reinit=reinit,
                debug_mode=debug_mode,
                debug_timeout=eff_debug_timeout,
                reset_on_exit=reset_on_exit,
            )
    except (_BridgeError, FileNotFoundError, SyntaxError, ValueError, RuntimeError) as exc:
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

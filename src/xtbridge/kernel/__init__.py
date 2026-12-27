"""大 QMT 内核子包入口。

提供 ``create_kernel`` 与 ``mount(globals(), ...)``：
- 零第三方依赖、零文件读取（兼容大 QMT 受限环境）
- 使用 ``sys._xtbridge_runtimes`` 按监听端口隔离多策略实例，支持同一大 QMT 进程内并跑
  交易实例（填 ``account_ids``，如 18766）与独立行情实例（``account_ids=()``，如 18767）
- 升级/安装 ``xtbridge[kernel]`` 时使用 ``<dirname(sys.executable)>/python312/python.exe``，
  严禁直接调用 ``sys.executable``（其在大 QMT 中指向 ``XtItClient.exe``）
"""

from __future__ import annotations

import datetime
import importlib
import os
import subprocess
import sys
from collections.abc import Callable, Iterable
from typing import Any

from .._common import DEFAULT_ALLOWED_IPS, normalize_account_ids, normalize_allowed_ips
from .pull_runner import PullRunner, install_qmt_callbacks, mount_pull
from .server import (
    SSE_BUFFER_MAX_EVENTS,
    SSE_HEARTBEAT_SEC,
    KernelConfig,
    KernelServer,
)

RUNTIMES_ATTR = "_xtbridge_runtimes"
DEFAULT_MIRROR_URL = "https://pypi.tuna.tsinghua.edu.cn/simple"

__all__ = [
    "RUNTIMES_ATTR",
    "KernelConfig",
    "KernelServer",
    "PullRunner",
    "create_kernel",
    "mount",
    "mount_pull",
]


def _resolve_qmt_python() -> str:
    return os.path.join(os.path.dirname(sys.executable), "python312", "python.exe")


def _get_runtimes() -> dict[int, KernelServer]:
    runtimes = getattr(sys, RUNTIMES_ATTR, None)
    if not isinstance(runtimes, dict):
        runtimes = {}
        setattr(sys, RUNTIMES_ATTR, runtimes)
    return runtimes


def _purge_xtbridge_modules() -> None:
    for name in list(sys.modules):
        if name == "xtbridge" or name.startswith("xtbridge."):
            sys.modules.pop(name, None)
    importlib.invalidate_caches()


def _run_pip_install(
    spec: str, *, upgrade: bool, mirror_url: str
) -> subprocess.CompletedProcess[str]:
    py_exe = _resolve_qmt_python()
    cmd = [py_exe, "-m", "pip", "install", "--no-deps"]
    if upgrade:
        cmd.append("--upgrade")
    if mirror_url:
        cmd.extend(["-i", mirror_url])
    cmd.append(spec)
    creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=180,
        creationflags=creationflags,
    )


def _installed_version() -> str:
    pkg = importlib.import_module("xtbridge")
    return str(getattr(pkg, "__version__", ""))


def _normalize_target_version(target_version: str) -> str:
    if not isinstance(target_version, str) or not (want := target_version.strip()):
        raise ValueError('XTBRIDGE_VERSION 不能为空，请设为 "latest" 或具体版本号（如 "0.1.0"）')
    return want


def _warn_other_active_runtime(installed_ver: str, want: str, *, is_pinned: bool) -> None:
    if is_pinned and installed_ver != want:
        print(
            f"[xtbridge] WARNING: 检测到其他端口仍有运行中的 xtbridge 实例，"
            f"跳过跨版本热切换 (已加载 v{installed_ver} != 目标 v{want})；"
            "如需升级请先停止全部 xtbridge 策略实例。"
        )
        return
    print(
        f"[xtbridge] INFO: 检测到其他端口仍有运行中的 xtbridge 实例，"
        f"复用已加载模块 v{installed_ver}（如需热重载本地新代码，"
        "请先停止全部 xtbridge 策略实例再启动）。"
    )


def _apply_pip_sync(
    installed_ver: str,
    want: str,
    *,
    is_pinned: bool,
    mirror_url: str,
) -> None:
    if not is_pinned:
        try:
            res = _run_pip_install("xtbridge[kernel]", upgrade=True, mirror_url=mirror_url)
        except Exception as exc:
            print(f"[xtbridge] WARNING: upgrade skipped, using installed v{installed_ver}: {exc}")
            return
        if res.returncode == 0:
            _purge_xtbridge_modules()
        else:
            print(
                f"[xtbridge] WARNING: upgrade check failed, using installed "
                f"v{installed_ver}: {res.stderr[-400:]}"
            )
        return

    if installed_ver == want:
        return
    res = _run_pip_install(
        f"xtbridge[kernel]=={want}",
        upgrade=False,
        mirror_url=mirror_url,
    )
    if res.returncode != 0:
        raise RuntimeError(f"xtbridge[kernel]=={want} 安装失败:\n{res.stderr[-1000:]}")
    _purge_xtbridge_modules()


def _sync_version_if_needed(
    target_version: str,
    *,
    skip_upgrade: bool,
    mirror_url: str,
    own_port: int,
) -> Any:
    """按引导壳指定的版本策略执行重载或 pip 升级，返回目标 ``xtbridge.kernel`` 模块。"""
    runtimes = _get_runtimes()
    has_other_active = any(p != own_port and not srv.closed for p, srv in runtimes.items())
    want = _normalize_target_version(target_version)
    is_pinned = want != "latest"

    if has_other_active:
        _warn_other_active_runtime(_installed_version(), want, is_pinned=is_pinned)
        return importlib.import_module("xtbridge.kernel")

    _purge_xtbridge_modules()
    installed_ver = _installed_version()
    if not skip_upgrade:
        _apply_pip_sync(installed_ver, want, is_pinned=is_pinned, mirror_url=mirror_url)
    return importlib.import_module("xtbridge.kernel")


def _close_server(
    server: KernelServer | None, *, log_prefix: str = "closing previous runtime"
) -> None:
    if server is None:
        return
    try:
        server.close()
    except Exception as exc:
        logger = getattr(server, "logger", None)
        if logger is not None:
            logger.error(f"{log_prefix} error: {exc}")
    finally:
        runtimes = _get_runtimes()
        for k in [k for k, v in runtimes.items() if v is server]:
            runtimes.pop(k, None)


def create_kernel(
    target_globals: dict[str, Any],
    *,
    account_ids: str | Iterable[str] = (),
    port: int = 18766,
    token: str = "",
    allowed_ips: Iterable[str] = DEFAULT_ALLOWED_IPS,
    read_only: bool = False,
    poll_interval: str = "10nMilliSecond",
    pending_cancel_timeout: float = 10.0,
    sse_heartbeat_sec: float = SSE_HEARTBEAT_SEC,
    sse_buffer_size: int = SSE_BUFFER_MAX_EVENTS,
    data_sub_grace_sec: float = 30.0,
    enable_audit_log: bool = True,
    audit_log_dir: str = "userdata/logs",
    audit_echo: bool = True,
    xtdata_provider: Callable[[], Any] | None = None,
    now_fn: Callable[[], float] | None = None,
    datetime_fn: Callable[[], datetime.datetime] | None = None,
    qmt_globals_snapshot: dict[str, Any] | None = None,
) -> KernelServer:
    """直接从策略全局命名空间提取内置 API 并创建 ``KernelServer`` 实例。"""
    accts = normalize_account_ids(account_ids)
    ips = normalize_allowed_ips(allowed_ips)
    config = KernelConfig(
        account_ids=accts,
        port=port,
        token=token,
        allowed_ips=ips,
        read_only=bool(read_only),
        poll_interval=poll_interval,
        pending_cancel_timeout=pending_cancel_timeout,
        sse_heartbeat_sec=sse_heartbeat_sec,
        sse_buffer_size=sse_buffer_size,
        data_sub_grace_sec=data_sub_grace_sec,
        enable_audit_log=enable_audit_log,
        audit_log_dir=audit_log_dir,
        audit_echo=audit_echo,
    )
    snapshot = dict(target_globals) if qmt_globals_snapshot is None else qmt_globals_snapshot
    return KernelServer(
        config,
        passorder_fn=snapshot.get("passorder"),
        cancel_fn=snapshot.get("cancel"),
        get_trade_detail_data_fn=snapshot.get("get_trade_detail_data"),
        xtdata_provider=xtdata_provider,
        now_fn=now_fn,
        datetime_fn=datetime_fn,
        target_globals=target_globals,
        qmt_globals_snapshot=snapshot,
    )


def _resolve_backtest_pull_url(
    pull_url: str,
    allowed_ips: Iterable[str],
    port: int,
) -> str:
    if pull_url.strip():
        return pull_url.strip().rstrip("/")
    concrete_ips = [
        cleaned
        for ip in allowed_ips
        if (cleaned := str(ip).strip()) and cleaned not in ("0.0.0.0", "127.0.0.1")
    ]
    host = concrete_ips[0] if len(concrete_ips) == 1 else "127.0.0.1"
    return f"http://{host}:{port}"


class _MountSession:
    """封装单个挂载实例的内核与回测 Pull 生命周期状态。"""

    def __init__(
        self,
        *,
        target_globals: dict[str, Any],
        qmt_globals_snapshot: dict[str, Any],
        accts: tuple[str, ...],
        ips_tuple: tuple[str, ...],
        port: int,
        token: str,
        read_only: bool,
        pull_url: str,
        poll_interval: str,
        enable_audit_log: bool,
        audit_log_dir: str,
        audit_echo: bool,
        kernel_kwargs: dict[str, Any],
    ) -> None:
        self.target_globals = target_globals
        self.qmt_globals_snapshot = qmt_globals_snapshot
        self.accts = accts
        self.ips_tuple = ips_tuple
        self.port = port
        self.token = token
        self.read_only = read_only
        self.pull_url = pull_url
        self.poll_interval = poll_interval
        self.enable_audit_log = enable_audit_log
        self.audit_log_dir = audit_log_dir
        self.audit_echo = audit_echo
        self.kernel_kwargs = kernel_kwargs
        self.active_server: KernelServer | None = None
        self.active_pull: PullRunner | None = None

    def init(self, ContextInfo: Any) -> None:
        # 模型研究 / 历史回测模式（do_back_test=True）：自动走 Pull-on-Start 拉取执行
        if bool(getattr(ContextInfo, "do_back_test", False)):
            _close_server(self.active_server)
            self.active_server = None
            resolved_url = _resolve_backtest_pull_url(self.pull_url, self.ips_tuple, self.port)
            self.active_pull = PullRunner(
                pull_url=resolved_url,
                target_globals=self.target_globals,
                qmt_globals_snapshot=self.qmt_globals_snapshot,
                token=self.token,
                read_only=self.read_only,
                enable_audit_log=self.enable_audit_log,
                audit_log_dir=self.audit_log_dir,
                audit_echo=self.audit_echo,
            )
            self.active_pull.on_init(ContextInfo)
            return

        self.active_pull = None
        if self.accts:
            ContextInfo.account_id = self.accts[0]
            for aid in self.accts:
                ContextInfo.set_account(aid)

        # 仅关闭本策略自身或其目标固定端口上的旧实例，不干扰其他端口运行中的实例
        _close_server(self.active_server)
        self.active_server = None
        if self.port > 0:
            _close_server(_get_runtimes().get(self.port))

        srv = create_kernel(
            self.target_globals,
            qmt_globals_snapshot=self.qmt_globals_snapshot,
            **self.kernel_kwargs,
        )
        srv.set_context(ContextInfo)
        self.active_server = srv
        _get_runtimes()[srv.bound_port] = srv
        ContextInfo.run_time("poll_io", self.poll_interval, "2026-01-01 00:00:00", "SH")
        srv.logger.info(
            f"xtbridge kernel v{srv.version} started on http://{srv.bind_host}:{srv.bound_port} "
            f"accounts={list(srv.account_ids)} capabilities={srv.capabilities} "
            f"poll={self.poll_interval} boot_id={srv.boot_id}"
        )

    def poll_io(self, ContextInfo: Any) -> None:
        if (srv := self.active_server) is None:
            return
        try:
            srv.poll(ContextInfo)
        except Exception as exc:
            srv.logger.error(f"poll_io error: {exc}")

    def stop(self, ContextInfo: Any) -> None:
        if self.active_pull is not None:
            self.active_pull.on_stop(ContextInfo)
            self.active_pull = None
            return
        _close_server(self.active_server, log_prefix="stop")
        self.active_server = None


def mount(
    target_globals: dict[str, Any],
    *,
    account_ids: str | Iterable[str] = (),
    version: str = "latest",
    port: int = 18766,
    token: str = "",
    allowed_ips: Iterable[str] = DEFAULT_ALLOWED_IPS,
    read_only: bool = False,
    pull_url: str = "",
    poll_interval: str = "10nMilliSecond",
    pending_cancel_timeout: float = 10.0,
    sse_heartbeat_sec: float = SSE_HEARTBEAT_SEC,
    sse_buffer_size: int = SSE_BUFFER_MAX_EVENTS,
    data_sub_grace_sec: float = 30.0,
    skip_upgrade: bool = False,
    mirror_url: str = DEFAULT_MIRROR_URL,
    enable_audit_log: bool = True,
    audit_log_dir: str = "userdata/logs",
    audit_echo: bool = True,
    xtdata_provider: Callable[[], Any] | None = None,
    now_fn: Callable[[], float] | None = None,
    datetime_fn: Callable[[], datetime.datetime] | None = None,
    _reloaded: bool = False,
) -> None:
    """将统一 xtbridge 内核生命周期与回调入口挂载到大 QMT 策略全局命名空间。

    不区分交易/数据/热重载内核角色，具体用途由调用方决定（不同实例只需保证 PORT 不冲突）：
    - 实盘/模拟盘（``do_back_test=False``）：启动统一 HTTP/SSE 内核服务，同时支持交易、行情与热重载
    - 模型研究/历史回测（``do_back_test=True``）：自动切换至 Pull 模式，启动时拉取外部最新策略执行
    """
    want_version = _normalize_target_version(version)
    accts = normalize_account_ids(account_ids)
    ips_tuple = tuple(sorted(normalize_allowed_ips(allowed_ips)))
    kernel_kwargs: dict[str, Any] = {
        "account_ids": accts,
        "port": port,
        "token": token,
        "allowed_ips": ips_tuple,
        "read_only": read_only,
        "poll_interval": poll_interval,
        "pending_cancel_timeout": pending_cancel_timeout,
        "sse_heartbeat_sec": sse_heartbeat_sec,
        "sse_buffer_size": sse_buffer_size,
        "data_sub_grace_sec": data_sub_grace_sec,
        "enable_audit_log": enable_audit_log,
        "audit_log_dir": audit_log_dir,
        "audit_echo": audit_echo,
        "xtdata_provider": xtdata_provider,
        "now_fn": now_fn,
        "datetime_fn": datetime_fn,
    }
    if not _reloaded:
        new_kernel = _sync_version_if_needed(
            want_version,
            skip_upgrade=skip_upgrade,
            mirror_url=mirror_url,
            own_port=port,
        )
        new_kernel.mount(
            target_globals,
            version=want_version,
            pull_url=pull_url,
            skip_upgrade=True,
            mirror_url=mirror_url,
            _reloaded=True,
            **kernel_kwargs,
        )
        return

    # 在覆写生命周期回调前保留大 QMT 原始预注入符号快照，供原生热重载与回测 Pull 使用
    session = _MountSession(
        target_globals=target_globals,
        qmt_globals_snapshot=dict(target_globals),
        accts=accts,
        ips_tuple=ips_tuple,
        port=port,
        token=token,
        read_only=read_only,
        pull_url=pull_url,
        poll_interval=poll_interval,
        enable_audit_log=enable_audit_log,
        audit_log_dir=audit_log_dir,
        audit_echo=audit_echo,
        kernel_kwargs=kernel_kwargs,
    )
    install_qmt_callbacks(
        target_globals,
        init_fn=session.init,
        stop_fn=session.stop,
        get_pull=lambda: session.active_pull,
        get_server=lambda: session.active_server,
        extra={
            "poll_io": session.poll_io,
            "_xtbridge_get_runtime": lambda: session.active_server,
        },
    )

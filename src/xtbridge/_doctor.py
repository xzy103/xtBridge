"""``xtbridge doctor`` 连通性与健康诊断 CLI（纯标准库，零第三方依赖）。"""

from __future__ import annotations

import argparse
import contextlib
import importlib.util
import socket
import sys
import time
from collections.abc import Sequence
from typing import Any

from . import __version__
from ._config import DEFAULT_NATIVE_DATA_PORT, get_config, is_loopback_ip
from .client import BridgeError, BridgeHttpClient

_HEALTH_WARNING_FLAGS: tuple[tuple[str, str], ...] = (
    (
        "insecure_open",
        "配置了 ALLOWED_IPS=['0.0.0.0'] 且未设置 API_TOKEN，任意主机均可免鉴权访问",
    ),
    ("read_only", "当前处于只读模式 (READ_ONLY=True)，报单与撤单将被拒绝"),
    ("trading_paused", "当前已暂停下单 (trading_paused=True)"),
    ("shared_warning", "同时承接交易与远程 xtdata，建议拆分为独立行情实例"),
)


class _DoctorReport:
    """诊断输出与失败/警告计数收集器。"""

    def __init__(self) -> None:
        self.warnings: list[str] = []
        self.failures: list[str] = []

    def ok(self, msg: str) -> None:
        print(f"  [OK]   {msg}")

    def info(self, msg: str) -> None:
        print(f"  [INFO] {msg}")

    def warn(self, msg: str) -> None:
        self.warnings.append(msg)
        print(f"  [WARN] {msg}")

    def fail(self, msg: str) -> None:
        self.failures.append(msg)
        print(f"  [FAIL] {msg}")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="xtbridge doctor",
        description="检查大 QMT 内核连通性、版本一致性、安全配置与运行健康指标。",
    )
    parser.add_argument(
        "--ip",
        default=None,
        help="大 QMT 主机 IP（默认读取 XTBRIDGE_IP 或 127.0.0.1）",
    )
    parser.add_argument(
        "--trade-port",
        type=int,
        default=None,
        help="交易内核端口（默认读取 XTBRIDGE_TRADE_PORT 或 18766）",
    )
    parser.add_argument(
        "--data-port",
        type=int,
        default=None,
        help="行情端口（默认读取 XTBRIDGE_DATA_PORT；Windows 默认 58610，非 Windows 复用交易端口）",
    )
    parser.add_argument(
        "--token",
        default=None,
        help="鉴权令牌（默认读取 XTBRIDGE_TOKEN）",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=3.0,
        help="单次探测超时秒数（默认 3.0）",
    )
    return parser


def _elapsed_ms(start: float) -> float:
    return round((time.perf_counter() - start) * 1000.0, 2)


def _probe_kernel(
    base_url: str,
    *,
    token: str,
    timeout: float,
) -> tuple[float, dict[str, Any] | None, str | None]:
    t0 = time.perf_counter()
    with contextlib.closing(
        BridgeHttpClient(base_url, token=token, query_timeout=timeout, order_timeout=timeout)
    ) as client:
        try:
            client.ping(warn_insecure=False)
            health_data = client.health()
            return _elapsed_ms(t0), health_data, None
        except BridgeError as exc:
            return _elapsed_ms(t0), None, f"{exc.code}: {exc.message}"


def _probe_tcp(host: str, port: int, timeout: float) -> tuple[bool, float, str]:
    t0 = time.perf_counter()
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, _elapsed_ms(t0), ""
    except OSError as exc:
        return False, _elapsed_ms(t0), str(exc)


def _print_trader_details(trader: dict[str, Any], report: _DoctorReport) -> None:
    ready = bool(trader.get("ready"))
    status_tag = "OK" if ready else "WARN"
    account_ids = trader.get("account_ids") or []
    print(
        f"  [{status_tag:4s}] 交易状态: accounts={account_ids} ready={ready} "
        f"sse_clients={trader.get('sse_clients')} orders={trader.get('tracked_orders')} "
        f"pending_cancels={trader.get('pending_cancels')}"
    )
    accounts_detail = trader.get("accounts") or {}
    if isinstance(accounts_detail, dict):
        for aid, info in accounts_detail.items():
            a_ready = bool(info.get("ready"))
            a_tag = "OK" if a_ready else "WARN"
            print(
                f"         [{a_tag:4s}] 账号 {aid}: status={info.get('status')} "
                f"ready={a_ready} orders={info.get('tracked_orders', 0)} "
                f"pending_cancels={info.get('pending_cancels', 0)}"
            )
    if not ready:
        report.warnings.append("交易内核存在尚未完成恢复就绪的账号 (ready=False)")
    risk = trader.get("risk") or {}
    report.info(
        f"风控统计: orders_today={risk.get('orders_today', 0)} "
        f"orders_1m={risk.get('orders_last_minute', 0)} "
        f"rejected={risk.get('rejected_count', 0)} "
        f"limits=(val={risk.get('max_order_value', 0)}, vol={risk.get('max_order_volume', 0)}, "
        f"1m={risk.get('max_orders_per_minute', 0)}, day={risk.get('max_orders_per_day', 0)})"
    )


def _print_health_details(
    label: str,
    health: dict[str, Any],
    *,
    expect_cap: str,
    report: _DoctorReport,
) -> None:
    caps = health.get("capabilities") or []
    report.ok(
        f"{label}: boot_id={health.get('boot_id')} "
        f"listen={health.get('bind_host')}:{health.get('port')} "
        f"uptime={health.get('uptime')}s capabilities={caps}"
    )
    if expect_cap not in caps:
        report.fail(f"{label} 未开启所需能力 {expect_cap!r} (capabilities={caps})")

    for flag, desc in _HEALTH_WARNING_FLAGS:
        if health.get(flag):
            report.warn(f"{label} {desc}")

    poll = health.get("poll") or {}
    report.info(
        f"主循环: count={poll.get('count', 0)} "
        f"last={poll.get('last_ms', 0)}ms max={poll.get('max_ms', 0)}ms"
    )

    trader = health.get("trader")
    if isinstance(trader, dict):
        _print_trader_details(trader, report)

    xtdata_info = health.get("xtdata")
    if isinstance(xtdata_info, dict):
        report.info(
            f"行情服务: ready={xtdata_info.get('ready')} "
            f"queue={xtdata_info.get('queue_depth', 0)}/{xtdata_info.get('queue_max', 0)} "
            f"subs={xtdata_info.get('active_subscriptions', 0)} "
            f"data_sse={xtdata_info.get('data_sse_clients', 0)}"
        )

    if disabled_reason := health.get("native_disabled_reason"):
        report.warn(f"{label} 原生热重载已拒绝启用: {disabled_reason}")
    native_info = health.get("native")
    if isinstance(native_info, dict):
        report.info(
            f"原生热重载: deployed={native_info.get('deployed')} "
            f"entry={native_info.get('entry') or '-'} "
            f"gen={native_info.get('generation', 0)} "
            f"log_sse={native_info.get('log_sse_clients', 0)} "
            f"circuit_open={native_info.get('circuit_open', False)}"
        )


def _check_trade_kernel(
    ip: str,
    trade_port: int,
    *,
    token: str,
    timeout: float,
    report: _DoctorReport,
) -> str:
    trade_url = f"http://{ip}:{trade_port}"
    print(f"\n[1/2] 检查交易内核 ({trade_url})")
    rtt_ms, trade_health, err = _probe_kernel(trade_url, token=token, timeout=timeout)
    if err is not None or trade_health is None:
        report.fail(f"交易内核探测失败 ({rtt_ms}ms): {err}")
        return ""

    report.ok(f"连通性与版本校验通过 ({rtt_ms}ms)")
    _print_health_details("交易内核", trade_health, expect_cap="trader", report=report)
    return str(trade_health.get("boot_id", ""))


def _check_windows_data_channel(
    ip: str,
    data_port: int | None,
    *,
    timeout: float,
    report: _DoctorReport,
) -> None:
    if importlib.util.find_spec("xtquant") is not None:
        report.ok("本地 xtquant 包已安装（Windows 原生直通模式）")
    else:
        report.warn("Windows 环境未检测到 xtquant 包，无法使用原生 xtbridge.xtdata")

    native_port = data_port if data_port is not None else DEFAULT_NATIVE_DATA_PORT
    ok, tcp_ms, tcp_err = _probe_tcp(ip, native_port, timeout)
    if ok:
        report.ok(f"大 QMT 原生行情端口可达 ({ip}:{native_port}, {tcp_ms}ms)")
    else:
        report.warn(f"大 QMT 原生行情端口不可达 ({ip}:{native_port}): {tcp_err}")


def _check_remote_data_channel(
    ip: str,
    trade_port: int,
    data_port: int | None,
    *,
    token: str,
    timeout: float,
    trade_boot_id: str,
    report: _DoctorReport,
) -> None:
    remote_port = data_port if data_port is not None else trade_port
    if remote_port == trade_port:
        report.warn(
            f"非 Windows 远程 xtdata 复用交易端口 ({remote_port})，"
            "高频或大批量拉取建议拆分独立纯行情内核"
        )
        return

    data_url = f"http://{ip}:{remote_port}"
    rtt_ms, data_health, err = _probe_kernel(data_url, token=token, timeout=timeout)
    if err is not None or data_health is None:
        report.fail(f"独立行情内核探测失败 ({data_url}, {rtt_ms}ms): {err}")
        return

    report.ok(f"独立行情内核连通通过 ({data_url}, {rtt_ms}ms)")
    _print_health_details("行情内核", data_health, expect_cap="xtdata", report=report)
    if trade_boot_id and str(data_health.get("boot_id", "")) == trade_boot_id:
        report.warn("交易与行情配置指向了同一个内核实例 (boot_id 相同)")


def run_doctor(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    try:
        ns = parser.parse_args(list(argv) if argv is not None else [])
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    base_cfg = get_config()
    raw_ip = ns.ip.strip() if isinstance(ns.ip, str) else ""
    eff_ip = raw_ip or base_cfg.ip
    eff_trade_port = ns.trade_port if ns.trade_port is not None else base_cfg.trade_port
    eff_data_port = ns.data_port if ns.data_port is not None else base_cfg.data_port
    eff_token = ns.token if ns.token is not None else base_cfg.token
    timeout = max(0.5, float(ns.timeout))

    report = _DoctorReport()

    print(f"xtBridge Doctor v{__version__} (platform={sys.platform})")
    print(
        f"配置摘要: ip={eff_ip} trade_port={eff_trade_port} "
        f"data_port={eff_data_port if eff_data_port is not None else 'auto'} "
        f"token={'***' if eff_token else '(未设置)'}"
    )

    if not is_loopback_ip(eff_ip) and not eff_token:
        report.warn(f"目标为非本机地址 ({eff_ip}) 但未配置 token，跨机实盘强烈建议开启鉴权")

    trade_boot_id = _check_trade_kernel(
        eff_ip, eff_trade_port, token=eff_token, timeout=timeout, report=report
    )

    print("\n[2/2] 检查行情通道")
    if sys.platform == "win32":
        _check_windows_data_channel(eff_ip, eff_data_port, timeout=timeout, report=report)
    else:
        _check_remote_data_channel(
            eff_ip,
            eff_trade_port,
            eff_data_port,
            token=eff_token,
            timeout=timeout,
            trade_boot_id=trade_boot_id,
            report=report,
        )

    print(f"\n诊断完成: 失败 {len(report.failures)} 项, 警告 {len(report.warnings)} 项")
    return 1 if report.failures else 0

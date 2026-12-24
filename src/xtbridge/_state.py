"""客户端进程内实例连接与告警去重表，用于检测共用实例及全开放无鉴权风险。"""

from __future__ import annotations

import logging
import threading
import warnings

logger = logging.getLogger("xtbridge")

_LOCK = threading.Lock()
_TRADER_BOOT_IDS: dict[str, int] = {}
_DATA_BOOT_IDS: dict[str, int] = {}
_WARNED_BOOT_IDS: set[str] = set()
_INSECURE_WARNED_BOOT_IDS: set[str] = set()

SHARED_INSTANCE_WARNING_TEMPLATE = (
    "当前远程 xtdata 与 xttrader 共用了同一个大 QMT 策略实例 (boot_id={boot_id})。"
    "批量行情查询/下载或重启升级可能影响交易稳定性，建议在大 QMT 中单独开启一个策略实例"
    "（留空 ACCOUNT_IDS、使用独立端口如 18767）专职承接 xtdata。"
)

INSECURE_OPEN_WARNING_TEMPLATE = (
    "安全警告: 目标大 QMT 内核 ({base_url}, boot_id={boot_id}) 配置了 ALLOWED_IPS=['0.0.0.0'] "
    "且未设置 API_TOKEN，任意网络主机均可免鉴权访问，强烈建议配置 API_TOKEN 或限定 ALLOWED_IPS。"
)


def _claim_warning_unlocked(warned: set[str], key: str) -> bool:
    if not key or key in warned:
        return False
    warned.add(key)
    return True


def _emit_warning(msg: str, *, stacklevel: int) -> None:
    logger.warning(msg)
    warnings.warn(msg, RuntimeWarning, stacklevel=stacklevel)


def _emit_shared_warning(boot_id: str) -> None:
    _emit_warning(SHARED_INSTANCE_WARNING_TEMPLATE.format(boot_id=boot_id), stacklevel=4)


def warn_insecure_open(boot_id: str, base_url: str) -> None:
    """当所连大 QMT 内核处于全开放且无 Token 状态时，按 ``boot_id`` 去重输出安全警告。"""
    key = boot_id or base_url
    if not key:
        return
    with _LOCK:
        if not _claim_warning_unlocked(_INSECURE_WARNED_BOOT_IDS, key):
            return
    msg = INSECURE_OPEN_WARNING_TEMPLATE.format(base_url=base_url, boot_id=boot_id or "<unknown>")
    _emit_warning(msg, stacklevel=4)


def register_trader_instance(boot_id: str) -> None:
    """登记活跃 ``XtQuantTrader`` 连接到的内核 ``boot_id``，若远程 ``xtdata`` 已连同实例则告警。"""
    if not boot_id:
        return
    with _LOCK:
        _TRADER_BOOT_IDS[boot_id] = _TRADER_BOOT_IDS.get(boot_id, 0) + 1
        should_warn = _DATA_BOOT_IDS.get(boot_id, 0) > 0 and _claim_warning_unlocked(
            _WARNED_BOOT_IDS, boot_id
        )
    if should_warn:
        _emit_shared_warning(boot_id)


def _dec_count(counts: dict[str, int], boot_id: str | None) -> None:
    if not boot_id:
        return
    with _LOCK:
        cnt = counts.get(boot_id, 0)
        if cnt <= 1:
            counts.pop(boot_id, None)
        else:
            counts[boot_id] = cnt - 1


def unregister_trader_instance(boot_id: str | None) -> None:
    _dec_count(_TRADER_BOOT_IDS, boot_id)


def register_data_instance(boot_id: str, *, trader_active: bool = False) -> None:
    """登记远程 ``xtdata`` 内核 ``boot_id``；同实例已有交易连接或 ``trader_active`` 时告警。"""
    if not boot_id:
        return
    with _LOCK:
        _DATA_BOOT_IDS[boot_id] = _DATA_BOOT_IDS.get(boot_id, 0) + 1
        should_warn = (
            trader_active or _TRADER_BOOT_IDS.get(boot_id, 0) > 0
        ) and _claim_warning_unlocked(_WARNED_BOOT_IDS, boot_id)
    if should_warn:
        _emit_shared_warning(boot_id)


def notify_data_trader_active(boot_id: str) -> None:
    """已登记的远程 ``xtdata`` 感知到同实例启用交易时补发告警，不递增引用计数。"""
    if not boot_id:
        return
    with _LOCK:
        should_warn = _DATA_BOOT_IDS.get(boot_id, 0) > 0 and _claim_warning_unlocked(
            _WARNED_BOOT_IDS, boot_id
        )
    if should_warn:
        _emit_shared_warning(boot_id)


def unregister_data_instance(boot_id: str | None) -> None:
    _dec_count(_DATA_BOOT_IDS, boot_id)


def reset_instance_state() -> None:
    """清空进程内记录（供单元测试隔离使用）。"""
    with _LOCK:
        _TRADER_BOOT_IDS.clear()
        _DATA_BOOT_IDS.clear()
        _WARNED_BOOT_IDS.clear()
        _INSECURE_WARNED_BOOT_IDS.clear()

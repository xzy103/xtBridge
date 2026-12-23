"""客户端进程内实例连接表，用于检测远程 ``xtdata`` 与 ``xttrader`` 共用同一大 QMT 策略实例。"""

from __future__ import annotations

import logging
import threading
import warnings

logger = logging.getLogger("xtbridge")

_LOCK = threading.Lock()
_TRADER_BOOT_IDS: dict[str, int] = {}
_DATA_BOOT_IDS: dict[str, int] = {}
_WARNED_BOOT_IDS: set[str] = set()

SHARED_INSTANCE_WARNING_TEMPLATE = (
    "当前远程 xtdata 与 xttrader 共用了同一个大 QMT 策略实例 (boot_id={boot_id})。"
    "批量行情查询/下载或重启升级可能影响交易稳定性，建议在大 QMT 中单独开启一个策略实例"
    "（留空 ACCOUNT_ID、使用独立端口如 18767）专职承接 xtdata。"
)


def _emit_shared_warning_unlocked(boot_id: str) -> None:
    if not boot_id or boot_id in _WARNED_BOOT_IDS:
        return
    _WARNED_BOOT_IDS.add(boot_id)
    msg = SHARED_INSTANCE_WARNING_TEMPLATE.format(boot_id=boot_id)
    logger.warning(msg)
    warnings.warn(msg, RuntimeWarning, stacklevel=3)


def register_trader_instance(boot_id: str) -> None:
    """登记活跃 ``XtQuantTrader`` 连接到的内核 ``boot_id``，若远程 ``xtdata`` 已连同实例则告警。"""
    if not boot_id:
        return
    with _LOCK:
        _TRADER_BOOT_IDS[boot_id] = _TRADER_BOOT_IDS.get(boot_id, 0) + 1
        if _DATA_BOOT_IDS.get(boot_id, 0) > 0:
            _emit_shared_warning_unlocked(boot_id)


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
        if trader_active or _TRADER_BOOT_IDS.get(boot_id, 0) > 0:
            _emit_shared_warning_unlocked(boot_id)


def notify_data_trader_active(boot_id: str) -> None:
    """已登记的远程 ``xtdata`` 感知到同实例启用交易时补发告警，不递增引用计数。"""
    if not boot_id:
        return
    with _LOCK:
        if _DATA_BOOT_IDS.get(boot_id, 0) > 0:
            _emit_shared_warning_unlocked(boot_id)


def unregister_data_instance(boot_id: str | None) -> None:
    _dec_count(_DATA_BOOT_IDS, boot_id)


def reset_instance_state() -> None:
    """清空进程内记录（供单元测试隔离使用）。"""
    with _LOCK:
        _TRADER_BOOT_IDS.clear()
        _DATA_BOOT_IDS.clear()
        _WARNED_BOOT_IDS.clear()

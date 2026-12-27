"""客户端进程内安全告警去重表，用于检测全开放无鉴权风险。"""

from __future__ import annotations

import logging
import threading
import warnings

logger = logging.getLogger("xtbridge")

_LOCK = threading.Lock()
_INSECURE_WARNED_BOOT_IDS: set[str] = set()

INSECURE_OPEN_WARNING_TEMPLATE = (
    "安全警告: 目标大 QMT 内核 ({base_url}, boot_id={boot_id}) 配置了 ALLOWED_IPS=['0.0.0.0'] "
    "且未设置 API_TOKEN，任意网络主机均可免鉴权访问，强烈建议配置 API_TOKEN 或限定 ALLOWED_IPS。"
)


def warn_insecure_open(boot_id: str, base_url: str) -> None:
    """当所连大 QMT 内核处于全开放且无 Token 状态时，按 ``boot_id`` 去重输出安全警告。"""
    key = boot_id or base_url
    if not key:
        return
    with _LOCK:
        if key in _INSECURE_WARNED_BOOT_IDS:
            return
        _INSECURE_WARNED_BOOT_IDS.add(key)
    msg = INSECURE_OPEN_WARNING_TEMPLATE.format(base_url=base_url, boot_id=boot_id or "<unknown>")
    logger.warning(msg)
    warnings.warn(msg, RuntimeWarning, stacklevel=4)


def reset_instance_state() -> None:
    """清空进程内告警去重记录（供单元测试隔离使用）。"""
    with _LOCK:
        _INSECURE_WARNED_BOOT_IDS.clear()

"""客户端、内核与离线仿真共享的纯标准库轻量工具（零内部与第三方依赖）。"""

from __future__ import annotations

import queue
from collections.abc import Iterable

DEFAULT_ALLOWED_IPS: frozenset[str] = frozenset({"127.0.0.1"})


def normalize_account_ids(account_ids: str | Iterable[str] | None) -> tuple[str, ...]:
    if account_ids is None:
        return ()
    if isinstance(account_ids, str):
        cleaned = account_ids.strip()
        return (cleaned,) if cleaned else ()
    return tuple(dict.fromkeys(s for item in account_ids if (s := str(item).strip())))


def normalize_allowed_ips(allowed_ips: Iterable[str]) -> frozenset[str]:
    if isinstance(allowed_ips, str):
        cleaned = frozenset((s,)) if (s := allowed_ips.strip()) else frozenset()
    else:
        cleaned = frozenset(s for item in allowed_ips if (s := str(item).strip()))
    if not cleaned:
        raise ValueError(
            'ALLOWED_IPS 不能为空，请至少配置一个允许连接的 IP（如 ["127.0.0.1"] 或 ["0.0.0.0"]）'
        )
    return cleaned


def drain_queue[T](q: queue.Queue[T] | queue.SimpleQueue[T]) -> list[T]:
    items: list[T] = []
    while True:
        try:
            items.append(q.get_nowait())
        except queue.Empty:
            return items


__all__ = [
    "DEFAULT_ALLOWED_IPS",
    "drain_queue",
    "normalize_account_ids",
    "normalize_allowed_ips",
]

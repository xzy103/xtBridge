"""xtbridge 进程级统一连接配置（零第三方依赖、零文件读取）。

优先级：``xtbridge.connect(...)`` 显式传参 > 环境变量兜底 > 内置默认值。
"""

from __future__ import annotations

import os
import sys
import threading
import warnings
from dataclasses import dataclass

DEFAULT_IP = "127.0.0.1"
DEFAULT_TRADE_PORT = 18766
DEFAULT_NATIVE_DATA_PORT = 58610

_CONFIG_STATE_ATTR = "_xtbridge_config_state"
_LOOPBACK_IPS = frozenset({"127.0.0.1", "localhost", "::1"})

type ExplicitConfigSnapshot = tuple[str | None, int | None, int | None, str | None, bool]


def is_loopback_ip(ip: str) -> bool:
    """判断给定主机地址是否为本机回环地址。"""
    return ip.lower() in _LOOPBACK_IPS


@dataclass(frozen=True)
class BridgeConfig:
    """当前生效的连接配置快照。"""

    ip: str
    trade_port: int
    data_port: int | None
    token: str


class _ConfigState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.explicit_ip: str | None = None
        self.explicit_trade_port: int | None = None
        self.explicit_data_port: int | None = None
        self.explicit_token: str | None = None
        self.force_remote_data: bool = False
        self.generation: int = 0


def _get_state() -> _ConfigState:
    state: _ConfigState | None = getattr(sys, _CONFIG_STATE_ATTR, None)
    if state is None:
        state = _ConfigState()
        setattr(sys, _CONFIG_STATE_ATTR, state)
    return state


def _normalize_ip(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if "://" in cleaned or "/" in cleaned:
        raise ValueError(f"ip 仅需传入主机地址，无需包含协议或路径: {value!r}")
    return cleaned


def _normalize_token(value: str | None) -> str | None:
    if value is None:
        return None
    return str(value) or None


def validate_port(value: int | None, name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or not (1 <= value <= 65535):
        raise ValueError(f"{name} 必须为 1~65535 之间的整数: {value!r}")
    return value


def parse_env_port(env_name: str) -> int | None:
    raw = os.environ.get(env_name, "").strip()
    if not raw:
        return None
    try:
        port = int(raw)
    except ValueError as exc:
        raise ValueError(f"环境变量 {env_name} 必须为整数端口: {raw!r}") from exc
    return validate_port(port, env_name)


def warn_non_loopback_without_token(
    ip: str,
    token: str,
    *,
    message: str,
    stacklevel: int = 2,
) -> bool:
    """当目标或监听地址非本机且未配置 token 时发出 ``RuntimeWarning``。"""
    if is_loopback_ip(ip) or token:
        return False
    warnings.warn(message, RuntimeWarning, stacklevel=stacklevel)
    return True


def _set_explicit(
    ip: str | None = None,
    trade_port: int | None = None,
    data_port: int | None = None,
    token: str | None = None,
    *,
    force_remote_data: bool | None = None,
) -> None:
    state = _get_state()
    with state.lock:
        state.explicit_ip = ip
        state.explicit_trade_port = trade_port
        state.explicit_data_port = data_port
        state.explicit_token = token
        if force_remote_data is not None:
            state.force_remote_data = force_remote_data
        state.generation += 1


def snapshot_explicit_config() -> ExplicitConfigSnapshot:
    """保存当前显式连接配置快照（供 ``dry_run`` 退出时还原）。"""
    state = _get_state()
    with state.lock:
        return (
            state.explicit_ip,
            state.explicit_trade_port,
            state.explicit_data_port,
            state.explicit_token,
            state.force_remote_data,
        )


def restore_explicit_config(snapshot: ExplicitConfigSnapshot) -> None:
    """还原先前保存的显式连接配置快照。"""
    ip, trade_port, data_port, token, force_remote = snapshot
    _set_explicit(
        ip=ip,
        trade_port=trade_port,
        data_port=data_port,
        token=token,
        force_remote_data=force_remote,
    )


def set_force_remote_data(enabled: bool) -> None:
    """控制 Windows 下是否强制将 ``xtbridge.xtdata`` 路由至远程内核（供 ``dry_run`` 使用）。"""
    state = _get_state()
    with state.lock:
        state.force_remote_data = bool(enabled)
        state.generation += 1


def is_force_remote_data() -> bool:
    """返回当前是否强制使用远程 ``xtdata`` 客户端。"""
    state = _get_state()
    with state.lock:
        return state.force_remote_data


def connect(
    ip: str | None = None,
    trade_port: int | None = None,
    data_port: int | None = None,
    token: str | None = None,
) -> BridgeConfig:
    """设置 xtbridge 全局连接参数（声明式配置，按需懒连接）。

    未传入或留空的参数（如 ``None`` / ``""``）自动按「环境变量 -> 内置默认值」解析：
    - ``ip``: ``XTBRIDGE_IP`` -> ``"127.0.0.1"``
    - ``trade_port``: ``XTBRIDGE_TRADE_PORT`` -> ``18766``
    - ``data_port``: ``XTBRIDGE_DATA_PORT`` -> ``None``
      （Windows 走 ``58610``，非 Windows 复用 ``trade_port``）
    - ``token``: ``XTBRIDGE_TOKEN`` -> ``""``
    """
    _set_explicit(
        ip=_normalize_ip(ip),
        trade_port=validate_port(trade_port, "trade_port"),
        data_port=validate_port(data_port, "data_port"),
        token=_normalize_token(token),
        force_remote_data=False,
    )
    cfg = get_config()
    warn_non_loopback_without_token(
        cfg.ip,
        cfg.token,
        message=(
            f"安全警告: xtbridge.connect() 目标为非本机地址 ({cfg.ip}) 且未配置 token，"
            "跨机实盘强烈建议设置 API_TOKEN 与 token 鉴权。"
        ),
        stacklevel=3,
    )
    return cfg


def configure_dry_run(
    *,
    ip: str,
    trade_port: int,
    data_port: int,
    token: str | None,
) -> BridgeConfig:
    """将全局连接配置原子切换至本地仿真内核，并强制行情走远程通道。"""
    _set_explicit(
        ip=ip,
        trade_port=trade_port,
        data_port=data_port,
        token=_normalize_token(token),
        force_remote_data=True,
    )
    return get_config()


def get_config() -> BridgeConfig:
    """获取当前生效的连接配置快照。"""
    state = _get_state()
    with state.lock:
        exp_ip = state.explicit_ip
        exp_trade_port = state.explicit_trade_port
        exp_data_port = state.explicit_data_port
        exp_token = state.explicit_token

    eff_ip = exp_ip or _normalize_ip(os.environ.get("XTBRIDGE_IP")) or DEFAULT_IP
    eff_trade_port = exp_trade_port or parse_env_port("XTBRIDGE_TRADE_PORT") or DEFAULT_TRADE_PORT
    eff_data_port = exp_data_port or parse_env_port("XTBRIDGE_DATA_PORT")
    eff_token = exp_token if exp_token is not None else os.environ.get("XTBRIDGE_TOKEN", "")
    return BridgeConfig(
        ip=eff_ip,
        trade_port=eff_trade_port,
        data_port=eff_data_port,
        token=eff_token,
    )


def get_config_generation() -> int:
    """返回全局配置变更版本号，用于检测运行时重新调用 ``xtbridge.connect()``。"""
    state = _get_state()
    with state.lock:
        return state.generation


def resolve_trade_endpoint() -> tuple[str, str]:
    """返回交易网关 ``(base_url, token)``。"""
    cfg = get_config()
    return f"http://{cfg.ip}:{cfg.trade_port}", cfg.token


def resolve_remote_data_endpoint() -> tuple[str, str]:
    """返回非 Windows 远程行情网关 ``(base_url, token)``，未配 ``data_port`` 时复用交易端口。"""
    cfg = get_config()
    port = cfg.data_port if cfg.data_port is not None else cfg.trade_port
    return f"http://{cfg.ip}:{port}", cfg.token


def resolve_native_data_spec() -> tuple[str, int]:
    """返回 Windows 原生 ``xtquant.xtdata.connect`` 所需的 ``(ip, port)``；默认端口 ``58610``。"""
    cfg = get_config()
    port = cfg.data_port if cfg.data_port is not None else DEFAULT_NATIVE_DATA_PORT
    return cfg.ip, port


def reset_config() -> None:
    """清空显式配置（供单元测试隔离使用）。"""
    _set_explicit(force_remote_data=False)

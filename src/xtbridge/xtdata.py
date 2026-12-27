"""按操作系统路由的 ``xtbridge.xtdata`` 入口。

- Windows（``sys.platform == "win32"``）：经轻量代理直通本地原生 ``xtquant.xtdata``，
  统一使用 ``xtbridge.connect(...)`` 配置的 IP 与端口，并覆盖原 ``xtdata.connect()`` 参数。
- Linux 及其他平台（``sys.platform != "win32"``）：自动切换为远程模式，
  导出 ``xtbridge._xtdata_remote`` 模块门面。
"""

from __future__ import annotations

import functools
import sys
import threading
import types
from collections.abc import Callable
from typing import Any

from ._config import is_force_remote_data, resolve_native_data_spec

_MODULE_META_ATTRS = frozenset(
    {
        "__spec__",
        "__loader__",
        "__package__",
        "__path__",
        "__file__",
        "__cached__",
        "__name__",
        "__doc__",
    }
)
_LOCAL_NO_CONNECT_FUNCS = frozenset(
    {
        "datetime_to_timetag",
        "timetag_to_datetime",
        "timetagToDateTime",
    }
)


def _load_remote_module() -> Any:
    from . import _xtdata_remote

    return _xtdata_remote


def _import_native_xtdata() -> types.ModuleType:
    try:
        from xtquant import xtdata as _xtdata  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "Windows 环境下 xtbridge.xtdata 仅支持直通本地原生 xtquant.xtdata，"
            "请安装 xtquant（或重新执行 pip install xtbridge）。"
        ) from exc
    return _xtdata


class _NativeXtDataProxy(types.ModuleType):
    """Windows 本地原生 ``xtquant.xtdata`` 薄代理，统一接入 ``xtbridge.connect`` 配置。"""

    def __init__(
        self,
        native: types.ModuleType | None,
        *,
        name: str,
        spec: Any,
        file: str | None,
        package: str | None,
    ) -> None:
        super().__init__(name, getattr(native, "__doc__", None) if native is not None else None)
        self.__spec__ = spec
        self.__file__ = file
        self.__package__ = package
        self._xtbridge_native: Any = native
        self._xtbridge_lock = threading.RLock()
        self._xtbridge_synced_key: tuple[str, int] | None = None
        self._xtbridge_wrapped: dict[str, tuple[Any, Callable[..., Any]]] = {}

    def _xtbridge_ensure_native(self) -> Any:
        if self._xtbridge_native is not None:
            return self._xtbridge_native
        with self._xtbridge_lock:
            if self._xtbridge_native is None:
                native = _import_native_xtdata()
                self._xtbridge_native = native
                if self.__doc__ is None:
                    self.__doc__ = getattr(native, "__doc__", None)
            return self._xtbridge_native

    def _xtbridge_sync(self, *, force_reconnect: bool, return_client: bool) -> Any:
        with self._xtbridge_lock:
            native = self._xtbridge_ensure_native()
            spec_ip, spec_port = resolve_native_data_spec()
            cur_key = (spec_ip, spec_port)
            prev_key = self._xtbridge_synced_key
            if force_reconnect or (prev_key is not None and prev_key != cur_key):
                client = native.reconnect(spec_ip, spec_port, True)
            elif prev_key is None or return_client:
                client = native.connect(spec_ip, spec_port, True)
            else:
                return None
            self._xtbridge_synced_key = cur_key
            return client

    def _xtbridge_target(self) -> Any:
        return _load_remote_module() if is_force_remote_data() else self._xtbridge_ensure_native()

    def connect(
        self,
        ip: str = "",
        port: Any = None,
        remember_if_success: bool = True,
    ) -> Any:
        if is_force_remote_data():
            return _load_remote_module().connect(ip, port, remember_if_success)
        del ip, port, remember_if_success
        return self._xtbridge_sync(force_reconnect=False, return_client=True)

    def reconnect(
        self,
        ip: str = "",
        port: Any = None,
        remember_if_success: bool = True,
    ) -> Any:
        if is_force_remote_data():
            return _load_remote_module().reconnect(ip, port, remember_if_success)
        del ip, port, remember_if_success
        return self._xtbridge_sync(force_reconnect=True, return_client=True)

    def disconnect(self) -> Any:
        if is_force_remote_data():
            return _load_remote_module().disconnect()
        with self._xtbridge_lock:
            self._xtbridge_synced_key = None
            if self._xtbridge_native is None:
                return None
            return self._xtbridge_native.disconnect()

    def __getattr__(self, name: str) -> Any:
        if is_force_remote_data():
            return getattr(_load_remote_module(), name)
        attr = getattr(self._xtbridge_ensure_native(), name)
        if (
            not callable(attr)
            or isinstance(attr, (type, types.ModuleType))
            or name in _LOCAL_NO_CONNECT_FUNCS
        ):
            return attr

        with self._xtbridge_lock:
            cached = self._xtbridge_wrapped.get(name)
            if cached is not None and cached[0] is attr:
                return cached[1]

            @functools.wraps(attr)
            def _wrapped(*args: Any, **kwargs: Any) -> Any:
                self._xtbridge_sync(force_reconnect=False, return_client=False)
                return attr(*args, **kwargs)

            self._xtbridge_wrapped[name] = (attr, _wrapped)
            return _wrapped

    def __setattr__(self, name: str, value: Any) -> None:
        if name.startswith("_xtbridge_") or name in _MODULE_META_ATTRS:
            object.__setattr__(self, name, value)
            return
        setattr(self._xtbridge_target(), name, value)

    def __delattr__(self, name: str) -> None:
        delattr(self._xtbridge_target(), name)

    def __dir__(self) -> list[str]:
        return sorted(set(dir(self._xtbridge_target())) | {"connect", "reconnect", "disconnect"})


if sys.platform == "win32":
    native_mod = None if is_force_remote_data() else _import_native_xtdata()
    sys.modules[__name__] = _NativeXtDataProxy(
        native_mod,
        name=__name__,
        spec=__spec__,
        file=__file__,
        package=__package__,
    )
else:
    sys.modules[__name__] = _load_remote_module()

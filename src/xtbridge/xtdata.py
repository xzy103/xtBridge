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


class _NativeXtDataProxy(types.ModuleType):
    """Windows 本地原生 ``xtquant.xtdata`` 薄代理，统一接入 ``xtbridge.connect`` 配置。"""

    def __init__(
        self,
        native: types.ModuleType,
        *,
        name: str,
        spec: Any,
        file: str | None,
        package: str | None,
    ) -> None:
        super().__init__(name, getattr(native, "__doc__", None))
        self.__spec__ = spec
        self.__file__ = file
        self.__package__ = package
        self._xtbridge_native: Any = native
        self._xtbridge_lock = threading.RLock()
        self._xtbridge_synced_key: tuple[str, int] | None = None
        self._xtbridge_wrapped: dict[str, tuple[Any, Callable[..., Any]]] = {}

    def _xtbridge_sync(self, *, force_reconnect: bool, return_client: bool) -> Any:
        with self._xtbridge_lock:
            spec_ip, spec_port = resolve_native_data_spec()
            cur_key = (spec_ip, spec_port)
            prev_key = self._xtbridge_synced_key
            if force_reconnect or (prev_key is not None and prev_key != cur_key):
                client = self._xtbridge_native.reconnect(spec_ip, spec_port, True)
            elif prev_key is None or return_client:
                client = self._xtbridge_native.connect(spec_ip, spec_port, True)
            else:
                return None
            self._xtbridge_synced_key = cur_key
            return client

    def _xtbridge_remote_module(self) -> types.ModuleType:
        from . import _xtdata_remote

        return _xtdata_remote

    def connect(
        self,
        ip: str = "",
        port: Any = None,
        remember_if_success: bool = True,
    ) -> Any:
        if is_force_remote_data():
            return self._xtbridge_remote_module().connect(ip, port, remember_if_success)
        del ip, port, remember_if_success
        return self._xtbridge_sync(force_reconnect=False, return_client=True)

    def reconnect(
        self,
        ip: str = "",
        port: Any = None,
        remember_if_success: bool = True,
    ) -> Any:
        if is_force_remote_data():
            return self._xtbridge_remote_module().reconnect(ip, port, remember_if_success)
        del ip, port, remember_if_success
        return self._xtbridge_sync(force_reconnect=True, return_client=True)

    def disconnect(self) -> Any:
        if is_force_remote_data():
            return self._xtbridge_remote_module().disconnect()
        with self._xtbridge_lock:
            self._xtbridge_synced_key = None
            return self._xtbridge_native.disconnect()

    def __getattr__(self, name: str) -> Any:
        if is_force_remote_data():
            return getattr(self._xtbridge_remote_module(), name)
        attr = getattr(self._xtbridge_native, name)
        if (
            not callable(attr)
            or isinstance(attr, (type, types.ModuleType))
            or name in _LOCAL_NO_CONNECT_FUNCS
        ):
            return attr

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
        if is_force_remote_data():
            setattr(self._xtbridge_remote_module(), name, value)
            return
        setattr(self._xtbridge_native, name, value)

    def __delattr__(self, name: str) -> None:
        if is_force_remote_data():
            delattr(self._xtbridge_remote_module(), name)
            return
        delattr(self._xtbridge_native, name)

    def __dir__(self) -> list[str]:
        target = self._xtbridge_remote_module() if is_force_remote_data() else self._xtbridge_native
        return sorted(set(dir(target)) | {"connect", "reconnect", "disconnect"})


if sys.platform == "win32":
    try:
        from xtquant import xtdata as _xtdata  # type: ignore[import-not-found]
    except ImportError as exc:
        if is_force_remote_data():
            from . import _xtdata_remote as _remote

            sys.modules[__name__] = _remote
        else:
            raise ImportError(
                "Windows 环境下 xtbridge.xtdata 仅支持直通本地原生 xtquant.xtdata，"
                "请安装 xtquant（或重新执行 pip install xtbridge）。"
            ) from exc
    else:
        sys.modules[__name__] = _NativeXtDataProxy(
            _xtdata,
            name=__name__,
            spec=__spec__,
            file=__file__,
            package=__package__,
        )
else:
    from . import _xtdata_remote as _remote

    sys.modules[__name__] = _remote

"""Pytest 全局夹具：重置 xtbridge 进程级全局状态并提供模块隔离夹具。"""

from __future__ import annotations

import sys
from collections.abc import Iterator

import pytest

import xtbridge
from xtbridge import _config, _state

_XTDATA_MODULE_NAMES = ("xtbridge.xtdata", "xtquant", "xtquant.xtdata")


@pytest.fixture(autouse=True)
def _reset_bridge_globals() -> Iterator[None]:
    _config.reset_config()
    _state.reset_instance_state()
    yield
    _config.reset_config()
    _state.reset_instance_state()


@pytest.fixture
def isolate_xtdata_modules() -> Iterator[None]:
    """隔离 ``xtbridge.xtdata`` 与 ``xtquant`` 模块缓存，用例结束后完整还原。"""
    saved_modules = {name: sys.modules.get(name) for name in _XTDATA_MODULE_NAMES}
    saved_attr = xtbridge.__dict__.pop("xtdata", None)
    sys.modules.pop("xtbridge.xtdata", None)
    try:
        yield
    finally:
        if saved_attr is None:
            xtbridge.__dict__.pop("xtdata", None)
        else:
            xtbridge.__dict__["xtdata"] = saved_attr
        for name, mod in saved_modules.items():
            if mod is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = mod

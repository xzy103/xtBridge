"""xtbridge package root.

保持零第三方依赖与零文件读取，确保可在大 QMT 受限环境中安全导入。
"""

from __future__ import annotations

import importlib
from typing import Any

from ._bootstrap import print_bootstrap
from ._config import BridgeConfig, connect, get_config

__version__ = "0.1.0"
__all__ = [
    "BridgeConfig",
    "__version__",
    "connect",
    "get_config",
    "print_bootstrap",
    "xtdata",
]


def __getattr__(name: str) -> Any:
    if name == "xtdata":
        module = importlib.import_module("xtbridge.xtdata")
        globals()["xtdata"] = module
        return module
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

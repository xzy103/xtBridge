"""xtbridge package root.

保持零第三方依赖与零文件读取，确保可在大 QMT 受限环境中安全导入。
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

from ._config import BridgeConfig, connect, get_config

if TYPE_CHECKING:
    from . import native
    from ._dry_run import MockQmt, dry_run, mock_qmt

__version__ = "0.2.1"
__all__ = [
    "BridgeConfig",
    "MockQmt",
    "__version__",
    "connect",
    "dry_run",
    "get_config",
    "mock_qmt",
    "native",
    "xtdata",
]


def __getattr__(name: str) -> Any:
    if name in ("xtdata", "native"):
        module = importlib.import_module(f"xtbridge.{name}")
        globals()[name] = module
        return module
    if name in ("dry_run", "mock_qmt", "MockQmt"):
        module = importlib.import_module("xtbridge._dry_run")
        attr = getattr(module, name)
        globals()[name] = attr
        return attr
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

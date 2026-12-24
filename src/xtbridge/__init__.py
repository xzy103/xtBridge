"""xtbridge package root.

保持零第三方依赖与零文件读取，确保可在大 QMT 受限环境中安全导入。
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

from ._bootstrap import print_bootstrap
from ._config import BridgeConfig, connect, get_config

if TYPE_CHECKING:
    from .dry_run import DryRunEnv, dry_run

__version__ = "0.1.2"
__all__ = [
    "BridgeConfig",
    "DryRunEnv",
    "__version__",
    "connect",
    "dry_run",
    "get_config",
    "print_bootstrap",
    "xtdata",
]


def __getattr__(name: str) -> Any:
    if name == "xtdata":
        module = importlib.import_module("xtbridge.xtdata")
        globals()["xtdata"] = module
        return module
    if name in ("dry_run", "DryRunEnv"):
        module = importlib.import_module("xtbridge.dry_run")
        attr = getattr(module, name)
        globals()[name] = attr
        return attr
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

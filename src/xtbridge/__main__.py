"""支持 ``python -m xtbridge bootstrap`` / ``python -m xtbridge doctor`` 调用。"""

from __future__ import annotations

from ._bootstrap import main

if __name__ == "__main__":
    raise SystemExit(main())

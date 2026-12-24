"""大 QMT 内核引导脚本模板与输出入口。

保持零第三方依赖与零文件读取，确保可在大 QMT 受限环境中安全导入。
"""

from __future__ import annotations

import sys
from collections.abc import Sequence

BOOTSTRAP_SCRIPT = r"""#coding:gbk

# --------------- 配置区 ---------------
ACCOUNT_IDS = ["你的资金账号"]  # 股票资金账号列表，支持多账号如 ["8880001", "8880002"]；纯行情实例留空 []
XTBRIDGE_VERSION = "latest"    # "" 或 "latest" 每次启动拉取最新；指定版本如 "0.1.0" 已匹配则跳过拉取
PORT = 18766                   # 交易实例默认 18766；独立行情实例建议改为 18767
API_TOKEN = ""                 # 默认留空不鉴权；跨机实盘建议设为强随机令牌
ALLOWED_IPS = []               # 允许连接的 IP 列表；[] 仅本机（等价 ["127.0.0.1"]），["0.0.0.0"] 不限制
READ_ONLY = False              # 只读模式：True 时禁止报单与撤单，适合联调与排查
# 轻量风控闸门（均为 0 或空列表表示不限制）
MAX_ORDER_VALUE = 0.0          # 单笔下单金额上限（元），如 50000.0
MAX_ORDER_VOLUME = 0           # 单笔下单股数上限，如 10000
MAX_ORDERS_PER_MINUTE = 0      # 每分钟下单次数上限，如 30
MAX_ORDERS_PER_DAY = 0         # 当日下单总次数上限，如 500
BLOCKED_CODES = []             # 禁止交易标的黑名单，如 ["600000.SH"]
# -------------------------------------

try:
    import xtbridge.kernel as _k
    _just_installed = False
except ModuleNotFoundError:
    import importlib, os, subprocess, sys
    _py = os.path.join(os.path.dirname(sys.executable), "python312", "python.exe")
    _spec = "xtbridge[kernel]" if XTBRIDGE_VERSION in ("", "latest") else f"xtbridge[kernel]=={XTBRIDGE_VERSION}"
    _res = subprocess.run(
        [_py, "-m", "pip", "install", "--no-deps", "-i", "https://pypi.tuna.tsinghua.edu.cn/simple", _spec],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=180, creationflags=subprocess.CREATE_NO_WINDOW,
    )
    if _res.returncode != 0:
        raise RuntimeError(f"xtbridge 安装失败:\n{_res.stderr[-1000:]}")
    importlib.invalidate_caches()
    import xtbridge.kernel as _k
    _just_installed = True

_k.mount(
    globals(),
    account_ids=ACCOUNT_IDS,
    version=XTBRIDGE_VERSION,
    port=PORT,
    token=API_TOKEN,
    allowed_ips=ALLOWED_IPS,
    read_only=READ_ONLY,
    max_order_value=MAX_ORDER_VALUE,
    max_order_volume=MAX_ORDER_VOLUME,
    max_orders_per_minute=MAX_ORDERS_PER_MINUTE,
    max_orders_per_day=MAX_ORDERS_PER_DAY,
    blocked_codes=BLOCKED_CODES,
    skip_upgrade=_just_installed,
)
"""


def print_bootstrap() -> None:
    """打印大 QMT 内核引导脚本内容与粘贴指引。"""
    print(
        "请复制以下内容，粘贴到大 QMT 新建的空白 Python 策略中。\n"
        "填写 ACCOUNT_IDS 后保存，在实盘页启动并设为随软件自启。\n"
        "\n"
        "==================== 复制开始 ====================\n"
        f"{BOOTSTRAP_SCRIPT.rstrip()}\n"
        "==================== 复制结束 ===================="
    )


def main(argv: Sequence[str] | None = None) -> int:
    """CLI 入口：``xtbridge bootstrap`` / ``xtbridge doctor`` / ``xtbridge dry-run``。"""
    args = list(sys.argv[1:] if argv is None else argv)
    if args in ([], ["bootstrap"]):
        print_bootstrap()
        return 0
    if args[0] == "doctor":
        from ._doctor import run_doctor

        return run_doctor(args[1:])
    if args[0] == "dry-run":
        from .dry_run import run_dry_run

        return run_dry_run(args[1:])
    if args in (["-h"], ["--help"]):
        print(
            "用法:\n"
            "  xtbridge bootstrap            打印大 QMT 内核引导脚本\n"
            "  xtbridge doctor [选项]        检查内核连通性、安全配置与运行健康状态\n"
            "  xtbridge dry-run [选项]       启动离线仿真大 QMT 网关"
        )
        return 0
    print(
        f"未知参数: {' '.join(args)}（用法: xtbridge bootstrap | xtbridge doctor | xtbridge dry-run）",
        file=sys.stderr,
    )
    return 2

"""大 QMT 内核引导脚本模板与输出入口。

保持零第三方依赖与零文件读取，确保可在大 QMT 受限环境中安全导入。
"""

from __future__ import annotations

import sys
from collections.abc import Sequence

BOOTSTRAP_SCRIPT = r"""#coding:gbk

# --------------- 配置区 ---------------
ACCOUNT_IDS = ["你的资金账号"]  # 股票资金账号列表，支持多账号如 ["8880001", "8880002"]；纯行情或原生热重载实例留空 []
XTBRIDGE_VERSION = "latest"    # "" 或 "latest" 每次启动拉取最新；指定版本如 "0.1.0" 已匹配则跳过拉取
PORT = 18766                   # 交易实例默认 18766；独立行情实例建议 18767；原生热重载实例建议独立端口如 18768
API_TOKEN = ""                 # 默认留空不鉴权；跨机实盘建议设为强随机令牌；开启原生热重载且非本机访问时必填
ALLOWED_IPS = []               # 允许连接的 IP 列表；[] 仅本机，["0.0.0.0"] 不限制
READ_ONLY = False              # 只读模式：True 时禁止报单与撤单（原生策略下单也会拦截）
ENABLE_NATIVE = False          # 大 QMT 原生代码热重载开关
# 轻量风控闸门（0 表示不限制）
MAX_ORDER_VALUE = 0.0          # 单笔下单金额上限（元），如 50000.0
MAX_ORDER_VOLUME = 0           # 单笔下单股数上限，如 10000
MAX_ORDERS_PER_MINUTE = 0      # 每分钟下单次数上限，如 30
MAX_ORDERS_PER_DAY = 0         # 当日下单总次数上限，如 500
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
    enable_native=ENABLE_NATIVE,
    max_order_value=MAX_ORDER_VALUE,
    max_order_volume=MAX_ORDER_VOLUME,
    max_orders_per_minute=MAX_ORDERS_PER_MINUTE,
    max_orders_per_day=MAX_ORDERS_PER_DAY,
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


_CLI_USAGE = (
    "用法:\n"
    "  xtbridge bootstrap            打印大 QMT 内核引导脚本\n"
    "  xtbridge doctor [选项]        检查内核连通性、安全配置与运行健康状态\n"
    "  xtbridge dry-run [选项]       启动离线仿真大 QMT 网关\n"
    "  xtbridge native <子命令>      大 QMT 原生代码热重载（watch/push/shell/invoke/status/reset）"
)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI 入口：``xtbridge bootstrap`` / ``doctor`` / ``dry-run`` / ``native``。"""
    args = list(sys.argv[1:] if argv is None else argv)
    match args:
        case [] | ["bootstrap"]:
            print_bootstrap()
            return 0
        case ["doctor", *rest]:
            from ._doctor import run_doctor

            return run_doctor(rest)
        case ["dry-run", *rest]:
            from .dry_run import run_dry_run

            return run_dry_run(rest)
        case ["native", *rest]:
            from .native.cli import run_native_cli

            return run_native_cli(rest)
        case ["-h" | "--help"]:
            print(_CLI_USAGE)
            return 0
        case _:
            print(
                f"未知参数: {' '.join(args)}"
                "（用法: xtbridge bootstrap | xtbridge doctor | xtbridge dry-run | xtbridge native）",
                file=sys.stderr,
            )
            return 2

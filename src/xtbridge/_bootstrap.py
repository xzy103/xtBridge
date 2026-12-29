"""大 QMT 内核引导脚本模板与输出入口。

保持零第三方依赖与零文件读取，确保可在大 QMT 受限环境中安全导入。
"""

from __future__ import annotations

import sys
from collections.abc import Sequence

from . import __version__

BOOTSTRAP_SCRIPT = r"""#coding:gbk

# --------------- 配置区 ---------------
ACCOUNT_IDS = ["你的资金账号"]  # 股票资金账号列表，支持多账号
XTBRIDGE_VERSION = "latest"    # "latest" 每次启动拉取最新；指定版本如 "0.2.0" 已匹配则跳过拉取
PORT = 18766                   # 监听端口；同一大 QMT 内可并行多个内核实例 PORT 不能相同
API_TOKEN = ""                 # 默认留空不鉴权；跨机访问强烈建议设为强随机令牌
ALLOWED_IPS = ["127.0.0.1"]    # 允许连接的 IP 列表；默认仅本机，["0.0.0.0"] 不限制，不能为空
READ_ONLY = False              # 只读模式：True 时禁止报单与撤单
# -------------------------------------

try:
    import xtbridge.kernel as _k
    _just_installed = False
except ModuleNotFoundError:
    import importlib, os, subprocess, sys
    _ver = XTBRIDGE_VERSION.strip() if isinstance(XTBRIDGE_VERSION, str) else ""
    if not _ver:
        raise ValueError('XTBRIDGE_VERSION 不能为空，请设为 "latest" 或具体版本号（如 "0.2.0"）')
    _py = os.path.join(os.path.dirname(sys.executable), "python312", "python.exe")
    _spec = "xtbridge[kernel]" if _ver == "latest" else f"xtbridge[kernel]=={_ver}"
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
    skip_upgrade=_just_installed,
)
"""


def _print_bootstrap() -> None:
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
    "  xtbridge -v, --version        打印当前版本号\n"
    "  xtbridge -h, --help           打印命令帮助信息"
)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI 入口：``xtbridge bootstrap`` / ``doctor`` / ``dry-run`` / ``--version``。"""
    args = list(sys.argv[1:] if argv is None else argv)
    match args:
        case [] | ["bootstrap"]:
            _print_bootstrap()
            return 0
        case ["doctor", *rest]:
            from ._doctor import run_doctor

            return run_doctor(rest)
        case ["dry-run", *rest]:
            from ._dry_run import run_dry_run

            return run_dry_run(rest)
        case ["-v" | "--version"]:
            print(f"xtbridge {__version__}")
            return 0
        case ["-h" | "--help"]:
            print(_CLI_USAGE)
            return 0
        case _:
            print(
                f"未知参数: {' '.join(args)}"
                "（用法: xtbridge bootstrap | xtbridge doctor | xtbridge dry-run | xtbridge --version）",
                file=sys.stderr,
            )
            return 2

"""大 QMT 内核引导脚本模板与输出入口。

保持零第三方依赖与零文件读取，确保可在大 QMT 受限环境中安全导入。
"""

from __future__ import annotations

import sys
from collections.abc import Sequence

BOOTSTRAP_SCRIPT = r"""#coding:gbk

# --------------- 配置区 ---------------
ACCOUNT_ID = "你的资金账号"     # 交易实例必填；单独开纯 xtdata 行情实例时留空 ""
XTBRIDGE_VERSION = "latest"    # "" 或 "latest" 每次启动拉取最新；指定版本如 "0.1.0" 已匹配则跳过拉取
HOST = "127.0.0.1"             # 仅本机用 "127.0.0.1"；局域网跨机改为 "0.0.0.0" 或本机局域网 IP
PORT = 18766                   # 交易实例默认 18766；独立行情实例建议改为 18767
API_TOKEN = ""                 # 默认留空不鉴权；跨机实盘建议设为强随机令牌
ALLOWED_IPS = []               # 默认空不限制；跨机实盘建议填策略机 IP，如 ["127.0.0.1", "192.168.31.100"]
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
    account_id=ACCOUNT_ID,
    version=XTBRIDGE_VERSION,
    host=HOST,
    port=PORT,
    token=API_TOKEN,
    allowed_ips=ALLOWED_IPS,
    skip_upgrade=_just_installed,
)
"""


def print_bootstrap() -> None:
    """打印大 QMT 内核引导脚本内容与粘贴指引。"""
    print(
        "请复制以下内容，粘贴到大 QMT 新建的空白 Python 策略中。\n"
        "填写 ACCOUNT_ID 后保存，在实盘页启动并设为随软件自启。\n"
        "\n"
        "==================== 复制开始 ====================\n"
        f"{BOOTSTRAP_SCRIPT.rstrip()}\n"
        "==================== 复制结束 ===================="
    )


def main(argv: Sequence[str] | None = None) -> int:
    """CLI 入口：``xtbridge bootstrap`` / ``python -m xtbridge bootstrap``。"""
    args = list(sys.argv[1:] if argv is None else argv)
    if args in ([], ["bootstrap"]):
        print_bootstrap()
        return 0
    if args in (["-h"], ["--help"]):
        print("用法: xtbridge bootstrap")
        print("打印大 QMT 内核引导脚本，直接复制粘贴到大 QMT 新建的空白 Python 策略中。")
        return 0
    print(f"未知参数: {' '.join(args)}（用法: xtbridge bootstrap）", file=sys.stderr)
    return 2

"""``xtbridge native`` 命令行入口（watch / push / shell / invoke / status / reset）。"""

from __future__ import annotations

import argparse
import contextlib
import json
import sys
from collections.abc import Sequence

from ..client import BridgeError
from .client import DEFAULT_NATIVE_PORT, NativeClient
from .watcher import NativeWatcher


def _add_conn_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--ip",
        default=None,
        help="大 QMT 主机 IP（默认读取 XTBRIDGE_IP 或 127.0.0.1）",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help=f"大 QMT 原生热重载内核端口（默认读取 XTBRIDGE_NATIVE_PORT 或 {DEFAULT_NATIVE_PORT}）",
    )
    parser.add_argument(
        "--token",
        default=None,
        help="鉴权令牌（默认读取 XTBRIDGE_TOKEN）",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=15.0,
        help="HTTP 请求超时秒数（默认 15.0）",
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="xtbridge native",
        description="大 QMT 原生代码（ContextInfo）热重载与远程编码工具。",
    )
    sub = parser.add_subparsers(dest="command")

    p_watch = sub.add_parser(
        "watch", help="监听本地文件/目录保存变更并自动热重载，同时输出实时日志"
    )
    p_watch.add_argument("target", help="策略 .py 文件或项目目录路径")
    p_watch.add_argument("--entry", default="", help="多文件目录时的入口模块或文件名")
    p_watch.add_argument(
        "--reinit",
        action="store_true",
        help="每次热重载均重新调用 init(ContextInfo)（默认仅热替换函数并保留 ContextInfo 状态）",
    )
    p_watch.add_argument(
        "--interval", type=float, default=0.25, help="文件轮询间隔秒数（默认 0.25）"
    )
    p_watch.add_argument("--debounce", type=float, default=0.2, help="保存防抖秒数（默认 0.2）")
    p_watch.add_argument("--no-logs", action="store_true", help="关闭远端实时日志 SSE 输出")
    _add_conn_args(p_watch)

    p_push = sub.add_parser("push", help="单次推送本地策略文件或目录到大 QMT 热重载")
    p_push.add_argument("target", help="策略 .py 文件或项目目录路径")
    p_push.add_argument("--entry", default="", help="多文件目录时的入口模块或文件名")
    p_push.add_argument(
        "--reinit",
        action="store_true",
        help="强制重新执行 init(ContextInfo)（默认首次执行 init，后续仅热替换）",
    )
    _add_conn_args(p_push)

    p_shell = sub.add_parser("shell", help="打开大 QMT 原生策略上下文交互式 REPL")
    _add_conn_args(p_shell)

    p_invoke = sub.add_parser(
        "invoke", help="手动调用远端策略中的指定入口函数（如 init / handlebar）"
    )
    p_invoke.add_argument("func", help="要调用的函数名，如 init / handlebar / on_reload")
    _add_conn_args(p_invoke)

    p_status = sub.add_parser("status", help="查看大 QMT 当前已加载原生策略状态")
    _add_conn_args(p_status)

    p_reset = sub.add_parser("reset", help="卸载大 QMT 当前原生策略并清理托管定时器")
    _add_conn_args(p_reset)

    return parser


def _make_client(ns: argparse.Namespace) -> NativeClient:
    return NativeClient(ip=ns.ip, port=ns.port, token=ns.token, timeout=ns.timeout)


def _cmd_watch(ns: argparse.Namespace) -> int:
    with contextlib.closing(_make_client(ns)) as client:
        watcher = NativeWatcher(
            client,
            ns.target,
            entry=ns.entry,
            mode="reinit" if ns.reinit else "hot",
            poll_interval=ns.interval,
            debounce=ns.debounce,
            enable_logs=not ns.no_logs,
        )
        return watcher.run()


def _cmd_push(ns: argparse.Namespace) -> int:
    with contextlib.closing(_make_client(ns)) as client:
        res = client.push(
            ns.target,
            entry=ns.entry,
            mode="reinit" if ns.reinit else "hot",
        )
    print(
        f"[OK] 部署成功 gen={res.generation} entry={res.entry} hash={res.code_hash} "
        f"files={res.files} callbacks={res.callbacks} hooks={res.hooks_called} "
        f"({res.elapsed_ms}ms)"
    )
    for line in res.output:
        print(f"  {line}")
    if res.hook_error:
        print(f"[ERROR] 钩子执行异常:\n{res.hook_error}", file=sys.stderr)
        return 1
    return 0


def _cmd_shell(ns: argparse.Namespace) -> int:
    with contextlib.closing(_make_client(ns)) as client:
        st = client.status()
        print(
            f"xtBridge Native Shell -> {client.config.base_url} "
            f"(deployed={st.get('deployed')} entry={st.get('entry') or '-'})"
        )
        print("直接输入 Python 表达式或语句执行；内置命令: :status | :invoke <fn> | :reset | :quit")
        while True:
            try:
                line = input(">>> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                return 0
            if not line:
                continue
            if line in (":q", ":quit", ":exit"):
                return 0
            if line == ":status":
                print(json.dumps(client.status(), ensure_ascii=False, indent=2))
                continue
            if line == ":reset":
                print(json.dumps(client.reset(), ensure_ascii=False, indent=2))
                continue
            if line.startswith(":invoke "):
                fn = line[len(":invoke ") :].strip()
                print(json.dumps(client.invoke(fn), ensure_ascii=False, indent=2))
                continue
            res = client.eval(line)
            for out_line in res.output:
                print(out_line)
            if res.ok:
                if res.result is not None:
                    print(res.result)
            else:
                print(res.error.rstrip(), file=sys.stderr)


def _cmd_invoke(ns: argparse.Namespace) -> int:
    with contextlib.closing(_make_client(ns)) as client:
        res = client.invoke(ns.func)
    if not res.get("ok"):
        print(res.get("error", "invoke failed"), file=sys.stderr)
        return 1
    print(f"[OK] {res.get('func')} 执行完成 ({res.get('elapsed_ms')}ms)")
    if res.get("result") is not None:
        print(res["result"])
    return 0


def _cmd_status(ns: argparse.Namespace) -> int:
    with contextlib.closing(_make_client(ns)) as client:
        print(json.dumps(client.status(), ensure_ascii=False, indent=2))
    return 0


def _cmd_reset(ns: argparse.Namespace) -> int:
    with contextlib.closing(_make_client(ns)) as client:
        res = client.reset()
    print(
        f"[OK] 已卸载策略 stopped={res.get('stopped')} "
        f"cancelled_schedules={res.get('cancelled_schedules')}"
    )
    return 0


def run_native_cli(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = list(sys.argv[1:] if argv is None else argv)
    if not args:
        parser.print_help()
        return 0
    try:
        ns = parser.parse_args(args)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    handlers = {
        "watch": _cmd_watch,
        "push": _cmd_push,
        "shell": _cmd_shell,
        "invoke": _cmd_invoke,
        "status": _cmd_status,
        "reset": _cmd_reset,
    }
    handler = handlers.get(ns.command)
    if handler is None:
        parser.print_help()
        return 2

    try:
        return handler(ns)
    except (BridgeError, FileNotFoundError, ValueError) as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1

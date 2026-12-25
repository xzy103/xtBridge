"""大 QMT 原生代码热重载与远程编码（xtbridge.native）完整单元测试。"""

from __future__ import annotations

import copy
import io
import pathlib
import threading
import time

import pytest

import xtbridge
from mock_kernel import MockQmtKernel, wait_until
from xtbridge import _bootstrap, native
from xtbridge.client import BridgeError
from xtbridge.native import (
    ContextInfo,
    NativeClient,
    NativeLogEvent,
    NativeWatcher,
    collect_source_bundle,
    passorder,
)
from xtbridge.native.cli import run_native_cli


def test_bootstrap_contains_only_enable_native_and_port_hint() -> None:
    script = _bootstrap.BOOTSTRAP_SCRIPT
    assert "ENABLE_NATIVE = False" in script
    assert "enable_native=ENABLE_NATIVE" in script
    assert "ENABLE_NATIVE_DEBUG" not in script
    assert "18768" in script
    # 保证引导脚本可无损编码为 GBK（兼容大 QMT 内置编辑器）
    script.encode("gbk")


def test_stubs_raise_outside_qmt() -> None:
    with pytest.raises(RuntimeError, match="大 QMT 原生策略环境"):
        passorder(23, 1101, "8880001", "000001.SZ", 11, 10.0, 100, "s", 1, "", ContextInfo())
    with pytest.raises(RuntimeError, match=r"ContextInfo\.get_stock_name"):
        ContextInfo().get_stock_name("000001.SZ")


def test_native_disabled_by_default() -> None:
    with (
        MockQmtKernel(account_id="", enable_native=False) as k,
        native.connect(ip=k.host, port=k.port) as client,
    ):
        ping = client.ping()
        assert "native" not in ping["capabilities"]
        assert ping["native_enabled"] is False
        with pytest.raises(BridgeError) as exc_info:
            client.status()
        assert exc_info.value.code == "NATIVE_DISABLED"


def test_security_fail_closed_on_non_loopback_without_token() -> None:
    # 允许任意 IP 但未设 API_TOKEN 时，强制拒绝启用 ENABLE_NATIVE
    with (
        MockQmtKernel(
            account_id="",
            allowed_ips=("0.0.0.0",),
            token="",
            enable_native=True,
        ) as k,
        native.connect(ip=k.host, port=k.port) as client,
    ):
        assert k.server is not None
        assert k.server.native_enabled is False
        assert "API_TOKEN" in k.server.native_disabled_reason
        health = client.health()
        assert health["native_enabled"] is False
        assert health["native"] is None
        assert "API_TOKEN" in health["native_disabled_reason"]
        with pytest.raises(BridgeError) as exc_info:
            client.push_code("def handlebar(ContextInfo): pass\n")
        assert exc_info.value.code == "NATIVE_DISABLED"

    # 指定局域网 IP 但未设 API_TOKEN 时，同样拒绝启用
    with MockQmtKernel(
        account_id="",
        allowed_ips=("127.0.0.1", "192.168.1.10"),
        token="",
        enable_native=True,
    ) as k:
        assert k.server is not None
        assert k.server.native_enabled is False

    # 非本机 IP + 配置了强 Token 时，正常启用
    with (
        MockQmtKernel(
            account_id="",
            allowed_ips=("0.0.0.0",),
            token="secret-native-token",
            enable_native=True,
        ) as k,
        native.connect(ip=k.host, port=k.port, token="secret-native-token") as client,
    ):
        assert k.server is not None
        assert k.server.native_enabled is True
        st = client.status()
        assert st["deployed"] is False


def test_atomic_hot_reload_state_preservation_and_rollback() -> None:
    code_v1 = """
from xtbridge.native import ContextInfo, get_trade_detail_data

def init(ContextInfo: ContextInfo):
    ContextInfo.counter = 10
    ContextInfo.records = []
    print("init_v1:", ContextInfo.get_stock_name("000001.SZ"))

def handlebar(ContextInfo: ContextInfo):
    ContextInfo.counter += 1
    ContextInfo.records.append(("v1", ContextInfo.barpos, ContextInfo.counter))
"""
    code_v2 = """
from xtbridge.native import ContextInfo

def init(ContextInfo: ContextInfo):
    ContextInfo.counter = 999

def on_reload(ContextInfo: ContextInfo):
    ContextInfo.reloaded_flag = True

def handlebar(ContextInfo: ContextInfo):
    ContextInfo.counter += 10
    ContextInfo.records.append(("v2", ContextInfo.barpos, ContextInfo.counter))
"""
    broken_syntax = "def handlebar(ContextInfo):\n    return (\n"

    with (
        MockQmtKernel(account_id="", enable_native=True) as k,
        native.connect(ip=k.host, port=k.port) as client,
    ):
        res1 = client.push_code(code_v1, entry="strat", path=r"C:\ws\strat.py")
        assert res1.generation == 1
        assert "init" in res1.hooks_called
        assert res1.output == ["init_v1: 名称_000001.SZ"]

        k.emit_handlebar(barpos=1)
        assert k.ctx.__dict__["counter"] == 11
        assert k.ctx.__dict__["records"] == [("v1", 1, 11)]

        # 验证真实 ContextInfo 未被挂入不可 deepcopy 对象（避开大 QMT __deepcopy__ 陷阱）
        cloned = copy.deepcopy(k.ctx)
        assert cloned.__dict__["counter"] == 11

        # 推送语法错误代码：应报错且保留 v1 继续运行
        with pytest.raises(BridgeError) as err_info:
            client.push_code(broken_syntax, entry="strat", path=r"C:\ws\strat.py")
        assert err_info.value.code == "NATIVE_SYNTAX_ERROR"
        k.emit_handlebar(barpos=2)
        assert k.ctx.__dict__["counter"] == 12

        # 热替换 v2：保留 ContextInfo.counter，触发 on_reload 而不重跑 init
        res2 = client.push_code(code_v2, entry="strat", path=r"C:\ws\strat.py", mode="hot")
        assert res2.generation == 2
        assert res2.hooks_called == ["on_reload"]
        assert k.ctx.__dict__["reloaded_flag"] is True
        k.emit_handlebar(barpos=3)
        assert k.ctx.__dict__["counter"] == 22

        # reinit 模式：重跑 init 重置状态
        res3 = client.push_code(code_v2, entry="strat", path=r"C:\ws\strat.py", mode="reinit")
        assert res3.hooks_called == ["init"]
        assert k.ctx.__dict__["counter"] == 999


def test_convenient_import_and_read_only_guard() -> None:
    strategy_code = """
from xtbridge.native import ContextInfo, passorder, get_trade_detail_data

def init(ContextInfo: ContextInfo):
    ContextInfo.acct_count = len(get_trade_detail_data("8880001", "STOCK", "account"))

def place(ContextInfo: ContextInfo):
    return passorder(23, 1101, "8880001", "000001.SZ", 11, 10.0, 100, "s1", 1, "r1", ContextInfo)
"""
    # READ_ONLY=False 时，免 TYPE_CHECKING 导入的 passorder 直接调用大 QMT 真实函数且自动解包代理
    with (
        MockQmtKernel(account_id="8880001", read_only=False, enable_native=True) as k,
        native.connect(ip=k.host, port=k.port) as client,
    ):
        client.push_code(strategy_code, entry="trade_strat")
        assert k.ctx.__dict__["acct_count"] == 1
        inv = client.invoke("place")
        assert inv["ok"] is True
        assert len(k.passorder_calls) == 1
        assert k.passorder_calls[0]["stock_code"] == "000001.SZ"

    # READ_ONLY=True 时，拦截原生下单并抛 PermissionError
    with (
        MockQmtKernel(account_id="8880001", read_only=True, enable_native=True) as k,
        native.connect(ip=k.host, port=k.port) as client,
    ):
        client.push_code(strategy_code, entry="trade_strat")
        inv = client.invoke("place")
        assert inv["ok"] is False
        assert "READ_ONLY" in inv["error"]
        assert len(k.passorder_calls) == 0


def test_multifile_memory_import_and_multi_port_isolation(tmp_path: pathlib.Path) -> None:
    dir_a = tmp_path / "strat_a"
    (dir_a / "pkg").mkdir(parents=True)
    (dir_a / "pkg" / "__init__.py").write_text("from .math_util import factor\n", encoding="utf-8")
    (dir_a / "pkg" / "math_util.py").write_text("def factor():\n    return 10\n", encoding="utf-8")
    (dir_a / "utils.py").write_text("TAG = 'A_V1'\n", encoding="utf-8")
    (dir_a / "main.py").write_text(
        "import utils\n"
        "from pkg import factor\n"
        "def handlebar(ContextInfo):\n"
        "    ContextInfo.res = (utils.TAG, factor())\n",
        encoding="utf-8",
    )

    dir_b = tmp_path / "strat_b"
    dir_b.mkdir(parents=True)
    (dir_b / "utils.py").write_text("TAG = 'B_ONLY'\n", encoding="utf-8")
    (dir_b / "main.py").write_text(
        "import utils\ndef handlebar(ContextInfo):\n    ContextInfo.res = utils.TAG\n",
        encoding="utf-8",
    )

    with (
        MockQmtKernel(account_id="", enable_native=True) as ka,
        MockQmtKernel(account_id="", enable_native=True) as kb,
        native.connect(ip=ka.host, port=ka.port) as ca,
        native.connect(ip=kb.host, port=kb.port) as cb,
    ):
        ca.push(dir_a)
        cb.push(dir_b)
        ka.emit_handlebar()
        kb.emit_handlebar()
        assert ka.ctx.__dict__["res"] == ("A_V1", 10)
        assert kb.ctx.__dict__["res"] == "B_ONLY"

        # 更新 A 的子模块并热重载，确认 B 不受影响
        (dir_a / "utils.py").write_text("TAG = 'A_V2'\n", encoding="utf-8")
        (dir_a / "pkg" / "math_util.py").write_text(
            "def factor():\n    return 25\n", encoding="utf-8"
        )
        ca.push(dir_a)
        ka.emit_handlebar()
        kb.emit_handlebar()
        assert ka.ctx.__dict__["res"] == ("A_V2", 25)
        assert kb.ctx.__dict__["res"] == "B_ONLY"


def test_run_time_trampoline_dedup_and_schedule_run_cleanup() -> None:
    code_v1 = """
import datetime

def init(ContextInfo):
    ContextInfo.hits = []
    ContextInfo.run_time("my_timer", "500nMilliSecond", "2026-01-01 00:00:00", "SH")
    ContextInfo.run_time("my_timer", "500nMilliSecond", "2026-01-01 00:00:00", "SH")
    ContextInfo.sched_key = ContextInfo.schedule_run(
        on_sched,
        datetime.datetime.now(),
        repeat_times=5,
        name="s1",
    )

def my_timer(ContextInfo):
    ContextInfo.hits.append("v1")

def on_sched(ContextInfo):
    ContextInfo.hits.append("sched_v1")
"""
    code_v2 = """
def init(ContextInfo):
    ContextInfo.run_time("my_timer", "500nMilliSecond", "2026-01-01 00:00:00", "SH")

def my_timer(ContextInfo):
    ContextInfo.hits.append("v2")
"""
    with (
        MockQmtKernel(account_id="", enable_native=True) as k,
        native.connect(ip=k.host, port=k.port) as client,
    ):
        client.push_code(code_v1, entry="timer_strat")
        # 重复注册两次 run_time，底层只应注册一次
        user_rt_calls = [c for c in k.ctx.run_time_calls if c[0] == "my_timer"]
        assert len(user_rt_calls) == 1
        assert len(k.ctx.scheduled_runs) == 1

        assert k.fire_run_time("my_timer") == 1
        assert k.ctx.__dict__["hits"] == ["v1"]

        # reinit 热重载后：run_time 幂等不叠加，Trampoline 路由到 v2；旧 schedule_run 自动取消
        res2 = client.push_code(code_v2, entry="timer_strat", mode="reinit")
        assert res2.cancelled_schedules == 1
        assert len(k.ctx.scheduled_runs) == 0
        user_rt_calls = [c for c in k.ctx.run_time_calls if c[0] == "my_timer"]
        assert len(user_rt_calls) == 1

        assert k.fire_run_time("my_timer") == 1
        assert k.ctx.__dict__["hits"] == ["v1", "v2"]

        # reset 卸载策略后，触发旧 Trampoline 应安全 no-op
        client.reset()
        assert k.fire_run_time("my_timer") == 1
        assert k.ctx.__dict__["hits"] == ["v1", "v2"]


def test_eval_traceback_linecache_and_sse_logs() -> None:
    bad_bar_path = r"C:\virtual_proj\bad_bar.py"
    code = """
def init(ContextInfo):
    ContextInfo.x = 42
    print("hello_from_init")

def handlebar(ContextInfo):
    print("bar_running", ContextInfo.barpos)
    boom = 1 / 0
    return boom
"""
    received: list[NativeLogEvent] = []
    with (
        MockQmtKernel(account_id="", enable_native=True) as k,
        native.connect(ip=k.host, port=k.port) as client,
    ):
        stream = client.start_log_stream(received.append)
        try:
            assert stream.wait_connected(timeout=2.0)
            client.push_code(code, entry="bad_bar", path=bad_bar_path)
            k.emit_handlebar(barpos=7)

            assert wait_until(
                lambda: any("ZeroDivisionError" in ev.text for ev in received),
                timeout=2.0,
            )
            assert any(ev.text == "hello_from_init" for ev in received)
            assert any(ev.text == "bar_running 7" for ev in received)
            err_ev = next(ev for ev in received if "ZeroDivisionError" in ev.text)
            # 验证内存 linecache 使 traceback 包含真实源码行与本地路径
            assert bad_bar_path in err_ev.text
            assert "boom = 1 / 0" in err_ev.text

            # eval 表达式与语句
            ev1 = client.eval("ContextInfo.x * 2")
            assert ev1.ok is True
            assert ev1.result == "84"
            ev2 = client.eval("print('from_eval', ContextInfo.x)")
            assert ev2.ok is True
            assert ev2.output == ["from_eval 42"]
        finally:
            stream.stop()


def test_watcher_auto_reload_and_kernel_restart_recovery(tmp_path: pathlib.Path) -> None:
    strat_file = tmp_path / "my_strat.py"
    strat_file.write_text(
        "def init(ContextInfo):\n    ContextInfo.ver = 1\n",
        encoding="utf-8",
    )

    with (
        MockQmtKernel(account_id="", enable_native=True) as k,
        native.connect(ip=k.host, port=k.port) as client,
    ):
        buf = io.StringIO()
        watcher = NativeWatcher(
            client,
            strat_file,
            poll_interval=0.05,
            debounce=0.05,
            enable_logs=True,
            out=buf,
        )
        th = threading.Thread(target=watcher.run, daemon=True)
        th.start()
        try:
            assert wait_until(lambda: watcher.push_count >= 1, timeout=3.0)
            assert k.ctx.__dict__["ver"] == 1

            # 修改文件触发自动热重载
            time.sleep(0.05)
            strat_file.write_text(
                "def init(ContextInfo):\n    ContextInfo.ver = 2\n"
                "def on_reload(ContextInfo):\n    ContextInfo.ver = 20\n",
                encoding="utf-8",
            )
            assert wait_until(lambda: watcher.push_count >= 2, timeout=3.0)
            assert k.ctx.__dict__["ver"] == 20

            # 模拟大 QMT 内核重启：watcher 通过 SSE boot_id 变更自动重新推送
            prev_pushes = watcher.push_count
            k.restart_kernel(keep_port=True)
            assert wait_until(lambda: watcher.push_count > prev_pushes, timeout=5.0)
            assert k.ctx.__dict__["ver"] == 2
        finally:
            watcher.stop()
            th.join(timeout=3.0)


def test_cli_push_status_invoke_reset_and_bundle_collection(tmp_path: pathlib.Path) -> None:
    strat = tmp_path / "demo.py"
    strat.write_text(
        "def init(ContextInfo):\n    ContextInfo.val = 1\n"
        "def handlebar(ContextInfo):\n    ContextInfo.val += 1\n",
        encoding="utf-8",
    )
    files, entry = collect_source_bundle(strat)
    assert entry == "demo"
    assert "demo" in files

    with MockQmtKernel(account_id="", enable_native=True) as k:
        assert run_native_cli(["push", str(strat), "--ip", k.host, "--port", str(k.port)]) == 0
        assert run_native_cli(["invoke", "handlebar", "--ip", k.host, "--port", str(k.port)]) == 0
        assert k.ctx.__dict__["val"] == 2
        assert run_native_cli(["status", "--ip", k.host, "--port", str(k.port)]) == 0
        assert run_native_cli(["reset", "--ip", k.host, "--port", str(k.port)]) == 0
        assert isinstance(xtbridge.native.connect(ip=k.host, port=k.port), NativeClient)


def test_error_circuit_breaker_and_recovery_on_redeploy() -> None:
    with (
        MockQmtKernel(account_id="", enable_native=True) as k,
        native.connect(ip=k.host, port=k.port) as client,
    ):
        assert k.server is not None and k.server.native_runner is not None
        k.server.native_runner._error_circuit_threshold = 3
        client.push_code("def handlebar(ContextInfo):\n    1 / 0\n")
        for _ in range(4):
            k.emit_handlebar()
        st = client.status()
        assert st["circuit_open"] is True
        assert st["consecutive_errors"] == 3

        # 修复后热重载自动解除熔断
        client.push_code("def handlebar(ContextInfo):\n    ContextInfo.ok = True\n")
        k.emit_handlebar()
        st2 = client.status()
        assert st2["circuit_open"] is False
        assert k.ctx.__dict__["ok"] is True

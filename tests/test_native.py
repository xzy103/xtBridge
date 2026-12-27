"""大 QMT 原生代码热重载、脚本自推送、回测 Pull 与远程调试（xtbridge.native）全链路测试。"""

from __future__ import annotations

import copy
import io
import json
import pathlib
import runpy
import socket
import sys
import threading
import time
from typing import Any

import pytest

import xtbridge
from mock_kernel import MockContextInfo, MockQmtKernel, MockQmtOrder, wait_until
from xtbridge import _bootstrap, native
from xtbridge._xtdata_remote import RemoteXtData
from xtbridge.client import BridgeError
from xtbridge.kernel import mount, mount_pull
from xtbridge.native import ContextInfo, passorder, snapshot
from xtbridge.native._client import (
    DEFAULT_NATIVE_PORT,
    DEFAULT_PULL_PORT,
    NativeClient,
    collect_source_bundle,
    resolve_native_config,
)
from xtbridge.native._pull_server import NativePullServer
from xtbridge.native._watcher import NativeWatcher


def _dap_send(sock: socket.socket, payload: dict[str, Any]) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    frame = f"Content-Length: {len(body)}\r\n\r\n".encode("ascii") + body
    sock.sendall(frame)


def _dap_recv(sock: socket.socket, buf: bytearray, timeout: float = 3.0) -> dict[str, Any]:
    sock.settimeout(timeout)
    while True:
        hdr_end = buf.find(b"\r\n\r\n")
        if hdr_end != -1:
            hdr = buf[:hdr_end].decode("ascii", errors="replace")
            length = 0
            for line in hdr.split("\r\n"):
                if line.lower().startswith("content-length:"):
                    length = int(line.split(":", 1)[1].strip())
            total = hdr_end + 4 + length
            if len(buf) >= total:
                raw = bytes(buf[hdr_end + 4 : total])
                del buf[:total]
                return json.loads(raw.decode("utf-8"))
        chunk = sock.recv(65536)
        assert chunk, "DAP socket closed unexpectedly"
        buf.extend(chunk)


def _dap_recv_until(
    sock: socket.socket,
    buf: bytearray,
    predicate: Any,
    timeout: float = 3.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        msg = _dap_recv(sock, buf, timeout=max(0.2, deadline - time.monotonic()))
        if predicate(msg):
            return msg
    raise AssertionError("timed out waiting for expected DAP message")


def test_unified_bootstrap_and_minimal_native_surface() -> None:
    script = _bootstrap.BOOTSTRAP_SCRIPT
    assert "ENABLE_NATIVE" not in script
    assert "ENABLE_NATIVE_DEBUG" not in script
    assert "PORT = 18766" in script
    # 保证引导脚本可无损编码为 GBK（兼容大 QMT 内置编辑器）
    script.encode("gbk")

    # CLI 不再单独暴露 xtbridge native 子命令
    assert _bootstrap.main(["native", "status"]) == 2

    # 公开接口仅保留极简脚本入口 run、snapshot 与大 QMT 静态类型存根，不再暴露 Python API 客户端
    assert hasattr(native, "run")
    assert hasattr(native, "snapshot")
    assert not hasattr(native, "connect")
    assert not hasattr(native, "NativeClient")
    assert not hasattr(native, "push")
    assert not hasattr(native, "watch")
    assert not hasattr(native, "eval_code")


def test_stubs_raise_outside_qmt() -> None:
    with pytest.raises(RuntimeError, match="大 QMT 原生策略环境"):
        passorder(23, 1101, "8880001", "000001.SZ", 11, 10.0, 100, "s", 1, "", ContextInfo())
    with pytest.raises(RuntimeError, match=r"ContextInfo\.get_stock_name"):
        ContextInfo().get_stock_name("000001.SZ")
    with pytest.raises(RuntimeError, match="snapshot"):
        snapshot({"x": 1})


def test_unified_security_policy_matches_trader_kernel() -> None:
    # 1. 默认仅本机，原生能力直接可用（无需任何 ENABLE_NATIVE 开关）
    with (
        MockQmtKernel(account_id="") as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        ping = client.ping()
        assert ping["capabilities"] == ["xtdata", "native"]
        assert client.status()["deployed"] is False

    # 2. ALLOWED_IPS=["0.0.0.0"] 无 token 时采用与交易内核一致的策略：告警但不拒绝启用
    with (
        MockQmtKernel(account_id="", allowed_ips=("0.0.0.0",), token="") as k_open,
        NativeClient(ip=k_open.host, port=k_open.port) as client,
    ):
        assert k_open.server is not None
        assert k_open.server.insecure_open is True
        with pytest.warns(RuntimeWarning, match="ALLOWED_IPS"):
            ping = client.ping()
        assert ping["insecure_open"] is True
        assert client.status()["deployed"] is False

    # 3. 配置了 API_TOKEN 时强制校验 X-Bridge-Token
    with (
        MockQmtKernel(account_id="", allowed_ips=("0.0.0.0",), token="sec-tok") as k_tok,
        NativeClient(ip=k_tok.host, port=k_tok.port, token="wrong") as bad_client,
        NativeClient(ip=k_tok.host, port=k_tok.port, token="sec-tok") as ok_client,
    ):
        with pytest.raises(BridgeError) as exc_info:
            bad_client.status()
        assert exc_info.value.code == "UNAUTHORIZED"
        assert ok_client.status()["deployed"] is False


def test_accounts_ignored_when_used_as_data_or_native_kernel(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # 1. 配置了 ACCOUNT_IDS 但用作数据内核：正常提供行情且不触发共用告警，doctor 不误报未就绪账号
    monkeypatch.setattr(sys, "platform", "linux")
    with (
        MockQmtKernel(account_id="8880001") as trade_k,
        MockQmtKernel(account_id="9999999", initial_status="未登录") as data_k,
    ):
        xtbridge.connect(ip=trade_k.host, trade_port=trade_k.port, data_port=data_k.port)
        remote = RemoteXtData(enable_hello_getter=lambda: False)
        try:
            remote.connect()
            ticks = remote.get_full_tick(["600000.SH"])
            assert "600000.SH" in ticks
            assert data_k.server is not None
            assert data_k.server.trader_active is False
            assert data_k.server._shared_warned is False
        finally:
            remote.disconnect()

        rc = _bootstrap.main(
            [
                "doctor",
                "--ip",
                trade_k.host,
                "--trade-port",
                str(trade_k.port),
                "--data-port",
                str(data_k.port),
            ]
        )
        out = capsys.readouterr().out
        assert rc == 0
        assert "失败 0 项" in out
        assert "存在尚未完成恢复就绪的账号" not in out

    # 2. 配置了 ACCOUNT_IDS 但用作 Native 热重载内核：自动忽略 miniQMT 交易回调，仅分发原生策略
    with (
        MockQmtKernel(account_id="8880001") as native_k,
        NativeClient(ip=native_k.host, port=native_k.port) as client,
    ):
        client.push_bundle(
            {
                "s": {
                    "path": "s.py",
                    "code": (
                        "def init(ContextInfo):\n"
                        "    ContextInfo.seen_orders = []\n"
                        "def order_callback(ContextInfo, orderInfo):\n"
                        "    ContextInfo.seen_orders.append(orderInfo.m_strOrderSysID)\n"
                    ),
                }
            },
            entry="s",
        )
        assert native_k.server is not None
        assert native_k.server.native_active is True
        assert native_k.server._trader_callbacks_active is False

        mock_ord = MockQmtOrder(
            m_strAccountID="8880001",
            m_strInstrumentID="000001",
            m_strExchangeID="SZ",
            m_strOrderSysID="SYS-99",
            m_nOpType=23,
            m_nOffsetFlag=48,
            m_nDirection=48,
            m_nOrderPriceType=50,
            m_dLimitPrice=10.0,
            m_nVolumeTotalOriginal=100,
        )
        native_k.run_on_poll_thread(
            lambda: native_k._globals["order_callback"](native_k.ctx, mock_ord)
        )
        assert native_k.ctx.__dict__["seen_orders"] == ["SYS-99"]
        # miniQMT 交易注册表未记录该委托，SSE 序号保持 0
        assert native_k.server.event_seq == 0
        assert native_k.server.registries["8880001"].orders_by_id == {}


def test_self_running_script_pushes_itself_and_noops_in_qmt(tmp_path: pathlib.Path) -> None:
    # 单文件自运行：在外部运行会推送自身并以 SystemExit(0) 退出，不执行下方大 QMT 代码；
    # 在大 QMT 内部执行时 native.run(...) 自动为空操作，正常加载下方 init / handlebar。
    with MockQmtKernel(account_id="") as k:
        strat_file = tmp_path / "my_live_strategy.py"
        strat_file.write_text(
            f"from xtbridge import native\n"
            f"from xtbridge.native import ContextInfo, snapshot\n"
            f"native.run(ip={k.host!r}, port={k.port}, watch=False)\n"
            f"\n"
            f"TOP_LEVEL_RAN_IN_QMT = True\n"
            f"\n"
            f"def init(ContextInfo: ContextInfo):\n"
            f"    ContextInfo.stock = '000001.SZ'\n"
            f"    ContextInfo.name = ContextInfo.get_stock_name(ContextInfo.stock)\n"
            f"    ContextInfo.ran_top = TOP_LEVEL_RAN_IN_QMT\n"
            f"\n"
            f"def handlebar(ContextInfo: ContextInfo):\n"
            f"    bar_val = ContextInfo.barpos * 10\n"
            f"    snapshot(locals(), 'bar_snap')\n"
            f"    ContextInfo.last_val = bar_val\n",
            encoding="utf-8",
        )

        with pytest.raises(SystemExit) as exit_info:
            runpy.run_path(str(strat_file), run_name="__main__")
        assert exit_info.value.code == 0

        assert k.ctx.__dict__["name"] == "名称_000001.SZ"
        assert k.ctx.__dict__["ran_top"] is True

        # 验证非阻塞 snapshot 探针在实时日志缓冲中产出了结构化快照事件
        k.emit_handlebar(barpos=3)
        assert k.ctx.__dict__["last_val"] == 30
        assert k.server is not None and k.server.native_runner is not None
        snap_recs = [
            rec
            for rec in k.server.native_runner.log_buffer
            if rec.payload.get("level") == "snapshot"
        ]
        assert len(snap_recs) == 1
        assert snap_recs[0].payload["source"] == "bar_snap"
        assert snap_recs[0].payload["snapshot"]["bar_val"] == "30"

        # 多文件目录自运行（project_dir=True）
        proj = tmp_path / "proj"
        proj.mkdir()
        (proj / "alpha.py").write_text("FACTOR = 7\n", encoding="utf-8")
        entry_py = proj / "entry.py"
        entry_py.write_text(
            f"import xtbridge.native as qmt\n"
            f"qmt.run(ip={k.host!r}, port={k.port}, watch=False, reinit=True, project_dir=True)\n"
            f"import alpha\n"
            f"def init(ContextInfo):\n"
            f"    ContextInfo.factor = alpha.FACTOR\n",
            encoding="utf-8",
        )
        with pytest.raises(SystemExit) as exit_info2:
            runpy.run_path(str(entry_py), run_name="__main__")
        assert exit_info2.value.code == 0
        assert k.ctx.__dict__["factor"] == 7


def test_atomic_hot_reload_state_preservation_deepcopy_and_read_only() -> None:
    code_v1 = """
from xtbridge.native import ContextInfo, passorder

def init(ContextInfo: ContextInfo):
    ContextInfo.counter = 10
    print("init_v1:", ContextInfo.get_stock_name("000001.SZ"))

def handlebar(ContextInfo: ContextInfo):
    ContextInfo.counter += 1
    passorder(23, 1101, "8880001", "000001.SZ", 11, 10.0, 100, "s1", 1, "r1", ContextInfo)
"""
    code_v2 = """
def init(ContextInfo):
    ContextInfo.counter = 999

def on_reload(ContextInfo):
    ContextInfo.reloaded = True

def handlebar(ContextInfo):
    ContextInfo.counter += 10
"""
    with (
        MockQmtKernel(account_id="8880001", read_only=True) as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        res1 = client.push_bundle({"s": {"path": r"C:\ws\s.py", "code": code_v1}}, entry="s")
        assert res1.generation == 1
        assert res1.output == ["init_v1: 名称_000001.SZ"]

        # READ_ONLY=True 时拦截大 QMT 原生下单函数
        k.emit_handlebar(barpos=1)
        assert k.ctx.__dict__["counter"] == 11
        assert k.passorder_calls == []
        assert "READ_ONLY" in client.status()["last_error"]

        # 验证真实 ContextInfo 未被挂载不可 deepcopy 对象
        cloned = copy.deepcopy(k.ctx)
        assert cloned.__dict__["counter"] == 11

        # 语法错误回滚不递增版本号，保留旧代继续运行
        with pytest.raises(BridgeError) as err_info:
            client.push_bundle({"s": {"path": r"C:\ws\s.py", "code": "def f(:\n"}}, entry="s")
        assert err_info.value.code == "NATIVE_SYNTAX_ERROR"

        # 热替换 v2：保留状态并触发 on_reload
        res2 = client.push_bundle(
            {"s": {"path": r"C:\ws\s.py", "code": code_v2}}, entry="s", mode="hot"
        )
        assert res2.generation == 2
        assert res2.hooks_called == ["on_reload"]
        assert k.ctx.__dict__["reloaded"] is True
        k.emit_handlebar(barpos=2)
        assert k.ctx.__dict__["counter"] == 21


def test_multifile_isolation_trampoline_watcher_and_circuit_breaker(tmp_path: pathlib.Path) -> None:
    # 1. 多端口隔离 + 定时器 Trampoline 幂等去重 + schedule_run 清理
    strat_a = tmp_path / "strat_a.py"
    strat_a.write_text(
        "import datetime\n"
        "def init(ContextInfo):\n"
        "    ContextInfo.hits = []\n"
        "    ContextInfo.run_time('tick_job', '500nMilliSecond', '2026-01-01 00:00:00', 'SH')\n"
        "    ContextInfo.run_time('tick_job', '500nMilliSecond', '2026-01-01 00:00:00', 'SH')\n"
        "    ContextInfo.schedule_run(on_sched, datetime.datetime.now(), name='s1')\n"
        "def tick_job(ContextInfo):\n"
        "    ContextInfo.hits.append('v1')\n"
        "def on_sched(ContextInfo):\n"
        "    pass\n",
        encoding="utf-8",
    )

    with (
        MockQmtKernel(account_id="") as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        buf = io.StringIO()
        watcher = NativeWatcher(
            client,
            strat_a,
            poll_interval=0.05,
            debounce=0.05,
            show_logs=True,
            out=buf,
            reconnect_delays=(0.05, 0.1),
        )
        th = threading.Thread(target=watcher.run, daemon=True)
        th.start()
        try:
            assert wait_until(lambda: watcher.push_count >= 1, timeout=3.0)
            assert len([c for c in k.ctx.run_time_calls if c[0] == "tick_job"]) == 1
            assert len(k.ctx.scheduled_runs) == 1
            assert k.fire_run_time("tick_job") == 1
            assert k.ctx.__dict__["hits"] == ["v1"]

            # 保存更新后自动热重载，Trampoline 切到 v2 且不重复注册定时器
            time.sleep(0.05)
            strat_a.write_text(
                "def init(ContextInfo):\n"
                "    ContextInfo.hits = ['reinit']\n"
                "def tick_job(ContextInfo):\n"
                "    ContextInfo.hits.append('v2')\n",
                encoding="utf-8",
            )
            assert wait_until(lambda: watcher.push_count >= 2, timeout=3.0)
            assert k.fire_run_time("tick_job") == 1
            assert k.ctx.__dict__["hits"] == ["v1", "v2"]

            # 内核重启自动重推
            prev_pushes = watcher.push_count
            k.restart_kernel(keep_port=True)
            assert wait_until(lambda: watcher.push_count > prev_pushes, timeout=5.0)
            assert k.ctx.__dict__["hits"] == ["reinit"]
        finally:
            watcher.stop()
            th.join(timeout=3.0)

        # 连续报错熔断与重新部署恢复
        assert k.server is not None and k.server.native_runner is not None
        k.server.native_runner._error_circuit_threshold = 3
        client.push_bundle(
            {"err": {"path": r"C:\ws\err.py", "code": "def handlebar(ContextInfo):\n    1 / 0\n"}},
            entry="err",
        )
        for _ in range(4):
            k.emit_handlebar()
        assert client.status()["circuit_open"] is True
        client.push_bundle(
            {"err": {"path": r"C:\ws\err.py", "code": "def handlebar(ContextInfo):\n    pass\n"}},
            entry="err",
        )
        assert client.status()["circuit_open"] is False


def test_backtest_pull_mode_end_to_end_and_auto_switch(tmp_path: pathlib.Path) -> None:
    proj = tmp_path / "bt_proj"
    proj.mkdir()
    (proj / "indicators.py").write_text("def double(x):\n    return x * 2\n", encoding="utf-8")
    bt_script = proj / "bt_main.py"
    bt_script.write_text(
        "from xtbridge import native\n"
        "from xtbridge.native import ContextInfo, snapshot\n"
        "native.run(port=18769, backtest=True, project_dir=True)\n"
        "from indicators import double\n"
        "def init(ContextInfo: ContextInfo):\n"
        "    ContextInfo.values = []\n"
        "    print('bt_init_ok', ContextInfo.get_stock_name('000001.SZ'))\n"
        "def handlebar(ContextInfo: ContextInfo):\n"
        "    v = double(ContextInfo.barpos)\n"
        "    ContextInfo.values.append(v)\n"
        "    if ContextInfo.barpos == 2:\n"
        "        snapshot(locals(), 'bt_bar2')\n"
        "    print(f'bar={ContextInfo.barpos} v={v}')\n"
        "def stop(ContextInfo: ContextInfo):\n"
        "    print('bt_stop_done')\n",
        encoding="utf-8",
    )

    out_buf = io.StringIO()
    pull_srv = NativePullServer(
        proj, entry="bt_main.py", host="127.0.0.1", port=0, token="bt-tok", out=out_buf
    )
    pull_srv.start_background()
    try:
        # 方式 1：通过统一 mount() 在 do_back_test=True 时自动进入回测 Pull 模式
        g_auto: dict[str, Any] = {}
        mount(
            g_auto,
            account_ids=("8880001",),  # 回测模式下配置了账号自动忽略
            version=xtbridge.__version__,
            port=pull_srv.port,
            token="bt-tok",
            skip_upgrade=True,
            enable_audit_log=False,
            audit_echo=False,
            _reloaded=True,
        )
        ctx = MockContextInfo(do_back_test=True)
        g_auto["init"](ctx)
        assert ctx.set_account_calls == []  # 回测模式不会调用 set_account
        for i in range(1, 4):
            ctx.barpos = i
            ctx._is_last_bar = i == 3
            g_auto["handlebar"](ctx)
        g_auto["stop"](ctx)

        assert ctx.__dict__["values"] == [2, 4, 6]
        assert pull_srv.pull_count == 1
        assert pull_srv.last_summary["handlebar_count"] == 3
        log_texts = [ev.text for ev in pull_srv.received_logs]
        assert any("bt_init_ok 名称_000001.SZ" in t for t in log_texts)
        assert any("bar=3 v=6" in t for t in log_texts)
        assert any("bt_stop_done" in t for t in log_texts)
        assert any(
            ev.level == "snapshot" and ev.source == "bt_bar2" for ev in pull_srv.received_logs
        )

        # 方式 2：显式调用 mount_pull() 拉取，验证 Token 错误时报错清晰
        g_bad: dict[str, Any] = {}
        mount_pull(g_bad, url=pull_srv.url, token="wrong-tok", timeout=1.0)
        with pytest.raises(RuntimeError, match="回测拉取源码失败"):
            g_bad["init"](MockContextInfo(do_back_test=True))
    finally:
        pull_srv.close()

    # 拉取服务关闭后给出清晰提示
    g_down: dict[str, Any] = {}
    mount_pull(g_down, url=f"http://127.0.0.1:{pull_srv.port}", timeout=0.5)
    with pytest.raises(RuntimeError, match=r"native\.run\(backtest=True"):
        g_down["init"](MockContextInfo(do_back_test=True))


def test_remote_pdb_breakpoint_interaction_and_timeout_guard() -> None:
    strat_path = r"C:\virtual_debug\pdb_strat.py"
    code = (
        "def compute(ContextInfo):\n"
        "    x = 21\n"
        "    y = x * 2\n"
        "    ContextInfo.answer = y\n"
        "    return y\n"
    )
    with (
        MockQmtKernel(account_id="8880001") as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        client.push_bundle({"pdb_strat": {"path": strat_path, "code": code}}, entry="pdb_strat")
        dbg = client.start_debug(
            mode="pdb",
            breakpoints=[{"file": strat_path, "line": 3}],
            timeout=5.0,
        )
        assert dbg["mode"] == "pdb"
        assert dbg["port"] > 0
        assert dbg["token"]
        # 绑定了资金账号时给出实盘主线程阻塞提示
        assert "阻塞大 QMT 主线程" in dbg["warning"]
        assert dbg["breakpoints"][0]["verified"] is True

        # 连接独立 TCP 调试通道并完成 Token 握手
        sock = socket.create_connection((k.host, int(dbg["port"])), timeout=2.0)
        try:
            sock.sendall(f"AUTH {dbg['token']}\n".encode())
            assert sock.recv(64) == b"OK\n"
            assert wait_until(lambda: client.debug_status()["client_connected"], timeout=2.0)

            # 在大 QMT 轮询线程异步触发策略函数，命中第 3 行断点
            done_ev = threading.Event()

            def _invoke_compute() -> None:
                if k.server and k.server.native_runner:
                    k.server.native_runner.invoke("compute")
                done_ev.set()

            k._actions.put(_invoke_compute)

            # 主线程已暂停在断点处，直接通过独立 TCP Socket 通道交互（不依赖 HTTP poll_io）
            sock.settimeout(3.0)
            banner = sock.recv(4096).decode("utf-8", errors="replace")
            while "(qmt-pdb)" not in banner:
                banner += sock.recv(4096).decode("utf-8", errors="replace")
            assert "y = x * 2" in banner or "pdb_strat.py" in banner
            assert k.server is not None and k.server.native_runner is not None
            assert k.server.native_runner.debug_status()["paused"] is True

            # 测试内存 linecache 列表（l）、变量求值（p x）与继续执行（c）
            sock.sendall(b"p x\n")
            out_p = sock.recv(4096).decode("utf-8", errors="replace")
            while "(qmt-pdb)" not in out_p:
                out_p += sock.recv(4096).decode("utf-8", errors="replace")
            assert "21" in out_p

            sock.sendall(b"l\n")
            out_l = sock.recv(4096).decode("utf-8", errors="replace")
            while "(qmt-pdb)" not in out_l:
                out_l += sock.recv(4096).decode("utf-8", errors="replace")
            assert "ContextInfo.answer = y" in out_l

            sock.sendall(b"c\n")
            assert done_ev.wait(timeout=2.0)
            assert k.ctx.__dict__["answer"] == 42
        finally:
            sock.close()
            client.stop_debug()

    # 测试断点驻留超时自动恢复护栏（不发送任何命令，1.0s 后自动 continue，绝不卡死主线程）
    with (
        MockQmtKernel(account_id="") as k2,
        NativeClient(ip=k2.host, port=k2.port) as client2,
    ):
        bp_code = (
            "def run_bp(ContextInfo):\n"
            "    v = 100\n"
            "    breakpoint()\n"
            "    ContextInfo.after_bp = v + 1\n"
        )
        client2.push_bundle(
            {"bp": {"path": r"C:\virtual_debug\bp.py", "code": bp_code}}, entry="bp"
        )
        dbg2 = client2.start_debug(mode="pdb", timeout=1.0)
        sock2 = socket.create_connection((k2.host, int(dbg2["port"])), timeout=2.0)
        try:
            sock2.sendall(f"AUTH {dbg2['token']}\n".encode())
            assert sock2.recv(64) == b"OK\n"
            assert wait_until(lambda: client2.debug_status()["client_connected"], timeout=2.0)

            done_ev2 = threading.Event()

            def _invoke_bp() -> None:
                if k2.server and k2.server.native_runner:
                    k2.server.native_runner.invoke("run_bp")
                done_ev2.set()

            k2._actions.put(_invoke_bp)
            assert done_ev2.wait(timeout=4.0)
            assert k2.ctx.__dict__["after_bp"] == 101
        finally:
            sock2.close()
            client2.stop_debug()


def test_light_dap_server_vscode_protocol_and_main_thread_eval() -> None:
    strat_path = r"C:\virtual_dap\dap_strat.py"
    code = (
        "def handlebar(ContextInfo):\n"
        "    price = 12.5\n"
        "    qty = 200\n"
        "    total = price * qty\n"
        "    ContextInfo.dap_total = total\n"
    )
    with (
        MockQmtKernel(account_id="") as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        client.push_bundle({"dap_strat": {"path": strat_path, "code": code}}, entry="dap_strat")
        dbg = client.start_debug(mode="dap", timeout=5.0, port=0)
        assert dbg["mode"] == "dap"
        dap_port = int(dbg["port"])
        assert dap_port > 0

        sock = socket.create_connection((k.host, dap_port), timeout=2.0)
        buf = bytearray()
        try:
            # 1. initialize -> initialized -> attach -> setBreakpoints -> configurationDone
            _dap_send(sock, {"seq": 1, "type": "request", "command": "initialize"})
            resp_init = _dap_recv_until(
                sock,
                buf,
                lambda m: m.get("type") == "response" and m.get("command") == "initialize",
            )
            assert resp_init["success"] is True
            _dap_recv_until(sock, buf, lambda m: m.get("event") == "initialized")

            _dap_send(sock, {"seq": 2, "type": "request", "command": "attach"})
            assert _dap_recv_until(sock, buf, lambda m: m.get("command") == "attach")["success"]

            _dap_send(
                sock,
                {
                    "seq": 3,
                    "type": "request",
                    "command": "setBreakpoints",
                    "arguments": {
                        "source": {"path": strat_path},
                        "breakpoints": [{"line": 4}],
                    },
                },
            )
            bp_resp = _dap_recv_until(sock, buf, lambda m: m.get("command") == "setBreakpoints")
            assert bp_resp["body"]["breakpoints"][0]["verified"] is True

            _dap_send(sock, {"seq": 4, "type": "request", "command": "configurationDone"})
            assert _dap_recv_until(sock, buf, lambda m: m.get("command") == "configurationDone")[
                "success"
            ]

            # 2. 触发 handlebar 命中第 4 行红点断点
            bar_done = threading.Event()

            def _fire_bar() -> None:
                k._globals["handlebar"](k.ctx)
                bar_done.set()

            k._actions.put(_fire_bar)
            stopped = _dap_recv_until(sock, buf, lambda m: m.get("event") == "stopped")
            assert stopped["body"]["reason"] == "breakpoint"

            # 3. threads & stackTrace（验证本地真实路径零映射）
            _dap_send(sock, {"seq": 5, "type": "request", "command": "threads"})
            th_resp = _dap_recv_until(sock, buf, lambda m: m.get("command") == "threads")
            assert th_resp["body"]["threads"][0]["id"] == 1

            _dap_send(sock, {"seq": 6, "type": "request", "command": "stackTrace"})
            st_resp = _dap_recv_until(sock, buf, lambda m: m.get("command") == "stackTrace")
            top_frame = st_resp["body"]["stackFrames"][0]
            assert top_frame["source"]["path"] == strat_path
            assert top_frame["line"] == 4

            # 4. scopes & variables
            _dap_send(
                sock,
                {"seq": 7, "type": "request", "command": "scopes", "arguments": {"frameId": 1}},
            )
            sc_resp = _dap_recv_until(sock, buf, lambda m: m.get("command") == "scopes")
            locals_ref = sc_resp["body"]["scopes"][0]["variablesReference"]

            _dap_send(
                sock,
                {
                    "seq": 8,
                    "type": "request",
                    "command": "variables",
                    "arguments": {"variablesReference": locals_ref},
                },
            )
            var_resp = _dap_recv_until(sock, buf, lambda m: m.get("command") == "variables")
            var_map = {v["name"]: v["value"] for v in var_resp["body"]["variables"]}
            assert var_map["price"] == "12.5"
            assert var_map["qty"] == "200"

            # 5. evaluate 在大 QMT 主线程安全求值（包含调用 ContextInfo 方法）
            _dap_send(
                sock,
                {
                    "seq": 9,
                    "type": "request",
                    "command": "evaluate",
                    "arguments": {
                        "expression": "ContextInfo.get_stock_name('000001.SZ')",
                        "frameId": 1,
                    },
                },
            )
            ev_resp = _dap_recv_until(sock, buf, lambda m: m.get("command") == "evaluate")
            assert ev_resp["success"] is True
            assert "名称_000001.SZ" in ev_resp["body"]["result"]

            # 6. next 单步至第 5 行，随后 continue 完成执行
            _dap_send(sock, {"seq": 10, "type": "request", "command": "next"})
            _dap_recv_until(sock, buf, lambda m: m.get("event") == "stopped")
            _dap_send(sock, {"seq": 11, "type": "request", "command": "stackTrace"})
            st_next = _dap_recv_until(sock, buf, lambda m: m.get("command") == "stackTrace")
            assert st_next["body"]["stackFrames"][0]["line"] == 5

            _dap_send(sock, {"seq": 12, "type": "request", "command": "continue"})
            _dap_recv_until(sock, buf, lambda m: m.get("event") == "continued")
            assert bar_done.wait(timeout=2.0)
            assert k.ctx.__dict__["dap_total"] == 2500.0

            _dap_send(sock, {"seq": 13, "type": "request", "command": "disconnect"})
            _dap_recv_until(sock, buf, lambda m: m.get("command") == "disconnect")
        finally:
            sock.close()
            client.stop_debug()


def test_collect_source_bundle_single_and_dir(tmp_path: pathlib.Path) -> None:
    f = tmp_path / "demo.py"
    f.write_text("x = 1\n", encoding="utf-8")
    files, entry = collect_source_bundle(f)
    assert entry == "demo"
    assert files["demo"]["code"] == "x = 1\n"


def test_native_run_default_port_is_18766(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("XTBRIDGE_IP", raising=False)
    monkeypatch.delenv("XTBRIDGE_NATIVE_PORT", raising=False)
    monkeypatch.delenv("XTBRIDGE_TOKEN", raising=False)

    assert DEFAULT_NATIVE_PORT == 18766
    assert DEFAULT_PULL_PORT == 18766
    assert resolve_native_config() == resolve_native_config(ip="127.0.0.1", port=18766, token="")

    seen: dict[str, Any] = {}

    class _FakeClient:
        def __init__(self, *, ip: str | None, port: int | None, token: str | None) -> None:
            self.config = resolve_native_config(ip=ip, port=port, token=token)
            seen["push_cfg"] = self.config

        def ping(self) -> dict[str, Any]:
            return {"ok": True}

        def close(self) -> None:
            pass

    class _FakeWatcher:
        def __init__(self, client: Any, target: Any, **kwargs: Any) -> None:
            seen["watch_target"] = target

        def run(self) -> int:
            return 0

    import importlib

    live_native = importlib.import_module("xtbridge.native")
    monkeypatch.setattr(live_native, "_NativeClient", _FakeClient)
    monkeypatch.setattr(live_native, "_NativeWatcher", _FakeWatcher)

    strat = tmp_path / "zero_arg.py"
    strat.write_text(
        "from xtbridge import native\nnative.run()\ndef init(ContextInfo):\n    pass\n",
        encoding="utf-8",
    )
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_path(str(strat), run_name="__main__")
    assert exit_info.value.code == 0
    assert seen["push_cfg"].ip == "127.0.0.1"
    assert seen["push_cfg"].port == 18766

    class _FakePullServer:
        def __init__(self, target: Any, *, entry: str, host: str, port: int, token: str) -> None:
            seen["pull_host"] = host
            seen["pull_port"] = port
            seen["pull_token"] = token

        def serve_forever(self) -> int:
            return 0

    monkeypatch.setattr(live_native, "_NativePullServer", _FakePullServer)
    bt_strat = tmp_path / "bt_default_port.py"
    bt_strat.write_text(
        "from xtbridge import native\nnative.run(backtest=True)\n",
        encoding="utf-8",
    )
    with pytest.raises(SystemExit) as bt_exit:
        runpy.run_path(str(bt_strat), run_name="__main__")
    assert bt_exit.value.code == 0
    assert seen["pull_host"] == "127.0.0.1"
    assert seen["pull_port"] == 18766


def test_native_source_coding_gbk_and_utf8_variants_all_execute(tmp_path: pathlib.Path) -> None:
    with MockQmtKernel(account_id="") as k:
        # 1. UTF-8 策略文件，在 native.run() 下方保留 #coding:gbk（典型从大 QMT 复制的场景）
        utf8_with_gbk = tmp_path / "utf8_with_gbk.py"
        utf8_with_gbk.write_text(
            f"from xtbridge import native\n"
            f"native.run(ip={k.host!r}, port={k.port}, watch=False, reinit=True)\n"
            f"\n"
            f"# 正常编写大 QMT 原生代码 (ContextInfo)\n"
            f"#coding:gbk\n"
            f"def init(ContextInfo):\n"
            f"    ContextInfo.msg = 'UTF8带gbk声明中文'\n",
            encoding="utf-8",
        )
        with pytest.raises(SystemExit) as ex1:
            runpy.run_path(str(utf8_with_gbk), run_name="__main__")
        assert ex1.value.code == 0
        assert k.ctx.__dict__["msg"] == "UTF8带gbk声明中文"

        # 2. GBK 磁盘编码的策略文件，顶部写 #coding:gbk
        gbk_with_cookie = tmp_path / "gbk_with_cookie.py"
        gbk_with_cookie.write_bytes(
            (
                f"#coding:gbk\n"
                f"from xtbridge import native\n"
                f"native.run(ip={k.host!r}, port={k.port}, watch=False, reinit=True)\n"
                f"def init(ContextInfo):\n"
                f"    ContextInfo.msg = '真实GBK文件中文'\n"
            ).encode("gbk")
        )
        with pytest.raises(SystemExit) as ex2:
            runpy.run_path(str(gbk_with_cookie), run_name="__main__")
        assert ex2.value.code == 0
        assert k.ctx.__dict__["msg"] == "真实GBK文件中文"

        # 3. UTF-8（含 BOM）与多文件混合编码（GBK 无声明 + UTF-8 带首行 #coding:gbk）
        proj = tmp_path / "mixed_enc_proj"
        proj.mkdir()
        (proj / "gbk_no_cookie.py").write_bytes("LABEL_A = 'GBK无声明模块'\n".encode("gbk"))
        (proj / "utf8_gbk_header.py").write_bytes(
            "#coding:gbk\nLABEL_B = 'UTF8首行gbk模块'\n".encode()
        )
        entry_bom = proj / "main.py"
        run_call = (
            f"native.run(ip={k.host!r}, port={k.port}, watch=False, reinit=True, project_dir=True)"
        )
        entry_bom.write_bytes(
            (
                "from xtbridge import native\n"
                f"{run_call}\n"
                "import gbk_no_cookie, utf8_gbk_header\n"
                "def init(ContextInfo):\n"
                "    ContextInfo.msg = f'{gbk_no_cookie.LABEL_A}+{utf8_gbk_header.LABEL_B}'\n"
            ).encode("utf-8-sig")
        )
        with pytest.raises(SystemExit) as ex3:
            runpy.run_path(str(entry_bom), run_name="__main__")
        assert ex3.value.code == 0
        assert k.ctx.__dict__["msg"] == "GBK无声明模块+UTF8首行gbk模块"

        # 4. 直接向内核推送含 UTF-8 BOM 与 #coding:gbk 的源码也能稳定执行
        direct_code = (
            "\ufeff#coding:gbk\r\ndef init(ContextInfo):\r\n    ContextInfo.msg = '直推BOM中文'\r\n"
        )
        with NativeClient(ip=k.host, port=k.port) as client:
            client.push_bundle(
                {"direct": {"path": "direct.py", "code": direct_code}},
                entry="direct",
                mode="reinit",
            )
            assert k.ctx.__dict__["msg"] == "直推BOM中文"


def test_native_run_signature_and_debug_mode() -> None:
    import importlib
    import inspect

    from xtbridge.client import BridgeError

    live_native = importlib.import_module("xtbridge.native")
    sig = inspect.signature(live_native.run)
    assert set(sig.parameters) == {
        "ip",
        "port",
        "token",
        "watch",
        "reinit",
        "project_dir",
        "backtest",
        "debug",
        "debug_timeout",
        "reset_on_exit",
    }
    assert sig.parameters["debug"].default == "off"
    assert sig.parameters["debug_timeout"].default == 60

    # debug 仅接受 "off" / "on" / "vscode" 字符串语义
    assert live_native._resolve_debug_mode("off") == ""
    assert live_native._resolve_debug_mode("on") == "pdb"
    assert live_native._resolve_debug_mode("vscode") == "dap"
    assert live_native._resolve_debug_mode(" VSCode ") == "dap"

    for invalid in (None, False, True, "pdb", "dap", "unknown"):
        with pytest.raises(ValueError, match="'off' / 'on' / 'vscode'"):
            live_native._resolve_debug_mode(invalid)

    # debug_timeout 校验：接受正整数/正浮点数，拒绝非正数或非法类型
    assert live_native._resolve_debug_timeout(60) == 60.0
    assert live_native._resolve_debug_timeout(120.5) == 120.5
    for bad_timeout in (0, -5, True, "60", float("inf"), float("nan")):
        with pytest.raises(ValueError, match="debug_timeout"):
            live_native._resolve_debug_timeout(bad_timeout)

    # DAP 默认优先 5678，端口冲突时自动回退至随机空闲端口
    attempted_ports: list[int] = []

    class _StubDebugClient:
        def start_debug(self, *, mode: str, timeout: float, port: int) -> dict[str, Any]:
            attempted_ports.append(port)
            if port == 5678:
                raise BridgeError("NATIVE_DEBUG_ERROR", "address already in use")
            return {"mode": mode, "timeout": timeout, "port": 19001 if port == 0 else port}

    stub = _StubDebugClient()
    info_auto = live_native._start_debug_session(stub, debug_mode="dap", timeout=60.0)
    assert attempted_ports == [5678, 0]
    assert info_auto["port"] == 19001

    attempted_ports.clear()
    info_pdb = live_native._start_debug_session(stub, debug_mode="pdb", timeout=60.0)
    assert attempted_ports == [0]
    assert info_pdb["port"] == 19001


def test_watcher_muted_logs_still_detects_kernel_restart(tmp_path: pathlib.Path) -> None:
    strat = tmp_path / "quiet_strat.py"
    strat.write_text(
        "def init(ContextInfo):\n    print('noisy_init_log')\n    ContextInfo.v = 1\n",
        encoding="utf-8",
    )
    with (
        MockQmtKernel(account_id="") as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        buf = io.StringIO()
        watcher = NativeWatcher(
            client,
            strat,
            poll_interval=0.05,
            debounce=0.05,
            show_logs=False,
            out=buf,
            reconnect_delays=(0.05, 0.1),
        )
        th = threading.Thread(target=watcher.run, daemon=True)
        th.start()
        try:
            assert wait_until(lambda: watcher.push_count >= 1, timeout=3.0)
            prev_pushes = watcher.push_count
            k.restart_kernel(keep_port=True)
            assert wait_until(lambda: watcher.push_count > prev_pushes, timeout=5.0)
            assert "noisy_init_log" not in buf.getvalue()
        finally:
            watcher.stop()
            th.join(timeout=3.0)


def test_remote_pdb_client_tracks_prompt_state() -> None:
    from xtbridge.native._debug_client import RemotePdbClient

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    port = srv.getsockname()[1]

    accepted: list[socket.socket] = []

    def _accept() -> None:
        conn, _ = srv.accept()
        accepted.append(conn)
        assert conn.recv(64).startswith(b"AUTH tok123")
        conn.sendall(b"OK\n")

    t = threading.Thread(target=_accept, daemon=True)
    t.start()
    out_buf = io.StringIO()
    client = RemotePdbClient("127.0.0.1", port, "tok123", stdin=io.StringIO("c\n"), stdout=out_buf)
    try:
        client.connect()
        t.join(timeout=2.0)
        conn = accepted[0]
        assert client.in_prompt is False

        recv_th = threading.Thread(target=client._recv_loop, daemon=True)
        recv_th.start()
        conn.sendall(b"> demo.py(3)handlebar()\n(qmt-pdb) ")
        assert wait_until(lambda: client.in_prompt, timeout=2.0)

        conn.sendall(b"\n[xtbridge.debug] resumed\n")
        assert wait_until(lambda: not client.in_prompt, timeout=2.0)
        client.close()
        recv_th.join(timeout=2.0)
    finally:
        for c in accepted:
            c.close()
        srv.close()


def test_remote_pdb_client_preserves_coalesced_handshake_prompt() -> None:
    from xtbridge.native._debug_client import RemotePdbClient

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    port = srv.getsockname()[1]

    accepted: list[socket.socket] = []

    def _accept() -> None:
        conn, _ = srv.accept()
        accepted.append(conn)
        assert conn.recv(64).startswith(b"AUTH tok_coalesced")
        # 模拟首帧与提示符与 OK\n 同包到达
        conn.sendall(b"OK\n> demo.py(3)init()\n(qmt-pdb) ")

    t = threading.Thread(target=_accept, daemon=True)
    t.start()
    out_buf = io.StringIO()
    client = RemotePdbClient(
        "127.0.0.1",
        port,
        "tok_coalesced",
        stdin=io.StringIO(":q\n"),
        stdout=out_buf,
    )
    try:
        client.connect()
        t.join(timeout=2.0)
        recv_th = threading.Thread(target=client._recv_loop, daemon=True)
        recv_th.start()
        assert wait_until(lambda: client.in_prompt, timeout=2.0)
        assert "> demo.py(3)init()" in out_buf.getvalue()
        assert "(qmt-pdb)" in out_buf.getvalue()
        client.close()
        recv_th.join(timeout=2.0)
    finally:
        for c in accepted:
            c.close()
        srv.close()


def test_hot_reload_and_rollback_preserve_linecache_for_breakpoints(
    tmp_path: pathlib.Path,
) -> None:
    import linecache
    import os

    strat_path = str((tmp_path / "hot_lc.py").resolve())
    canon = os.path.normcase(strat_path)
    code_v1 = "def handlebar(ContextInfo):\n    ContextInfo.ver = 1\n"
    code_v2 = "def handlebar(ContextInfo):\n    x = 2\n    ContextInfo.ver = x\n"
    code_bad = "def handlebar(ContextInfo):\n    pass\nraise RuntimeError('import boom')\n"

    with (
        MockQmtKernel(account_id="") as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        client.push_bundle({"hot_lc": {"path": strat_path, "code": code_v1}}, entry="hot_lc")
        assert canon in linecache.cache

        # 热重载更新同路径文件后，linecache 保留新版本源码且调试断点校验通过
        client.push_bundle(
            {"hot_lc": {"path": strat_path, "code": code_v2}}, entry="hot_lc", mode="hot"
        )
        assert canon in linecache.cache
        assert "x = 2" in "".join(linecache.getlines(canon))

        dbg = client.start_debug(
            mode="pdb",
            breakpoints=[{"file": strat_path, "line": 3}],
            timeout=5.0,
        )
        try:
            assert dbg["breakpoints"][0]["verified"] is True
        finally:
            client.stop_debug()

        # 新版本导入失败回滚后，上一代存活策略的 linecache 源码仍保持完整
        with pytest.raises(BridgeError) as exc_info:
            client.push_bundle(
                {"hot_lc": {"path": strat_path, "code": code_bad}}, entry="hot_lc", mode="hot"
            )
        assert exc_info.value.code == "NATIVE_DEPLOY_ERROR"
        assert canon in linecache.cache
        assert "x = 2" in "".join(linecache.getlines(canon))


def test_native_runtime_exposes_struct_type_placeholders() -> None:
    code = (
        "from xtbridge.native import (\n"
        "    CAccountDetail,\n"
        "    CDealDetail,\n"
        "    ContextInfo,\n"
        "    COrderDetail,\n"
        "    CPositionDetail,\n"
        ")\n"
        "def init(ContextInfo: ContextInfo) -> None:\n"
        "    ContextInfo.types_ok = all(\n"
        "        isinstance(t, type)\n"
        "        for t in (CAccountDetail, COrderDetail, CDealDetail, CPositionDetail)\n"
        "    )\n"
    )
    with (
        MockQmtKernel(account_id="") as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        res = client.push_bundle({"typed_strat": {"path": "typed_strat.py", "code": code}})
        assert res.hook_error == ""
        assert k.ctx.__dict__["types_ok"] is True


def test_run_time_failure_does_not_poison_dedup_registry() -> None:
    code = (
        "def on_tick(ContextInfo):\n"
        "    ContextInfo.ticks = getattr(ContextInfo, 'ticks', 0) + 1\n"
        "def init(ContextInfo):\n"
        "    ContextInfo.run_time('on_tick', '1nSecond', '2024-01-01 09:30:00', 'SH')\n"
    )
    with (
        MockQmtKernel(account_id="") as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        orig_run_time = k.ctx.run_time
        attempts = {"n": 0}

        def _flaky_run_time(func_name: str, interval: str, start_time: str, market: str) -> None:
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("transient timer error")
            orig_run_time(func_name, interval, start_time, market)

        k.ctx.run_time = _flaky_run_time  # type: ignore[method-assign]

        # 首次注册失败不应污染去重集合
        res1 = client.push_bundle({"rt_fail": {"path": "rt_fail.py", "code": code}}, mode="reinit")
        assert "transient timer error" in res1.hook_error

        # 重试应真实向大 QMT 注册定时器
        res2 = client.push_bundle({"rt_fail": {"path": "rt_fail.py", "code": code}}, mode="reinit")
        assert res2.hook_error == ""
        assert attempts["n"] == 2
        assert k.fire_run_time("on_tick") == 1
        assert k.ctx.__dict__["ticks"] == 1


def test_dap_open_ip_warning_and_socket_cleanup_on_bind_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from xtbridge.kernel import native_debug as nd

    with (
        MockQmtKernel(account_id="", allowed_ips=("0.0.0.0",), token="sec-tok") as k,
        NativeClient(ip=k.host, port=k.port, token="sec-tok") as client,
    ):
        dbg = client.start_debug(mode="dap", timeout=5.0, port=0)
        try:
            assert "ALLOWED_IPS" in dbg["warning"]
            assert "无令牌鉴权" in dbg["warning"]
        finally:
            client.stop_debug()

    # 绑定冲突时，监听 socket 必须在异常路径及时关闭
    closed_flags: list[bool] = []
    real_socket_cls = socket.socket

    class _TrackedSocket(real_socket_cls):
        def close(self) -> None:
            closed_flags.append(True)
            super().close()

    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.bind(("127.0.0.1", 0))
    blocker.listen(1)
    occupied_port = blocker.getsockname()[1]
    try:
        monkeypatch.setattr(nd.socket, "socket", _TrackedSocket)
        with pytest.raises(OSError):
            nd._create_listen_socket("127.0.0.1", occupied_port)
        assert closed_flags == [True]
    finally:
        blocker.close()


def test_inactive_debug_skips_breakpoint_and_pdb_debugs_init(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import importlib

    # 未开启远程调试时，策略中残留的 breakpoint() 自动跳过而不阻塞大 QMT 主线程
    strat_skip = tmp_path / "skip_bp.py"
    strat_skip.write_text(
        "def init(ContextInfo):\n    breakpoint()\n    ContextInfo.done_without_debug = True\n",
        encoding="utf-8",
    )
    with (
        MockQmtKernel(account_id="") as k,
        NativeClient(ip=k.host, port=k.port) as client,
    ):
        res = client.push(strat_skip, mode="reinit")
        assert res.hook_error == ""
        assert k.ctx.__dict__["done_without_debug"] is True
        assert k.server is not None and k.server.native_runner is not None
        assert any(
            "未开启远程调试" in rec.payload.get("text", "")
            for rec in k.server.native_runner.log_buffer
        )

    # 开启 debug="on" 时，先建立远程 PDB 通道再推送策略，可直接在 init() 中命中断点并继续执行
    strat_init_bp = tmp_path / "init_bp.py"
    strat_init_bp.write_text(
        "def init(ContextInfo):\n"
        "    seed = 77\n"
        "    breakpoint()\n"
        "    ContextInfo.init_val = seed + 1\n",
        encoding="utf-8",
    )
    live_native = importlib.import_module("xtbridge.native")
    from xtbridge.native._debug_client import RemotePdbClient

    pdb_out = io.StringIO()

    with MockQmtKernel(account_id="") as k2:

        class _InteractiveScriptedStdin:
            def __init__(self, owner: RemotePdbClient) -> None:
                self._owner = owner
                self._step = 0

            def readline(self) -> str:
                if self._step == 0:
                    self._step += 1
                    assert wait_until(lambda: self._owner.in_prompt, timeout=3.0)
                    return "p seed\n"
                if self._step == 1:
                    self._step += 1
                    assert wait_until(lambda: "77" in pdb_out.getvalue(), timeout=3.0)
                    return "c\n"
                assert wait_until(lambda: k2.ctx.__dict__.get("init_val") == 78, timeout=3.0)
                return ":q\n"

        class _ScriptedPdbClient(RemotePdbClient):
            def __init__(self, host: str, port: int, token: str) -> None:
                super().__init__(host, port, token, stdout=pdb_out)
                self._stdin = _InteractiveScriptedStdin(self)  # type: ignore[assignment]

        monkeypatch.setattr(live_native, "_RemotePdbClient", _ScriptedPdbClient)
        rc = live_native._run_push_with_optional_debug(
            strat_init_bp,
            entry="",
            ip=k2.host,
            port=k2.port,
            token="",
            watch=False,
            reinit=True,
            debug_mode="pdb",
            debug_timeout=5.0,
            reset_on_exit=False,
        )
        assert rc == 0
        assert k2.ctx.__dict__.get("init_val") == 78
        assert "77" in pdb_out.getvalue()


def test_dap_concurrent_breakpoint_updates_are_thread_safe(tmp_path: pathlib.Path) -> None:
    import linecache
    import os

    from xtbridge.kernel.audit import AuditLogger
    from xtbridge.kernel.native_debug import BreakpointSpec, _DapDebugSession

    fp = str((tmp_path / "conc_bp.py").resolve())
    canon = os.path.normcase(fp)
    src = "a = 1\nb = 2\nc = 3\nd = 4\n"
    src_lines: list[str] = list(src.splitlines(True))
    linecache.cache[canon] = (len(src), None, src_lines, fp)

    session = _DapDebugSession(
        session_id="dbg-conc",
        bind_host="127.0.0.1",
        port=0,
        allowed_ips=frozenset({"127.0.0.1"}),
        allow_all_ips=False,
        timeout=5.0,
        get_tracked_files=lambda: {canon: fp},
        emit_log=lambda *_a: None,
        logger=AuditLogger(enabled=False, echo=False),
    )
    errors: list[Exception] = []
    stop_ev = threading.Event()

    def _writer() -> None:
        try:
            for idx in range(100):
                ln = (idx % 4) + 1
                session.apply_breakpoints([BreakpointSpec(file=fp, line=ln)])
        except Exception as exc:
            errors.append(exc)
        finally:
            stop_ev.set()

    th = threading.Thread(target=_writer, daemon=True)
    th.start()
    try:
        while not stop_ev.is_set():
            _ = session.has_breakpoints()
            _ = session.get_file_breaks(canon)
            _ = session.list_breakpoints()
        th.join(timeout=3.0)
        assert errors == []
    finally:
        session.stop()
        linecache.cache.pop(canon, None)


def test_pull_runner_flushes_done_once_and_server_bounds_logs(tmp_path: pathlib.Path) -> None:
    strat = tmp_path / "bt_once.py"
    strat.write_text(
        "def init(ContextInfo):\n"
        "    print('bt_init')\n"
        "def handlebar(ContextInfo):\n"
        "    print(f'bar_{ContextInfo.barpos}')\n"
        "def stop(ContextInfo):\n"
        "    print('bt_stop_log')\n",
        encoding="utf-8",
    )
    out_buf = io.StringIO()
    pull_srv = NativePullServer(strat, port=0, out=out_buf, max_received_logs=5)
    pull_srv.start_background()
    try:
        g: dict[str, Any] = {}
        mount_pull(g, url=pull_srv.url, timeout=2.0)
        ctx = MockContextInfo(do_back_test=True)
        g["init"](ctx)
        for i in range(1, 10):
            ctx.barpos = i
            ctx._is_last_bar = i == 9
            g["handlebar"](ctx)
        g["stop"](ctx)

        # is_last_bar 与 stop 连续触发时仅打印一次完成摘要，且 stop 内日志仍正常送达
        text = out_buf.getvalue()
        assert text.count("回测完成:") == 1
        assert "bt_stop_log" in text
        # 服务端内存日志缓冲严格受 max_received_logs 限制
        assert len(pull_srv.received_logs) == 5
    finally:
        pull_srv.close()

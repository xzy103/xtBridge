"""内核安全准入、只读与暂停保护、cancelError 回调、/v1/health 与 doctor 诊断测试。"""

from __future__ import annotations

import contextlib
import sys
import time
import warnings
from collections.abc import Generator
from typing import Any

import pytest

import xtbridge
from mock_kernel import MockQmtCancelError, MockQmtKernel, bridge_session, raw_http, wait_until
from xtbridge import _bootstrap, xtconstant
from xtbridge._state import reset_instance_state
from xtbridge._xtdata_remote import RemoteXtData
from xtbridge.client import BridgeError, BridgeHttpClient
from xtbridge.kernel import KernelConfig, KernelServer, mapper, mount
from xtbridge.xttrader import XtQuantTrader
from xtbridge.xttype import StockAccount

DEFAULT_ACCOUNT = StockAccount("8880001")


@contextlib.contextmanager
def _running_trader(session: int) -> Generator[XtQuantTrader]:
    trader = XtQuantTrader("", session=session)
    trader.start()
    try:
        yield trader
    finally:
        trader.stop()


@contextlib.contextmanager
def _assert_no_warning(substring: str) -> Generator[None]:
    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always")
        yield
    assert not any(substring in str(w.message) for w in recorded)


@contextlib.contextmanager
def _assert_bridge_error(expected_code: str) -> Generator[None]:
    with pytest.raises(BridgeError) as exc_info:
        yield
    assert exc_info.value.code == expected_code


def _buy_payload(
    *,
    stock_code: str = "600000.SH",
    volume: int = 100,
    price: float = 10.0,
    req_id: str = "",
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "account_id": DEFAULT_ACCOUNT.account_id,
        "stock_code": stock_code,
        "order_type": xtconstant.STOCK_BUY,
        "order_volume": volume,
        "price_type": xtconstant.FIX_PRICE,
        "price": price,
    }
    if req_id:
        payload["client_req_id"] = req_id
    return payload


def _wait_order_sysid(
    trader: XtQuantTrader,
    account: StockAccount,
    timeout: float = 2.0,
) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        orders = trader.query_stock_orders(account)
        if orders and orders[0].order_sysid:
            return orders[0].order_sysid
        time.sleep(0.02)
    return ""


def test_cancel_error_callback_emits_sse_and_preserves_async_order() -> None:
    with bridge_session(
        MockQmtKernel(order_callback_delay_sec=0.02, cancel_callback_delay_sec=0.02),
        session=301,
    ) as (kernel, trader, cb):
        oid = trader.order_stock(
            DEFAULT_ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
        )
        assert oid > 0
        sysid = _wait_order_sysid(trader, DEFAULT_ACCOUNT)
        assert sysid

        # 模拟柜台异步通过 cancelError_callback 拒撤（同步 cancel() 返回 True）
        def _cancel_then_reject(req_sysid: str) -> bool:
            kernel._schedule_on_poll(
                0.02,
                lambda: kernel._globals["cancelError_callback"](
                    kernel.ctx,
                    MockQmtCancelError(
                        m_strAccountID="8880001",
                        m_strOrderSysID=req_sysid,
                        m_strRemark=mapper.encode_remark(oid, "test"),
                    ),
                    "柜台拒绝撤单：已全部成交",
                ),
            )
            return True

        kernel.cancel_behavior = _cancel_then_reject
        seq = trader.cancel_order_stock_async(DEFAULT_ACCOUNT, oid)
        assert seq > 0
        assert wait_until(lambda: len(cb.cancel_errors) >= 1)
        assert cb.cancel_errors[0].order_id == oid
        assert cb.cancel_errors[0].order_sysid == sysid
        assert cb.cancel_errors[0].market == xtconstant.SH_MARKET
        assert cb.cancel_errors[0].error_msg is not None
        assert "柜台拒绝撤单" in cb.cancel_errors[0].error_msg
        assert cb.timeline_kinds("cancel_async_resp", "cancel_error")[:2] == [
            "cancel_async_resp",
            "cancel_error",
        ]

        # 字符串形态的 cancel_info 也能通过 sysid 反查 order_id 与 market
        kernel.emit_cancel_error_callback(sysid, "重复撤单")
        assert wait_until(lambda: len(cb.cancel_errors) >= 2)
        assert cb.cancel_errors[1].order_id == oid
        assert cb.cancel_errors[1].order_sysid == sysid
        assert cb.cancel_errors[1].market == xtconstant.SH_MARKET
        assert cb.cancel_errors[1].error_msg == "重复撤单"


def test_allowed_ips_bind_policy_and_dual_side_insecure_warnings(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("WARNING", logger="xtbridge")
    # 1. 默认 ALLOWED_IPS=["127.0.0.1"] 仅本机可连，不触发不安全告警
    with MockQmtKernel() as k_local:
        assert k_local.server is not None
        assert k_local.server.bind_host == "127.0.0.1"
        assert k_local.server.insecure_open is False

    # 2. ALLOWED_IPS=["0.0.0.0"] 且无 token -> 绑定 0.0.0.0，内核和客户端均告警但不拒绝启动
    with MockQmtKernel(allowed_ips=("0.0.0.0",), token="") as k_open:
        assert k_open.server is not None
        assert k_open.server.bind_host == "0.0.0.0"
        assert k_open.server.allow_all_ips is True
        assert k_open.server.insecure_open is True

        xtbridge.connect(ip=k_open.host, trade_port=k_open.port)
        with _running_trader(302) as trader, pytest.warns(RuntimeWarning, match="ALLOWED_IPS"):
            assert trader.connect() == 0

        # 同一 boot_id 去重，不会重复刷屏
        remote = RemoteXtData(enable_hello_getter=lambda: False)
        xtbridge.connect(ip=k_open.host, data_port=k_open.port)
        try:
            with _assert_no_warning("ALLOWED_IPS"):
                remote.connect()
        finally:
            remote.disconnect()

    # 3. ALLOWED_IPS=["0.0.0.0"] 但配置了 API_TOKEN -> 不触发不安全告警
    reset_instance_state()
    with MockQmtKernel(allowed_ips=("0.0.0.0",), token="strong-token") as k_tok:
        assert k_tok.server is not None
        assert k_tok.server.bind_host == "0.0.0.0"
        assert k_tok.server.insecure_open is False

        xtbridge.connect(ip=k_tok.host, trade_port=k_tok.port, token="strong-token")
        with _running_trader(303) as trader, _assert_no_warning("ALLOWED_IPS"):
            assert trader.connect() == 0

    # 4. xtbridge.connect() 配置非本机 IP 且无 token 时立即告警；带 token 不告警
    with pytest.warns(RuntimeWarning, match="非本机地址"):
        xtbridge.connect(ip="192.168.1.88", trade_port=18766)

    with _assert_no_warning("非本机地址"):
        xtbridge.connect(ip="192.168.1.88", trade_port=18766, token="tok")

    # 统一由 RuntimeWarning 输出，不再额外通过 logging 重复打印同一条安全警告
    assert not [r for r in caplog.records if "安全警告" in r.getMessage()]


def test_host_and_origin_header_protection() -> None:
    # 仅本机内核：拒绝非本机 Host（防 DNS Rebinding）与浏览器 Origin 头
    with MockQmtKernel() as k_local:
        status, payload = raw_http(
            k_local, "GET", "/v1/ping", headers={"Host": "evil.example:18766"}
        )
        assert status == 403
        assert payload["code"] == "FORBIDDEN_HOST"

        status, payload = raw_http(
            k_local, "GET", "/v1/ping", headers={"Origin": "https://evil.example"}
        )
        assert status == 403
        assert payload["code"] == "FORBIDDEN_ORIGIN"

        status, payload = raw_http(
            k_local, "GET", "/v1/ping", headers={"Host": f"localhost:{k_local.port}"}
        )
        assert status == 200
        assert payload["ok"] is True

    # 跨机内核：允许局域网 Host，但仍拒绝 Origin 与非法 Host
    with MockQmtKernel(allowed_ips=("0.0.0.0",), token="tok") as k_lan:
        status, payload = raw_http(
            k_lan,
            "GET",
            "/v1/ping",
            headers={"Host": f"192.168.1.50:{k_lan.port}", "X-Bridge-Token": "tok"},
        )
        assert status == 200
        assert payload["ok"] is True

        status, payload = raw_http(
            k_lan,
            "GET",
            "/v1/ping",
            headers={"Host": "bad host/path", "X-Bridge-Token": "tok"},
        )
        assert status == 403
        assert payload["code"] == "FORBIDDEN_HOST"


def test_read_only_mode_blocks_trade_mutations_but_allows_queries() -> None:
    with (
        MockQmtKernel(read_only=True) as kernel,
        contextlib.closing(BridgeHttpClient(kernel.url)) as client,
    ):
        assert client.ping()["read_only"] is True
        assert client.health()["read_only"] is True

        asset_resp = client.request_json("GET", "/v1/asset", params={"account_id": "8880001"})
        assert asset_resp["data"]["total_asset"] == 100_000.0

        with _assert_bridge_error("READ_ONLY"):
            client.place_order(_buy_payload())

        with _assert_bridge_error("READ_ONLY"):
            client.request_json(
                "POST",
                "/v1/orders/cancel",
                json_body={"account_id": "8880001", "order_id": 1},
            )

        with _assert_bridge_error("READ_ONLY"):
            client.cancel_all_orders()

        assert kernel.passorder_calls == []


def test_admin_pause_and_cancel_all() -> None:
    kernel = MockQmtKernel(order_callback_delay_sec=0.02)
    with kernel, contextlib.closing(BridgeHttpClient(kernel.url)) as client:
        client.ping()

        # 1. 正常报单 1（带幂等键）与幂等重复重试返回同一单号
        ack1 = client.place_order(_buy_payload(volume=100, price=10.0, req_id="req-pause-1"))
        oid1 = ack1["order_id"]
        ack1_dup = client.place_order(_buy_payload(volume=100, price=10.0, req_id="req-pause-1"))
        assert ack1_dup["duplicated"] is True
        assert ack1_dup["order_id"] == oid1

        # 2. 正常报单 2
        ack2 = client.place_order(_buy_payload(volume=100, price=10.0, req_id="req-pause-2"))
        assert ack2["order_id"] > oid1

        # 等待回报入账以便测试 pause + cancel_all
        time.sleep(0.08)

        # 3. 紧急暂停下单：新下单返回 TRADING_PAUSED，但允许一键全撤
        assert client.pause_trading(True)["trading_paused"] is True
        with _assert_bridge_error("TRADING_PAUSED"):
            client.place_order(_buy_payload(volume=100, price=10.0, req_id="req-paused"))

        cancel_res = client.cancel_all_orders()
        assert cancel_res["total"] == 2
        assert len(cancel_res["cancelled"]) == 2
        assert cancel_res["failed"] == []

        # 恢复下单状态并核查 /v1/health 不再包含已移除的 risk 字段
        assert client.pause_trading(False)["trading_paused"] is False
        health = client.health()
        assert "risk" not in health["trader"]
        assert health["poll"]["count"] >= 1


def test_xtbridge_doctor_cli_reports_ok_warnings_and_failures(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def run_doctor(
        trade_k: MockQmtKernel,
        *,
        data_k: MockQmtKernel | None = None,
        token: str | None = None,
    ) -> tuple[int, str]:
        argv = ["doctor", "--ip", trade_k.host, "--trade-port", str(trade_k.port)]
        if data_k is not None:
            argv.extend(["--data-port", str(data_k.port)])
        if token is not None:
            argv.extend(["--token", token])
        rc = _bootstrap.main(argv)
        return rc, capsys.readouterr().out

    # 1. Linux 单内核健康场景（默认模式，零警告）
    monkeypatch.setattr(sys, "platform", "linux")
    with MockQmtKernel(account_id="8880001", token="doc-tok") as single_k:
        rc_single, out_single = run_doctor(single_k, token="doc-tok")
        assert rc_single == 0
        assert "单内核模式" in out_single
        assert "失败 0 项, 警告 0 项" in out_single

    # 2. Linux 双内核健康场景（可选高级模式）
    with (
        MockQmtKernel(account_id="8880001", token="doc-tok") as trade_k,
        MockQmtKernel(account_id="", token="doc-tok") as data_k,
    ):
        rc, out = run_doctor(trade_k, data_k=data_k, token="doc-tok")
        assert rc == 0
        assert "连通性与版本校验通过" in out
        assert "独立行情内核连通通过" in out
        assert "失败 0 项, 警告 0 项" in out

        rc_bad, out_bad = run_doctor(trade_k, data_k=data_k, token="wrong")
        assert rc_bad == 1
        assert "UNAUTHORIZED" in out_bad

    # 3. 全开放无 Token + 只读模式 -> 退出码 0 但输出安全与只读 WARN
    with MockQmtKernel(
        account_id="8880001",
        allowed_ips=("0.0.0.0",),
        token="",
        read_only=True,
    ) as open_k:
        rc_warn, out_warn = run_doctor(open_k)
        assert rc_warn == 0
        assert "[WARN]" in out_warn
        assert "ALLOWED_IPS=['0.0.0.0']" in out_warn
        assert "READ_ONLY=True" in out_warn


def test_bootstrap_script_config_surface_and_version_validation() -> None:
    script = _bootstrap.BOOTSTRAP_SCRIPT
    assert "HOST =" not in script
    assert "MAX_ORDER_VALUE" not in script
    assert "MAX_ORDER_VOLUME" not in script
    assert "MAX_ORDERS_PER_MINUTE" not in script
    assert "MAX_ORDERS_PER_DAY" not in script
    assert 'XTBRIDGE_VERSION = "latest"' in script
    assert '"" 或 "latest"' not in script
    assert 'ALLOWED_IPS = ["127.0.0.1"]' in script
    assert "READ_ONLY = False" in script

    cfg = KernelConfig()
    assert cfg.allowed_ips == frozenset({"127.0.0.1"})
    for removed_attr in (
        "host",
        "max_order_value",
        "max_order_volume",
        "max_orders_per_minute",
        "max_orders_per_day",
    ):
        assert not hasattr(cfg, removed_attr)

    for bad_ver in ("", "   "):
        with pytest.raises(ValueError, match="XTBRIDGE_VERSION 不能为空"):
            mount({}, version=bad_ver, skip_upgrade=True)

    for bad_ips in ((), [], ("",), ("   ",)):
        with pytest.raises(ValueError, match="ALLOWED_IPS 不能为空"):
            mount({}, allowed_ips=bad_ips, skip_upgrade=True)

    with pytest.raises(ValueError, match="ALLOWED_IPS 不能为空"):
        KernelServer(KernelConfig(account_ids=("8880001",), port=0, allowed_ips=frozenset()))

    with contextlib.closing(KernelServer(KernelConfig(account_ids=("8880001",), port=0))) as srv:
        assert srv.bind_host == "127.0.0.1"

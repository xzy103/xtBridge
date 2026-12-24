"""内核安全准入、风控闸门、cancelError 回调、/v1/health 与 doctor 诊断测试。"""

from __future__ import annotations

import contextlib
import http.client
import json
import sys
import threading
import time
import warnings
from dataclasses import dataclass
from typing import Any

import pytest

import xtbridge
from mock_kernel import MockQmtKernel
from xtbridge import _bootstrap, _config, xtconstant
from xtbridge._state import reset_instance_state
from xtbridge._xtdata_remote import RemoteXtData
from xtbridge.client import BridgeError, BridgeHttpClient
from xtbridge.kernel import KernelConfig, KernelServer, mapper
from xtbridge.xttrader import XtQuantTrader, XtQuantTraderCallback
from xtbridge.xttype import StockAccount, XtCancelError, XtCancelOrderResponse

DEFAULT_ACCOUNT = StockAccount("8880001")


def _raw_http(
    kernel: MockQmtKernel,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, Any]]:
    with contextlib.closing(http.client.HTTPConnection(kernel.host, kernel.port, timeout=3.0)) as c:
        c.request(method, path, body=body, headers=headers or {})
        resp = c.getresponse()
        raw = resp.read().decode("utf-8")
        return resp.status, json.loads(raw)


@dataclass
class _MockCancelErrorObj:
    m_strAccountID: str = "8880001"
    m_strOrderSysID: str = ""
    m_strExchangeID: str = "SH"
    m_strRemark: str = ""


class _CancelEventCollector(XtQuantTraderCallback):
    def __init__(self) -> None:
        self.connected = threading.Event()
        self.cancel_errors: list[XtCancelError] = []
        self.cancel_resps: list[XtCancelOrderResponse] = []
        self.events_order: list[str] = []
        self._cond = threading.Condition()

    def on_connected(self) -> None:
        self.connected.set()

    def on_cancel_error(self, cancel_error: XtCancelError) -> None:
        with self._cond:
            self.cancel_errors.append(cancel_error)
            self.events_order.append("cancel_error")
            self._cond.notify_all()

    def on_cancel_order_stock_async_response(self, response: XtCancelOrderResponse) -> None:
        with self._cond:
            self.cancel_resps.append(response)
            self.events_order.append("cancel_resp")
            self._cond.notify_all()

    def wait_cancel_errors(self, count: int, timeout: float = 3.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._cond:
            while len(self.cancel_errors) < count:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return False
                self._cond.wait(rem)
            return True


# ======================== 1. cancelError_callback ========================


def test_cancel_error_callback_emits_sse_and_preserves_async_order() -> None:
    kernel = MockQmtKernel(order_callback_delay_sec=0.02, cancel_callback_delay_sec=0.02)
    cb = _CancelEventCollector()

    with kernel:
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port)
        trader = XtQuantTrader("", session=301, callback=cb)
        trader.start()
        try:
            assert trader.connect() == 0
            assert cb.connected.wait(timeout=3.0)

            oid = trader.order_stock(
                DEFAULT_ACCOUNT, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0
            )
            assert oid > 0
            # 等待委托回报拿到真实 sysid
            deadline = time.monotonic() + 2.0
            sysid = ""
            while time.monotonic() < deadline:
                orders = trader.query_stock_orders(DEFAULT_ACCOUNT)
                if orders and orders[0].order_sysid:
                    sysid = orders[0].order_sysid
                    break
                time.sleep(0.02)
            assert sysid

            # 模拟柜台异步通过 cancelError_callback 拒撤（同步 cancel() 返回 True）
            def _cancel_then_reject(req_sysid: str) -> bool:
                kernel._schedule_on_poll(
                    0.02,
                    lambda: kernel._globals["cancelError_callback"](
                        kernel.ctx,
                        _MockCancelErrorObj(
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
            assert cb.wait_cancel_errors(1, timeout=3.0)
            assert cb.cancel_errors[0].order_id == oid
            assert cb.cancel_errors[0].order_sysid == sysid
            assert cb.cancel_errors[0].market == xtconstant.SH_MARKET
            assert cb.cancel_errors[0].error_msg is not None
            assert "柜台拒绝撤单" in cb.cancel_errors[0].error_msg
            assert cb.events_order[:2] == ["cancel_resp", "cancel_error"]

            # 字符串形态的 cancel_info 也能通过 sysid 反查 order_id 与 market
            kernel.emit_cancel_error_callback(sysid, "重复撤单")
            assert cb.wait_cancel_errors(2, timeout=3.0)
            assert cb.cancel_errors[1].order_id == oid
            assert cb.cancel_errors[1].order_sysid == sysid
            assert cb.cancel_errors[1].market == xtconstant.SH_MARKET
            assert cb.cancel_errors[1].error_msg == "重复撤单"
        finally:
            trader.stop()


# ======================== 2. ALLOWED_IPS 与安全加固 ========================


def test_allowed_ips_bind_policy_and_dual_side_insecure_warnings() -> None:
    reset_instance_state()
    _config.reset_config()

    # 1. 默认 ALLOWED_IPS=[] 等价于仅本机 127.0.0.1，不触发不安全告警
    with MockQmtKernel(allowed_ips=()) as k_local:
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
        trader = XtQuantTrader("", session=302)
        trader.start()
        try:
            with pytest.warns(RuntimeWarning, match="ALLOWED_IPS"):
                assert trader.connect() == 0
        finally:
            trader.stop()

        # 同一 boot_id 去重，不会重复刷屏
        remote = RemoteXtData(enable_hello_getter=lambda: False)
        xtbridge.connect(ip=k_open.host, data_port=k_open.port)
        try:
            with warnings.catch_warnings(record=True) as rec_warns:
                warnings.simplefilter("always")
                remote.connect()
            assert not any("ALLOWED_IPS" in str(w.message) for w in rec_warns)
        finally:
            remote.disconnect()

    # 3. ALLOWED_IPS=["0.0.0.0"] 但配置了 API_TOKEN -> 不触发不安全告警
    reset_instance_state()
    with MockQmtKernel(allowed_ips=("0.0.0.0",), token="strong-token") as k_tok:
        assert k_tok.server is not None
        assert k_tok.server.bind_host == "0.0.0.0"
        assert k_tok.server.insecure_open is False

        xtbridge.connect(ip=k_tok.host, trade_port=k_tok.port, token="strong-token")
        trader = XtQuantTrader("", session=303)
        trader.start()
        try:
            with warnings.catch_warnings(record=True) as rec_warns:
                warnings.simplefilter("always")
                assert trader.connect() == 0
            assert not any("ALLOWED_IPS" in str(w.message) for w in rec_warns)
        finally:
            trader.stop()

    # 4. xtbridge.connect() 配置非本机 IP 且无 token 时立即告警；带 token 不告警
    with pytest.warns(RuntimeWarning, match="非本机地址"):
        xtbridge.connect(ip="192.168.1.88", trade_port=18766)

    with warnings.catch_warnings(record=True) as rec_warns:
        warnings.simplefilter("always")
        xtbridge.connect(ip="192.168.1.88", trade_port=18766, token="tok")
    assert not any("非本机地址" in str(w.message) for w in rec_warns)


def test_host_and_origin_header_protection() -> None:
    # 仅本机内核：拒绝非本机 Host（防 DNS Rebinding）与浏览器 Origin 头
    with MockQmtKernel(allowed_ips=()) as k_local:
        status, payload = _raw_http(
            k_local,
            "GET",
            "/v1/ping",
            headers={"Host": "evil.example:18766"},
        )
        assert status == 403 and payload["code"] == "FORBIDDEN_HOST"

        status, payload = _raw_http(
            k_local,
            "GET",
            "/v1/ping",
            headers={"Origin": "https://evil.example"},
        )
        assert status == 403 and payload["code"] == "FORBIDDEN_ORIGIN"

        status, payload = _raw_http(
            k_local,
            "GET",
            "/v1/ping",
            headers={"Host": f"localhost:{k_local.port}"},
        )
        assert status == 200 and payload["ok"] is True

    # 跨机内核：允许局域网 Host，但仍拒绝 Origin 与非法 Host
    with MockQmtKernel(allowed_ips=("0.0.0.0",), token="tok") as k_lan:
        status, payload = _raw_http(
            k_lan,
            "GET",
            "/v1/ping",
            headers={"Host": f"192.168.1.50:{k_lan.port}", "X-Bridge-Token": "tok"},
        )
        assert status == 200 and payload["ok"] is True

        status, payload = _raw_http(
            k_lan,
            "GET",
            "/v1/ping",
            headers={"Host": "bad host/path", "X-Bridge-Token": "tok"},
        )
        assert status == 403 and payload["code"] == "FORBIDDEN_HOST"


# ======================== 3. 只读模式、风控闸门与紧急控制 ========================


def test_read_only_mode_blocks_trade_mutations_but_allows_queries() -> None:
    with MockQmtKernel(read_only=True) as kernel:
        xtbridge.connect(ip=kernel.host, trade_port=kernel.port)
        with contextlib.closing(BridgeHttpClient(kernel.url)) as client:
            ping = client.ping()
            assert ping["read_only"] is True
            health = client.health()
            assert health["read_only"] is True

            # 查询正常放行
            asset_resp = client.request_json("GET", "/v1/asset", params={"account_id": "8880001"})
            assert asset_resp["data"]["total_asset"] == 100_000.0

            # 报单、撤单、一键全撤全部返回 READ_ONLY
            with pytest.raises(BridgeError) as exc_order:
                client.place_order(
                    {
                        "account_id": "8880001",
                        "stock_code": "600000.SH",
                        "order_type": xtconstant.STOCK_BUY,
                        "order_volume": 100,
                        "price_type": xtconstant.FIX_PRICE,
                        "price": 10.0,
                    }
                )
            assert exc_order.value.code == "READ_ONLY"

            with pytest.raises(BridgeError) as exc_cancel:
                client.request_json(
                    "POST",
                    "/v1/orders/cancel",
                    json_body={"account_id": "8880001", "order_id": 1},
                )
            assert exc_cancel.value.code == "READ_ONLY"

            with pytest.raises(BridgeError) as exc_all:
                client.cancel_all_orders()
            assert exc_all.value.code == "READ_ONLY"

        assert kernel.passorder_calls == []


def test_risk_limits_and_admin_pause_and_cancel_all() -> None:
    kernel = MockQmtKernel(
        max_order_value=2_000.0,
        max_order_volume=300,
        max_orders_per_minute=2,
        max_orders_per_day=3,
        blocked_codes=("600519.SH",),
        order_callback_delay_sec=0.02,
    )
    with kernel, contextlib.closing(BridgeHttpClient(kernel.url)) as client:
        client.ping()

        def _order(
            code: str = "600000.SH",
            vol: int = 100,
            price: float = 10.0,
            req_id: str = "",
        ) -> dict[str, Any]:
            payload: dict[str, Any] = {
                "account_id": "8880001",
                "stock_code": code,
                "order_type": xtconstant.STOCK_BUY,
                "order_volume": vol,
                "price_type": xtconstant.FIX_PRICE,
                "price": price,
            }
            if req_id:
                payload["client_req_id"] = req_id
            return client.place_order(payload)

        # 1. 黑名单拦截
        with pytest.raises(BridgeError) as e1:
            _order(code="600519.SH", vol=100, price=10.0)
        assert e1.value.code == "RISK_REJECTED"

        # 2. 单笔股数上限拦截
        with pytest.raises(BridgeError) as e2:
            _order(vol=400, price=1.0)
        assert e2.value.code == "RISK_REJECTED"

        # 3. 单笔金额上限拦截（300 * 10 = 3000 > 2000）
        with pytest.raises(BridgeError) as e3:
            _order(vol=300, price=10.0)
        assert e3.value.code == "RISK_REJECTED"

        # 4. 正常报单 1（带幂等键）与幂等重复重试不应重复计次
        ack1 = _order(vol=100, price=10.0, req_id="req-risk-1")
        oid1 = ack1["order_id"]
        ack1_dup = _order(vol=100, price=10.0, req_id="req-risk-1")
        assert ack1_dup["duplicated"] is True and ack1_dup["order_id"] == oid1

        # 5. 正常报单 2 -> 触及每分钟 2 笔上限，第 3 笔被拦截
        ack2 = _order(vol=100, price=10.0, req_id="req-risk-2")
        assert ack2["order_id"] > oid1
        with pytest.raises(BridgeError) as e4:
            _order(vol=100, price=10.0, req_id="req-risk-3")
        assert e4.value.code == "RISK_REJECTED"

        # 等待回报入账以便测试 pause + cancel_all
        time.sleep(0.08)

        # 6. 紧急暂停下单：新下单返回 TRADING_PAUSED，但允许一键全撤
        pause_res = client.pause_trading(True)
        assert pause_res["trading_paused"] is True
        with pytest.raises(BridgeError) as e5:
            _order(vol=100, price=10.0, req_id="req-paused")
        assert e5.value.code == "TRADING_PAUSED"

        cancel_res = client.cancel_all_orders()
        assert cancel_res["total"] == 2
        assert len(cancel_res["cancelled"]) == 2
        assert cancel_res["failed"] == []

        # 恢复下单状态并核查 /v1/health 风控统计
        assert client.pause_trading(False)["trading_paused"] is False
        health = client.health()
        risk = health["trader"]["risk"]
        assert risk["orders_today"] == 2
        assert risk["orders_last_minute"] == 2
        assert risk["rejected_count"] == 5
        assert risk["blocked_codes_count"] == 1
        assert health["poll"]["count"] >= 1


# ======================== 4. /v1/health 与 xtbridge doctor ========================


def test_xtbridge_doctor_cli_reports_ok_warnings_and_failures(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # 1. Linux 双内核健康场景
    monkeypatch.setattr(sys, "platform", "linux")
    with (
        MockQmtKernel(account_id="8880001", token="doc-tok") as trade_k,
        MockQmtKernel(account_id="", token="doc-tok") as data_k,
    ):
        rc = _bootstrap.main(
            [
                "doctor",
                "--ip",
                trade_k.host,
                "--trade-port",
                str(trade_k.port),
                "--data-port",
                str(data_k.port),
                "--token",
                "doc-tok",
            ]
        )
        out = capsys.readouterr().out
        assert rc == 0
        assert "连通性与版本校验通过" in out
        assert "独立行情内核连通通过" in out
        assert "失败 0 项" in out

        # Token 错误 -> 返回非零退出码
        rc_bad = _bootstrap.main(
            [
                "doctor",
                "--ip",
                trade_k.host,
                "--trade-port",
                str(trade_k.port),
                "--data-port",
                str(data_k.port),
                "--token",
                "wrong",
            ]
        )
        out_bad = capsys.readouterr().out
        assert rc_bad == 1
        assert "UNAUTHORIZED" in out_bad

    # 2. 全开放无 Token + 只读模式 + 复用单内核 -> 退出码 0 但输出多项 WARN
    with MockQmtKernel(
        account_id="8880001",
        allowed_ips=("0.0.0.0",),
        token="",
        read_only=True,
    ) as open_k:
        rc_warn = _bootstrap.main(
            [
                "doctor",
                "--ip",
                open_k.host,
                "--trade-port",
                str(open_k.port),
            ]
        )
        out_warn = capsys.readouterr().out
        assert rc_warn == 0
        assert "[WARN]" in out_warn
        assert "ALLOWED_IPS=['0.0.0.0']" in out_warn
        assert "READ_ONLY=True" in out_warn


def test_bootstrap_script_has_no_host_and_has_risk_and_read_only() -> None:
    script = _bootstrap.BOOTSTRAP_SCRIPT
    assert "HOST =" not in script
    assert "ALLOWED_IPS = []" in script
    assert "READ_ONLY = False" in script
    assert "MAX_ORDER_VALUE = 0.0" in script
    assert "MAX_ORDERS_PER_MINUTE = 0" in script
    assert "BLOCKED_CODES = []" in script
    # 确认 KernelConfig 已无 host 字段
    assert not hasattr(KernelConfig(), "host")
    with contextlib.closing(KernelServer(KernelConfig(account_ids=("8880001",), port=0))) as srv:
        assert srv.bind_host == "127.0.0.1"

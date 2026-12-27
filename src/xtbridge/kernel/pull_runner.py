"""大 QMT 历史回测（模型研究）Pull-on-Start 执行器（零第三方依赖、零读本地文件）。

在大 QMT 回测模式（``do_back_test=True``）中：
- ``init(ContextInfo)`` 向外部编辑器启动的本地代码服务发起一次同步 HTTP GET 拉取最新多文件源码包
- 复用 ``NativeRunner`` 完成内存编译、多文件导入、免 ``TYPE_CHECKING`` 绑定与 ``linecache`` 注册
- ``handlebar(ContextInfo)`` 直接调用已编译函数，高频日志内存合批上报，零逐条 HTTP 阻塞
"""

from __future__ import annotations

import contextlib
import json
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any

from .. import __version__
from .audit import AuditLogger
from .native_runner import NativeRunner

DEFAULT_PULL_TIMEOUT = 3.0
DEFAULT_LOG_BATCH_SIZE = 200
DEFAULT_LOG_FLUSH_INTERVAL = 0.5


class PullRunner:
    """大 QMT 回测 Pull 模式运行时。"""

    def __init__(
        self,
        *,
        pull_url: str,
        target_globals: dict[str, Any],
        qmt_globals_snapshot: dict[str, Any],
        token: str = "",
        read_only: bool = False,
        timeout: float = DEFAULT_PULL_TIMEOUT,
        log_batch_size: int = DEFAULT_LOG_BATCH_SIZE,
        log_flush_interval: float = DEFAULT_LOG_FLUSH_INTERVAL,
        enable_audit_log: bool = False,
        audit_log_dir: str = "userdata/logs",
        audit_echo: bool = True,
    ) -> None:
        self.pull_url = pull_url.rstrip("/")
        self.token = token
        self.timeout = max(0.5, float(timeout))
        self.log_batch_size = max(1, int(log_batch_size))
        self.log_flush_interval = max(0.05, float(log_flush_interval))

        self.logger = AuditLogger(
            log_dir=audit_log_dir,
            enabled=enable_audit_log,
            echo=audit_echo,
        )
        self._pending_logs: list[dict[str, Any]] = []
        self._last_flush_mono: float = time.monotonic()
        self._started_mono: float = time.monotonic()
        self._flushed_done: bool = False

        boot_id = f"pull-{int(time.time() * 1000)}"
        self.runner = NativeRunner(
            boot_id=boot_id,
            instance_tag="pull",
            target_globals=target_globals,
            qmt_globals_snapshot=qmt_globals_snapshot,
            read_only=read_only,
            logger=self.logger,
            on_log=self._on_log,
        )

    def _headers(self, *, content_json: bool = False) -> dict[str, str]:
        headers = {
            "X-Bridge-Version": __version__,
            "Connection": "close",
        }
        if self.token:
            headers["X-Bridge-Token"] = self.token
        if content_json:
            headers["Content-Type"] = "application/json; charset=utf-8"
        return headers

    def _on_log(self, item: dict[str, Any]) -> None:
        payload = item.get("payload")
        if isinstance(payload, dict):
            self._pending_logs.append(payload)

    def _fetch_bundle(self) -> tuple[dict[str, Any], str]:
        url = f"{self.pull_url}/v1/pull/bundle"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8")
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise RuntimeError(
                f"回测拉取源码失败 ({url}): {exc}。"
                "请先在外部编辑器运行策略脚本（native.run(backtest=True, port=...)）。"
            ) from exc

        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"回测代码服务返回了无效 JSON ({url}): {exc}") from exc

        if not isinstance(parsed, dict) or not parsed.get("ok"):
            msg = parsed.get("msg", "unknown error") if isinstance(parsed, dict) else "bad response"
            raise RuntimeError(f"回测代码服务拒绝拉取 ({url}): {msg}")

        data = parsed.get("data")
        if not isinstance(data, dict) or not isinstance(data.get("files"), dict):
            raise RuntimeError(f"回测代码服务载荷缺少 files 字段 ({url})")
        return data["files"], str(data.get("entry", ""))

    def flush_logs(self, *, done: bool = False) -> None:
        send_done = done and not self._flushed_done
        if not self._pending_logs and not send_done:
            return
        batch = list(self._pending_logs)
        self._pending_logs.clear()
        self._last_flush_mono = time.monotonic()

        body_obj: dict[str, Any] = {"logs": batch, "done": send_done}
        if send_done:
            self._flushed_done = True
            st = self.runner.status()
            body_obj["summary"] = {
                "entry": st.get("entry", ""),
                "code_hash": st.get("code_hash", ""),
                "handlebar_count": st.get("handlebar_count", 0),
                "consecutive_errors": st.get("consecutive_errors", 0),
                "elapsed_ms": round((time.monotonic() - self._started_mono) * 1000.0, 2),
            }

        data_bytes = json.dumps(body_obj, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            f"{self.pull_url}/v1/pull/logs",
            data=data_bytes,
            headers=self._headers(content_json=True),
            method="POST",
        )
        with (
            contextlib.suppress(Exception),
            urllib.request.urlopen(req, timeout=self.timeout) as resp,
        ):
            resp.read()

    def _maybe_flush(self) -> None:
        if len(self._pending_logs) >= self.log_batch_size or (
            self._pending_logs
            and (time.monotonic() - self._last_flush_mono) >= self.log_flush_interval
        ):
            self.flush_logs(done=False)

    def on_init(self, ctx: Any) -> dict[str, Any]:
        self._started_mono = time.monotonic()
        self._flushed_done = False
        self.runner.set_context(ctx)
        files, entry = self._fetch_bundle()
        res = self.runner.deploy(files, entry=entry, mode="reinit", run_init=True)
        self.flush_logs(done=False)
        return res

    def on_after_init(self, ctx: Any) -> None:
        self.runner.dispatch_after_init(ctx)
        self.flush_logs(done=False)

    def on_handlebar(self, ctx: Any) -> None:
        self.runner.dispatch_handlebar(ctx)
        is_last = False
        is_last_fn = getattr(ctx, "is_last_bar", None)
        if callable(is_last_fn):
            with contextlib.suppress(Exception):
                is_last = bool(is_last_fn())
        if is_last:
            self.flush_logs(done=True)
        else:
            self._maybe_flush()

    def on_callback(self, callback_name: str, ctx: Any, *args: Any) -> None:
        self.runner.dispatch_callback(callback_name, ctx, *args)
        self._maybe_flush()

    def on_stop(self, ctx: Any) -> None:
        self.runner.set_context(ctx)
        with contextlib.suppress(Exception):
            self.runner.reset()
        self.flush_logs(done=True)


def _make_lifecycle_cb(
    cb_name: str,
    method_name: str,
    get_pull: Callable[[], PullRunner | None],
    get_server: Callable[[], Any] | None,
) -> Callable[[Any], None]:
    def _cb(ContextInfo: Any) -> None:
        if (pull := get_pull()) is not None:
            getattr(pull, method_name)(ContextInfo)
        elif get_server is not None and (srv := get_server()) is not None:
            getattr(srv, method_name)(ContextInfo)

    _cb.__name__ = cb_name
    return _cb


def _make_trade_cb(
    cb_name: str,
    srv_method: str,
    get_pull: Callable[[], PullRunner | None],
    get_server: Callable[[], Any] | None,
    *,
    with_msg: bool = False,
) -> Callable[..., None]:
    if with_msg:

        def _cb_with_msg(ContextInfo: Any, info: Any, msg: str = "") -> None:
            if (pull := get_pull()) is not None:
                pull.on_callback(cb_name, ContextInfo, info, msg)
            elif get_server is not None and (srv := get_server()) is not None:
                getattr(srv, srv_method)(ContextInfo, info, msg)

        _cb_with_msg.__name__ = cb_name
        return _cb_with_msg

    def _cb(ContextInfo: Any, info: Any) -> None:
        if (pull := get_pull()) is not None:
            pull.on_callback(cb_name, ContextInfo, info)
        elif get_server is not None and (srv := get_server()) is not None:
            getattr(srv, srv_method)(ContextInfo, info)

    _cb.__name__ = cb_name
    return _cb


def install_qmt_callbacks(
    target_globals: dict[str, Any],
    *,
    init_fn: Callable[[Any], None],
    stop_fn: Callable[[Any], None],
    get_pull: Callable[[], PullRunner | None],
    get_server: Callable[[], Any] | None = None,
    extra: dict[str, Any] | None = None,
) -> None:
    """将大 QMT 生命周期与 6 个交易回调统一绑定到策略全局命名空间。"""
    bindings: dict[str, Any] = {
        "init": init_fn,
        "after_init": _make_lifecycle_cb("after_init", "on_after_init", get_pull, get_server),
        "handlebar": _make_lifecycle_cb("handlebar", "on_handlebar", get_pull, get_server),
        "stop": stop_fn,
        "account_callback": _make_trade_cb(
            "account_callback", "on_account_callback", get_pull, get_server
        ),
        "order_callback": _make_trade_cb(
            "order_callback", "on_order_callback", get_pull, get_server
        ),
        "deal_callback": _make_trade_cb("deal_callback", "on_deal_callback", get_pull, get_server),
        "position_callback": _make_trade_cb(
            "position_callback", "on_position_callback", get_pull, get_server
        ),
        "orderError_callback": _make_trade_cb(
            "orderError_callback", "on_order_error_callback", get_pull, get_server, with_msg=True
        ),
        "cancelError_callback": _make_trade_cb(
            "cancelError_callback", "on_cancel_error_callback", get_pull, get_server, with_msg=True
        ),
    }
    if extra:
        bindings.update(extra)
    target_globals.update(bindings)


def mount_pull(
    target_globals: dict[str, Any],
    *,
    url: str = "http://127.0.0.1:18766",
    token: str = "",
    read_only: bool = False,
    timeout: float = DEFAULT_PULL_TIMEOUT,
    log_batch_size: int = DEFAULT_LOG_BATCH_SIZE,
    log_flush_interval: float = DEFAULT_LOG_FLUSH_INTERVAL,
) -> None:
    """将大 QMT 回测 Pull 模式入口挂载到策略全局命名空间。"""
    qmt_globals_snapshot = dict(target_globals)
    active_pull: PullRunner | None = None

    def init(ContextInfo: Any) -> None:
        nonlocal active_pull
        active_pull = PullRunner(
            pull_url=url,
            target_globals=target_globals,
            qmt_globals_snapshot=qmt_globals_snapshot,
            token=token,
            read_only=read_only,
            timeout=timeout,
            log_batch_size=log_batch_size,
            log_flush_interval=log_flush_interval,
        )
        active_pull.on_init(ContextInfo)

    def stop(ContextInfo: Any) -> None:
        nonlocal active_pull
        if active_pull is not None:
            active_pull.on_stop(ContextInfo)
            active_pull = None

    install_qmt_callbacks(
        target_globals,
        init_fn=init,
        stop_fn=stop,
        get_pull=lambda: active_pull,
    )

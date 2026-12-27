"""纯标准库跨平台文件监听与自动热重载器（内部模块）。"""

from __future__ import annotations

import datetime
import os
import pathlib
import sys
import threading
import time
from collections.abc import Callable
from typing import TextIO

from ..client import BridgeError
from ._client import (
    _IGNORED_DIR_NAMES,
    DEFAULT_SSE_RECONNECT_DELAYS,
    DeployResult,
    NativeClient,
    NativeLogEvent,
    NativeLogStream,
)


def _snapshot_tree(target: pathlib.Path) -> dict[str, tuple[int, int]]:
    """采样单文件或目录下全部 ``.py`` 文件的 ``(mtime_ns, size)`` 快照。"""
    if target.is_file():
        try:
            st = target.stat()
        except OSError:
            return {}
        return {str(target): (st.st_mtime_ns, st.st_size)}

    snap: dict[str, tuple[int, int]] = {}
    for dirpath, dirnames, filenames in os.walk(target):
        dirnames[:] = sorted(
            d for d in dirnames if d not in _IGNORED_DIR_NAMES and not d.startswith(".")
        )
        cur = pathlib.Path(dirpath)
        for fname in filenames:
            if not fname.endswith(".py") or fname.startswith("."):
                continue
            fpath = cur / fname
            try:
                st = fpath.stat()
            except OSError:
                continue
            snap[str(fpath)] = (st.st_mtime_ns, st.st_size)
    return snap


def format_log_event(ev: NativeLogEvent) -> str:
    """将远端日志事件格式化为简洁可读的终端行。"""
    dt = (
        datetime.datetime.fromtimestamp(ev.ts).strftime("%H:%M:%S.%f")[:-3]
        if ev.ts > 0
        else "--:--:--.---"
    )
    if ev.level == "stdout":
        return f"[{dt}] {ev.text}"
    if ev.level == "snapshot":
        return f"[{dt}] [SNAPSHOT:{ev.source}] {ev.text}"
    return f"[{dt}] [{ev.level.upper()}:{ev.source}] {ev.text}"


class NativeWatcher:
    """监听本地策略文件变更并自动推送至大 QMT 热重载，同时展示实时日志流。"""

    def __init__(
        self,
        client: NativeClient,
        target: str | os.PathLike[str],
        *,
        entry: str = "",
        mode: str = "hot",
        poll_interval: float = 0.25,
        debounce: float = 0.2,
        show_logs: bool = True,
        out: TextIO | None = None,
        on_deploy: Callable[[DeployResult], None] | None = None,
        reconnect_delays: tuple[float, ...] = DEFAULT_SSE_RECONNECT_DELAYS,
    ) -> None:
        self.client = client
        self.target = pathlib.Path(target).expanduser().resolve()
        if not self.target.exists():
            raise FileNotFoundError(f"监听路径不存在: {self.target}")
        self.entry = entry
        self.mode = mode
        self.poll_interval = max(0.05, float(poll_interval))
        self.debounce = max(0.0, float(debounce))
        self.show_logs = show_logs
        self._out = out if out is not None else sys.stdout
        self._on_deploy = on_deploy
        self._reconnect_delays = reconnect_delays

        self._stop_event = threading.Event()
        self._push_lock = threading.Lock()
        self._log_stream: NativeLogStream | None = None
        self.push_count: int = 0
        self.last_result: DeployResult | None = None

    def _write_line(self, msg: str) -> None:
        self._out.write(msg + "\n")
        self._out.flush()

    def _on_remote_log(self, ev: NativeLogEvent) -> None:
        if self.show_logs:
            self._write_line(format_log_event(ev))

    def _on_kernel_restart(self, old_boot: str, new_boot: str) -> None:
        self._write_line(
            f"[xtbridge.native] 检测到内核重启 ({old_boot} -> {new_boot})，自动重新推送最新代码..."
        )
        self.push_once(reason="kernel_restart", mode="reinit")

    def push_once(self, *, reason: str = "change", mode: str | None = None) -> DeployResult | None:
        eff_mode = mode or self.mode
        with self._push_lock:
            try:
                res = self.client.push(self.target, entry=self.entry, mode=eff_mode)
            except (BridgeError, OSError, ValueError) as exc:
                self._write_line(f"[xtbridge.native] 推送失败 ({reason}): {exc}")
                return None

            self.push_count += 1
            self.last_result = res
            hooks = ",".join(res.hooks_called) if res.hooks_called else "-"
            self._write_line(
                f"[xtbridge.native] 已重载 ({reason}) gen={res.generation} entry={res.entry} "
                f"files={len(res.files)} hash={res.code_hash} hooks={hooks} ({res.elapsed_ms}ms)"
            )
            if res.hook_error:
                self._write_line(f"[xtbridge.native] 钩子执行异常:\n{res.hook_error.rstrip()}")
            if self._on_deploy is not None:
                self._on_deploy(res)
            return res

    def stop(self) -> None:
        self._stop_event.set()
        if self._log_stream is not None:
            self._log_stream.stop()
            self._log_stream = None

    def run(self, *, initial_push: bool = True) -> int:
        """阻塞运行监听循环，直到收到 ``KeyboardInterrupt`` 或外部调用 ``stop()``。"""
        self._stop_event.clear()
        self._write_line(
            f"[xtbridge.native] 正在监听 {self.target} -> {self.client.config.base_url} "
            f"(mode={self.mode}, Ctrl+C 退出)"
        )
        self._log_stream = self.client.start_log_stream(
            self._on_remote_log,
            on_restart=self._on_kernel_restart,
            reconnect_delays=self._reconnect_delays,
        )
        self._log_stream.wait_connected(timeout=2.0)

        prev_snap = _snapshot_tree(self.target)
        if initial_push:
            self.push_once(reason="initial")

        pending_change_at: float | None = None
        try:
            while not self._stop_event.is_set():
                self._stop_event.wait(self.poll_interval)
                if self._stop_event.is_set():
                    break
                cur_snap = _snapshot_tree(self.target)
                now = time.monotonic()
                if cur_snap != prev_snap:
                    prev_snap = cur_snap
                    pending_change_at = now
                if pending_change_at is not None and (now - pending_change_at) >= self.debounce:
                    pending_change_at = None
                    self.push_once(reason="saved")
        except KeyboardInterrupt:
            self._write_line("\n[xtbridge.native] 已停止监听。")
        finally:
            self.stop()
        return 0

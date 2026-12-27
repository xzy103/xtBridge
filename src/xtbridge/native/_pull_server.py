"""大 QMT 历史回测 Pull 模式本地代码与日志接收服务（纯标准库，内部模块）。"""

from __future__ import annotations

import collections
import contextlib
import hashlib
import hmac
import http.server
import json
import os
import pathlib
import sys
import threading
import time
import warnings
from typing import Any, TextIO, cast

from .._config import is_loopback_ip
from ._client import DEFAULT_PULL_PORT, NativeLogEvent, collect_source_bundle
from ._watcher import format_log_event

_MAX_LOG_BODY_BYTES = 4 * 1024 * 1024
_MAX_RECEIVED_LOGS = 2000


def _bundle_hash(entry: str, files: dict[str, dict[str, str]]) -> str:
    h = hashlib.sha256()
    h.update(entry.encode("utf-8"))
    for mod in sorted(files):
        item = files[mod]
        h.update(b"\x00")
        h.update(mod.encode("utf-8"))
        h.update(b"\x00")
        h.update(str(item.get("code", "")).encode("utf-8"))
    return h.hexdigest()[:16]


class _PullHttpServer(http.server.ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        owner: NativePullServer,
    ) -> None:
        self.owner = owner
        super().__init__(server_address, _PullRequestHandler)


class _PullRequestHandler(http.server.BaseHTTPRequestHandler):
    def _owner(self) -> NativePullServer:
        return cast(_PullHttpServer, self.server).owner

    def log_message(self, format: str, *args: Any) -> None:
        return None

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _check_token(self) -> bool:
        expected = self._owner().token
        if not expected:
            return True
        provided = self.headers.get("X-Bridge-Token", "")
        if not provided or not hmac.compare_digest(provided, expected):
            self._send_json(401, {"ok": False, "code": "UNAUTHORIZED", "msg": "invalid token"})
            return False
        return True

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path != "/v1/pull/bundle":
            self._send_json(404, {"ok": False, "code": "NOT_FOUND", "msg": f"not found: {path}"})
            return
        if not self._check_token():
            return
        try:
            owner = self._owner()
            files, entry_mod = collect_source_bundle(
                owner.target,
                entry=owner.entry,
            )
        except Exception as exc:
            self._send_json(500, {"ok": False, "code": "BUNDLE_ERROR", "msg": str(exc)})
            return

        code_hash = _bundle_hash(entry_mod, files)
        owner._record_pull(entry_mod, len(files), code_hash)
        self._send_json(
            200,
            {
                "ok": True,
                "data": {
                    "entry": entry_mod,
                    "files": files,
                    "code_hash": code_hash,
                    "ts": time.time(),
                },
            },
        )

    def do_POST(self) -> None:
        path = self.path.split("?", 1)[0]
        if path != "/v1/pull/logs":
            self._send_json(404, {"ok": False, "code": "NOT_FOUND", "msg": f"not found: {path}"})
            return
        if not self._check_token():
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._send_json(400, {"ok": False, "code": "INVALID_PARAM", "msg": "invalid length"})
            return
        if length < 0 or length > _MAX_LOG_BODY_BYTES:
            self._send_json(413, {"ok": False, "code": "BODY_TOO_LARGE", "msg": "body too large"})
            return
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            req = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            self._send_json(400, {"ok": False, "code": "INVALID_PARAM", "msg": str(exc)})
            return
        if not isinstance(req, dict):
            self._send_json(400, {"ok": False, "code": "INVALID_PARAM", "msg": "expected object"})
            return
        self._owner()._handle_logs(req)
        self._send_json(200, {"ok": True, "data": {"received": len(req.get("logs") or [])}})


class NativePullServer:
    """本地回测代码拉取服务：响应大 QMT ``init()`` 的实时源码拉取并打印批量回传日志。"""

    def __init__(
        self,
        target: str | os.PathLike[str],
        *,
        entry: str = "",
        host: str = "127.0.0.1",
        port: int = DEFAULT_PULL_PORT,
        token: str = "",
        out: TextIO | None = None,
        max_received_logs: int = _MAX_RECEIVED_LOGS,
    ) -> None:
        self.target = pathlib.Path(target).expanduser().resolve()
        if not self.target.exists():
            raise FileNotFoundError(f"目标路径不存在: {self.target}")
        self.entry = entry
        self.host = host.strip() or "127.0.0.1"
        self.token = token
        self._out = out if out is not None else sys.stdout
        self._write_lock = threading.Lock()
        self._state_lock = threading.Lock()

        if not is_loopback_ip(self.host) and not self.token:
            warnings.warn(
                f"安全警告: 回测代码服务监听非本机地址 ({self.host}) 且未配置 token，"
                "跨机使用强烈建议配置 token。",
                RuntimeWarning,
                stacklevel=2,
            )

        self._httpd = _PullHttpServer((self.host, int(port)), self)
        self.port: int = int(self._httpd.server_address[1])
        self.pull_count: int = 0
        self.received_logs: collections.deque[NativeLogEvent] = collections.deque(
            maxlen=max(1, int(max_received_logs))
        )
        self.last_summary: dict[str, Any] = {}
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def _write_line(self, msg: str) -> None:
        with self._write_lock:
            self._out.write(msg + "\n")
            self._out.flush()

    def _record_pull(self, entry_mod: str, file_count: int, code_hash: str) -> None:
        with self._state_lock:
            self.pull_count += 1
            count = self.pull_count
        self._write_line(
            f"[xtbridge.native] 回测第 {count} 次拉取源码: "
            f"entry={entry_mod} files={file_count} hash={code_hash}"
        )

    def _handle_logs(self, req: dict[str, Any]) -> None:
        raw_logs = req.get("logs") or []
        if isinstance(raw_logs, list):
            for item in raw_logs:
                if not isinstance(item, dict):
                    continue
                ev = NativeLogEvent(
                    seq=int(item.get("seq", 0)),
                    level=str(item.get("level", "info")),
                    source=str(item.get("source", "strategy")),
                    text=str(item.get("text", "")),
                    generation=int(item.get("generation", 0)),
                    ts=float(item.get("ts", 0.0)),
                    raw=item,
                )
                with self._state_lock:
                    self.received_logs.append(ev)
                self._write_line(format_log_event(ev))

        if req.get("done"):
            summary = req.get("summary")
            if isinstance(summary, dict):
                with self._state_lock:
                    self.last_summary = summary
                self._write_line(
                    "[xtbridge.native] 回测完成: "
                    f"bars={summary.get('handlebar_count', 0)} "
                    f"elapsed={summary.get('elapsed_ms', 0)}ms "
                    f"errors={summary.get('consecutive_errors', 0)}"
                )

    def start_background(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            kwargs={"poll_interval": 0.1},
            name=f"xtbridge-pull-server-{self.port}",
            daemon=True,
        )
        self._thread.start()

    def serve_forever(self) -> int:
        self._write_line(
            f"[xtbridge.native] 回测 Pull 代码服务已启动: {self.url}/v1/pull/bundle "
            f"(监听 {self.target}，在大 QMT 中点击“回测”即可自动拉取最新代码，Ctrl+C 退出)"
        )
        try:
            self._httpd.serve_forever(poll_interval=0.2)
        except KeyboardInterrupt:
            self._write_line("\n[xtbridge.native] 回测 Pull 服务已停止。")
        finally:
            self.close()
        return 0

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._httpd.shutdown()
        with contextlib.suppress(Exception):
            self._httpd.server_close()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=2.0)
        self._thread = None

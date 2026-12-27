"""大 QMT 原生策略零依赖远程调试引擎（独立 Socket RemotePdb 与轻量 DAP Server）。

严格遵守大 QMT 运行时约束：
- 零第三方依赖、零本地磁盘文件读取（全部源码查询命中内存 ``linecache.cache``）
- 调试通信运行在独立 TCP Socket 通道，不复用 ``poll_io`` 主循环
- 仅追踪用户策略虚拟文件，不对大 QMT 内部代码产生 ``settrace`` 开销
- 内置防卡死护栏：断点驻留超时自动恢复、客户端断开自动清理断点并恢复、``nosigint=True``
"""

from __future__ import annotations

import bdb
import contextlib
import json
import linecache
import os
import pdb
import queue
import secrets
import socket
import sys
import threading
import time
import types
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, cast

from .audit import AuditLogger

DEFAULT_DEBUG_TIMEOUT = 60.0
DEFAULT_CONNECT_WAIT = 15.0
_LIVE_DEBUG_WARNING = (
    "当前内核配置了资金账号：断点暂停会阻塞大 QMT 主线程的行情回调与界面响应，"
    "请勿在实盘高频期间长时间驻留（超时将自动恢复执行）。"
)
_DAP_OPEN_WARNING = (
    "安全警告: DAP 调试服务无令牌鉴权且当前 ALLOWED_IPS 包含 0.0.0.0，"
    "同网段任意主机均可直连调试端口；跨机调试建议在 ALLOWED_IPS 中指定精确客户端 IP。"
)


def _create_listen_socket(bind_host: str, port: int) -> tuple[socket.socket, int]:
    """创建并绑定调试监听 socket，失败时确保关闭句柄避免泄漏。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock_opt = getattr(socket, "SO_EXCLUSIVEADDRUSE", socket.SO_REUSEADDR)
        sock.setsockopt(socket.SOL_SOCKET, sock_opt, 1)
        sock.bind((bind_host, port))
        sock.listen(4)
        sock.settimeout(0.2)
        return sock, int(sock.getsockname()[1])
    except Exception:
        with contextlib.suppress(OSError):
            sock.close()
        raise


def canonical_path(path: str) -> str:
    """规范化虚拟源码路径（纯内存字符串计算，不触发文件系统访问）。"""
    if not path or (path.startswith("<") and path.endswith(">")):
        return path
    return os.path.normcase(os.path.abspath(path))


def _safe_repr(value: Any, *, max_len: int = 160) -> str:
    try:
        text = repr(value)
    except Exception as exc:
        text = f"<repr error: {exc}>"
    if len(text) > max_len:
        return text[: max_len - 3] + "..."
    return text


def format_snapshot_vars(
    data: Any,
    *,
    max_items: int = 40,
    max_repr_len: int = 160,
) -> tuple[dict[str, str] | str, str]:
    """将 ``locals()`` 或任意对象格式化为轻量可序列化摘要与可读文本。"""
    if not isinstance(data, dict):
        rendered = _safe_repr(data, max_len=max_repr_len * 2)
        return rendered, rendered

    summary: dict[str, str] = {}
    for key, val in data.items():
        name = str(key)
        if name.startswith("_"):
            continue
        if isinstance(val, types.ModuleType | types.FunctionType | type):
            continue
        if type(val).__name__ == "_NativeContextProxy":
            continue
        summary[name] = _safe_repr(val, max_len=max_repr_len)
        if len(summary) >= max_items:
            break

    if not summary:
        return {}, "{}"
    parts = [f"{k}={v}" for k, v in summary.items()]
    return summary, ", ".join(parts)


@dataclass(frozen=True)
class BreakpointSpec:
    file: str
    line: int
    condition: str | None = None


def _resolve_breakpoint_file(
    raw_file: str,
    tracked_files: dict[str, str],
) -> tuple[str, str] | None:
    """在已部署的策略虚拟文件集合中解析目标文件，返回 ``(canon_path, display_path)``。"""
    cleaned = raw_file.strip()
    if not cleaned:
        return None
    canon = canonical_path(cleaned)
    if canon in tracked_files:
        return canon, tracked_files[canon]

    # 支持仅传文件名（如 strategy.py）或相对后缀匹配
    norm_suffix = os.path.normcase(cleaned.replace("/", os.sep))
    matches = [
        (c, disp)
        for c, disp in tracked_files.items()
        if c == norm_suffix
        or c.endswith(os.sep + norm_suffix)
        or os.path.basename(c) == os.path.basename(norm_suffix)
    ]
    if len(matches) == 1:
        return matches[0]
    return None


def _is_valid_cached_line(canon_path: str, lineno: int) -> bool:
    if lineno <= 0:
        return False
    entry = linecache.cache.get(canon_path)
    if entry is None or len(entry) < 3:
        return False
    lines = entry[2]
    return 1 <= lineno <= len(lines)


class _ScopedBdb(bdb.Bdb):
    """仅追踪已部署虚拟策略文件的 ``bdb.Bdb`` 基类，绝不触碰磁盘文件。"""

    def __init__(self, get_tracked_files: Callable[[], dict[str, str]]) -> None:
        super().__init__(skip=None)
        self._get_tracked_files = get_tracked_files
        self._canonic_cache: dict[str, str] = {}
        self._breaks_lock = threading.RLock()

    def set_break(
        self,
        filename: str,
        lineno: int,
        temporary: bool = False,
        cond: str | None = None,
        funcname: str | None = None,
    ) -> str | None:
        with self._breaks_lock:
            return super().set_break(
                filename,
                lineno,
                temporary=temporary,
                cond=cond,
                funcname=funcname,
            )

    def clear_all_file_breaks(self, filename: str) -> str | None:
        with self._breaks_lock:
            return super().clear_all_file_breaks(filename)

    def clear_all_breaks(self) -> str | None:
        with self._breaks_lock:
            return super().clear_all_breaks()

    def get_file_breaks(self, filename: str) -> list[int]:
        with self._breaks_lock:
            return list(super().get_file_breaks(filename))

    def break_here(self, frame: types.FrameType) -> bool:
        with self._breaks_lock:
            return super().break_here(frame)

    def has_breakpoints(self) -> bool:
        with self._breaks_lock:
            return bool(self.breaks)

    def list_breakpoints(self) -> list[dict[str, Any]]:
        with self._breaks_lock:
            return [
                {"file": fname, "line": ln}
                for fname, lines in self.breaks.items()
                for ln in list(lines)
            ]

    def canonic(self, filename: str) -> str:
        cached = self._canonic_cache.get(filename)
        if cached is not None:
            return cached
        res = canonical_path(filename)
        self._canonic_cache[filename] = res
        return res

    def _is_stepping(self) -> bool:
        if not hasattr(self, "stopframe"):
            return False
        return (
            self.stopframe is not self.botframe
            or self.stoplineno != -1
            or self.returnframe is not None
        )

    def trace_dispatch(self, frame: types.FrameType, event: str, arg: Any) -> Any:
        if self.quitting:
            return None
        if event == "call" and not self._is_stepping():
            canon = self.canonic(frame.f_code.co_filename)
            tracked = self._get_tracked_files()
            if canon not in tracked:
                return None
            if not self.get_file_breaks(canon):
                return None
        return super().trace_dispatch(frame, event, arg)


class _PdbSocketReader:
    """带空闲超时与断连自动恢复（返回 ``c\\n``）的 PDB 输入适配器。"""

    def __init__(
        self,
        sock: socket.socket,
        *,
        timeout: float,
        on_timeout: Callable[[], None],
        on_disconnect: Callable[[], None],
    ) -> None:
        self._sock = sock
        self._timeout = timeout
        self._on_timeout = on_timeout
        self._on_disconnect = on_disconnect
        self._buf = bytearray()

    def readline(self, size: int = -1) -> str:
        self._sock.settimeout(self._timeout)
        while True:
            nl = self._buf.find(b"\n")
            if nl != -1:
                line = bytes(self._buf[: nl + 1])
                del self._buf[: nl + 1]
                return line.decode("utf-8", errors="replace")
            try:
                chunk = self._sock.recv(4096)
            except TimeoutError:
                self._on_timeout()
                return "c\n"
            except OSError:
                self._on_disconnect()
                return "c\n"
            if not chunk:
                self._on_disconnect()
                return "c\n"
            self._buf.extend(chunk)
            if 0 < size <= len(self._buf):
                line = bytes(self._buf[:size])
                del self._buf[:size]
                return line.decode("utf-8", errors="replace")


class _PdbSocketWriter:
    """容错的 PDB Socket 输出适配器。"""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock

    def write(self, data: str) -> int:
        raw = data.encode("utf-8", errors="replace")
        with contextlib.suppress(OSError):
            self._sock.sendall(raw)
        return len(data)

    def flush(self) -> None:
        return None


class _RemotePdbSession(_ScopedBdb, pdb.Pdb):
    """基于标准库 ``pdb.Pdb`` 与独立 TCP Socket 的远程调试会话。"""

    def __init__(
        self,
        *,
        session_id: str,
        bind_host: str,
        port: int,
        allowed_ips: frozenset[str],
        allow_all_ips: bool,
        timeout: float,
        get_tracked_files: Callable[[], dict[str, str]],
        emit_log: Callable[[str, str, str], Any],
        logger: AuditLogger,
    ) -> None:
        _ScopedBdb.__init__(self, get_tracked_files)
        pdb.Pdb.__init__(self, completekey="", nosigint=True)
        self.reset()
        self.stoplineno = -1
        self.use_rawinput = False
        self.prompt = "(qmt-pdb) "
        self.session_id = session_id
        self.mode = "pdb"
        self.bind_host = bind_host
        self.allowed_ips = allowed_ips
        self.allow_all_ips = allow_all_ips
        self.timeout = max(1.0, float(timeout))
        self.token = secrets.token_hex(16)
        self._emit_log = emit_log
        self._logger = logger

        self._stop_event = threading.Event()
        self._client_event = threading.Event()
        self._sock_lock = threading.Lock()
        self._client_sock: socket.socket | None = None
        self.paused = False
        self.active = True

        self._listen_sock, self.port = _create_listen_socket(bind_host, port)

        self._accept_thread = threading.Thread(
            target=self._accept_loop,
            name=f"xtbridge-pdb-{self.port}",
            daemon=True,
        )
        self._accept_thread.start()

    def _accept_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                conn, addr = self._listen_sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break

            peer_ip = str(addr[0])
            if not self.allow_all_ips and peer_ip not in self.allowed_ips:
                with contextlib.suppress(OSError):
                    conn.sendall(b"ERR FORBIDDEN_IP\n")
                    conn.close()
                continue

            if not self._authenticate_client(conn):
                with contextlib.suppress(OSError):
                    conn.close()
                continue

            with self._sock_lock:
                old = self._client_sock
                self._client_sock = conn
            if old is not None:
                with contextlib.suppress(OSError):
                    old.close()
            self._client_event.set()
            self._emit_log("info", f"RemotePdb 调试客户端已连接 ({peer_ip})", "debug")

    def _authenticate_client(self, conn: socket.socket) -> bool:
        try:
            conn.settimeout(5.0)
            buf = bytearray()
            while b"\n" not in buf and len(buf) < 256:
                chunk = conn.recv(256)
                if not chunk:
                    return False
                buf.extend(chunk)
            line = bytes(buf).split(b"\n", 1)[0].decode("utf-8", errors="replace").strip()
            expected = f"AUTH {self.token}"
            if line != expected:
                conn.sendall(b"ERR UNAUTHORIZED\n")
                return False
            conn.sendall(b"OK\n")
            return True
        except OSError:
            return False

    def _get_client_sock(self) -> socket.socket | None:
        with self._sock_lock:
            return self._client_sock

    def _drop_client_sock(self) -> None:
        with self._sock_lock:
            sock = self._client_sock
            self._client_sock = None
            self._client_event.clear()
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.close()

    def apply_breakpoints(self, specs: Sequence[BreakpointSpec]) -> list[dict[str, Any]]:
        with self._breaks_lock:
            self.clear_all_breaks()
            tracked = self._get_tracked_files()
            results: list[dict[str, Any]] = []
            for spec in specs:
                resolved = _resolve_breakpoint_file(spec.file, tracked)
                if resolved is None:
                    results.append(
                        {
                            "file": spec.file,
                            "line": spec.line,
                            "verified": False,
                            "message": "file not deployed",
                        }
                    )
                    continue
                canon, display = resolved
                if not _is_valid_cached_line(canon, spec.line):
                    results.append(
                        {
                            "file": display,
                            "line": spec.line,
                            "verified": False,
                            "message": "line out of range",
                        }
                    )
                    continue
                err = self.set_break(canon, spec.line, cond=spec.condition)
                results.append(
                    {
                        "file": display,
                        "line": spec.line,
                        "verified": err is None,
                        "message": err or "",
                    }
                )
            return results

    def _attach_io_and_interact(self, frame: types.FrameType) -> None:
        if self._stop_event.is_set():
            self.set_continue()
            return

        sock = self._get_client_sock()
        if sock is None:
            wait_sec = min(self.timeout, DEFAULT_CONNECT_WAIT)
            self._emit_log(
                "info",
                f"命中断点 {frame.f_code.co_filename}:{frame.f_lineno}，"
                f"等待调试客户端连接 ({wait_sec:.0f}s)...",
                "debug",
            )
            if not self._client_event.wait(timeout=wait_sec):
                self._emit_log("warning", "等待 RemotePdb 客户端超时，自动恢复执行", "debug")
                self.set_continue()
                return
            sock = self._get_client_sock()
            if sock is None:
                self.set_continue()
                return

        writer = _PdbSocketWriter(sock)

        def _on_timeout() -> None:
            msg = f"断点驻留超过 {self.timeout:.0f}s 无交互，已自动恢复大 QMT 执行"
            writer.write(f"\n[xtbridge.debug] {msg}\n")
            self._emit_log("warning", msg, "debug")
            self._logger.warning(f"native debug timeout: {msg}")

        def _on_disconnect() -> None:
            msg = "RemotePdb 调试客户端断开连接，已清理断点并自动恢复执行"
            self._emit_log("warning", msg, "debug")
            self._logger.info(f"native debug disconnect: {msg}")
            self.clear_all_breaks()
            self._drop_client_sock()

        reader = _PdbSocketReader(
            sock,
            timeout=self.timeout,
            on_timeout=_on_timeout,
            on_disconnect=_on_disconnect,
        )
        self.stdin = cast(Any, reader)
        self.stdout = cast(Any, writer)
        self.paused = True
        try:
            self.interaction(frame, None)
        finally:
            self.paused = False

    def user_line(self, frame: types.FrameType) -> None:
        self._attach_io_and_interact(frame)

    def enter_breakpoint(self, frame: types.FrameType) -> None:
        self.reset()
        self.botframe = frame
        self.set_step()
        self._attach_io_and_interact(frame)
        if not self.quitting and (self.has_breakpoints() or self._is_stepping()):
            frame.f_trace = self.trace_dispatch
            sys.settrace(self.trace_dispatch)

    def is_client_connected(self) -> bool:
        return self._get_client_sock() is not None

    def stop(self) -> None:
        self.active = False
        self.quitting = True
        self._stop_event.set()
        self.clear_all_breaks()
        self._drop_client_sock()
        with contextlib.suppress(OSError):
            self._listen_sock.close()
        if self._accept_thread.is_alive():
            self._accept_thread.join(timeout=1.0)


class _DapDebugSession(_ScopedBdb):
    """纯标准库轻量 DAP（Debug Adapter Protocol）Server，支持 VS Code 原生红点调试。"""

    def __init__(
        self,
        *,
        session_id: str,
        bind_host: str,
        port: int,
        allowed_ips: frozenset[str],
        allow_all_ips: bool,
        timeout: float,
        get_tracked_files: Callable[[], dict[str, str]],
        emit_log: Callable[[str, str, str], Any],
        logger: AuditLogger,
    ) -> None:
        super().__init__(get_tracked_files)
        self.reset()
        self.stoplineno = -1
        self.session_id = session_id
        self.mode = "dap"
        self.bind_host = bind_host
        self.allowed_ips = allowed_ips
        self.allow_all_ips = allow_all_ips
        self.timeout = max(1.0, float(timeout))
        self.token = ""
        self._emit_log = emit_log
        self._logger = logger

        self._stop_event = threading.Event()
        self._client_event = threading.Event()
        self._sock_lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._client_sock: socket.socket | None = None
        self._seq = 0

        self._pause_lock = threading.Lock()
        self._paused_frames: list[types.FrameType] = []
        self._var_refs: dict[int, Any] = {}
        self._next_var_ref = 1
        self._cmd_queue: queue.Queue[tuple[str, Any]] = queue.Queue()
        self.paused = False
        self.active = True

        self._listen_sock, self.port = _create_listen_socket(bind_host, port)

        self._io_thread = threading.Thread(
            target=self._serve_loop,
            name=f"xtbridge-dap-{self.port}",
            daemon=True,
        )
        self._io_thread.start()

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _send_msg(self, msg: dict[str, Any]) -> None:
        with self._sock_lock:
            sock = self._client_sock
        if sock is None:
            return
        with self._send_lock:
            payload = dict(msg)
            payload.setdefault("seq", self._next_seq())
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            frame = f"Content-Length: {len(body)}\r\n\r\n".encode("ascii") + body
            try:
                sock.sendall(frame)
            except OSError:
                self._disconnect_client()

    def _send_response(
        self,
        req: dict[str, Any],
        *,
        success: bool = True,
        body: dict[str, Any] | None = None,
        message: str = "",
    ) -> None:
        resp: dict[str, Any] = {
            "type": "response",
            "request_seq": int(req.get("seq", 0)),
            "success": success,
            "command": str(req.get("command", "")),
        }
        if body is not None:
            resp["body"] = body
        if message:
            resp["message"] = message
        self._send_msg(resp)

    def _send_event(self, event: str, body: dict[str, Any] | None = None) -> None:
        msg: dict[str, Any] = {"type": "event", "event": event}
        if body is not None:
            msg["body"] = body
        self._send_msg(msg)

    def _disconnect_client(self) -> None:
        with self._sock_lock:
            sock = self._client_sock
            self._client_sock = None
            self._client_event.clear()
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.close()
        self.clear_all_breaks()
        if self.paused:
            self._cmd_queue.put(("disconnect", None))

    def _serve_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                conn, addr = self._listen_sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break

            peer_ip = str(addr[0])
            if not self.allow_all_ips and peer_ip not in self.allowed_ips:
                with contextlib.suppress(OSError):
                    conn.close()
                continue

            with self._sock_lock:
                old = self._client_sock
                self._client_sock = conn
            if old is not None:
                with contextlib.suppress(OSError):
                    old.close()
            self._client_event.set()
            self._emit_log("info", f"DAP 调试客户端已连接 ({peer_ip})", "debug")
            self._read_client_loop(conn)

    def _read_client_loop(self, conn: socket.socket) -> None:
        conn.settimeout(0.5)
        buf = bytearray()
        try:
            while not self._stop_event.is_set():
                msg = self._pop_dap_message(buf)
                if msg is not None:
                    self._handle_dap_request(msg)
                    continue
                try:
                    chunk = conn.recv(65536)
                except TimeoutError:
                    continue
                except OSError:
                    break
                if not chunk:
                    break
                buf.extend(chunk)
        finally:
            self._emit_log("warning", "DAP 调试客户端断开连接，已清理断点并恢复执行", "debug")
            self._disconnect_client()

    @staticmethod
    def _pop_dap_message(buf: bytearray) -> dict[str, Any] | None:
        header_end = buf.find(b"\r\n\r\n")
        if header_end == -1:
            return None
        header_text = buf[:header_end].decode("ascii", errors="replace")
        content_len = 0
        for line in header_text.split("\r\n"):
            if line.lower().startswith("content-length:"):
                with contextlib.suppress(ValueError):
                    content_len = int(line.split(":", 1)[1].strip())
        total = header_end + 4 + content_len
        if len(buf) < total:
            return None
        raw_body = bytes(buf[header_end + 4 : total])
        del buf[:total]
        try:
            parsed = json.loads(raw_body.decode("utf-8"))
        except Exception:
            return None
        return parsed if isinstance(parsed, dict) else None

    def _handle_dap_request(self, req: dict[str, Any]) -> None:
        cmd = str(req.get("command", ""))
        args = req.get("arguments") or {}
        if not isinstance(args, dict):
            args = {}

        match cmd:
            case "initialize":
                self._send_response(
                    req,
                    body={
                        "supportsConfigurationDoneRequest": True,
                        "supportsEvaluateForHovers": True,
                        "supportsConditionalBreakpoints": True,
                        "supportsSetVariable": False,
                        "supportsTerminateRequest": True,
                    },
                )
                self._send_event("initialized")
            case "attach" | "launch" | "configurationDone":
                self._send_response(req)
            case "setBreakpoints":
                self._handle_dap_set_breakpoints(req, args)
            case "threads":
                self._send_response(req, body={"threads": [{"id": 1, "name": "QMT MainThread"}]})
            case "stackTrace":
                self._handle_dap_stack_trace(req)
            case "scopes":
                self._handle_dap_scopes(req, args)
            case "variables":
                self._handle_dap_variables(req, args)
            case "evaluate":
                self._handle_dap_evaluate(req, args)
            case "continue":
                self._cmd_queue.put(("continue", None))
                self._send_response(req, body={"allThreadsContinued": True})
            case "next":
                self._cmd_queue.put(("next", None))
                self._send_response(req)
            case "stepIn":
                self._cmd_queue.put(("stepIn", None))
                self._send_response(req)
            case "stepOut":
                self._cmd_queue.put(("stepOut", None))
                self._send_response(req)
            case "disconnect" | "terminate":
                self._send_response(req)
                self._disconnect_client()
            case _:
                self._send_response(req)

    def _handle_dap_set_breakpoints(self, req: dict[str, Any], args: dict[str, Any]) -> None:
        source = args.get("source") or {}
        raw_path = str(source.get("path", "") or source.get("name", ""))
        raw_bps = args.get("breakpoints") or []
        tracked = self._get_tracked_files()
        resolved = _resolve_breakpoint_file(raw_path, tracked)

        if resolved is not None:
            canon, display = resolved
            bp_results: list[dict[str, Any]] = []
            with self._breaks_lock:
                self.clear_all_file_breaks(canon)
                for item in raw_bps:
                    ln = int(item.get("line", 0)) if isinstance(item, dict) else 0
                    cond = item.get("condition") if isinstance(item, dict) else None
                    if _is_valid_cached_line(canon, ln):
                        err = self.set_break(canon, ln, cond=cond or None)
                        bp_results.append(
                            {
                                "verified": err is None,
                                "line": ln,
                                "source": {"path": display},
                                "message": err or "",
                            }
                        )
                    else:
                        bp_results.append(
                            {"verified": False, "line": ln, "message": "invalid line"}
                        )
            self._send_response(req, body={"breakpoints": bp_results})
            return

        bp_results = [
            {
                "verified": False,
                "line": int(item.get("line", 0)) if isinstance(item, dict) else 0,
                "message": "file not deployed in QMT",
            }
            for item in raw_bps
        ]
        self._send_response(req, body={"breakpoints": bp_results})

    def _handle_dap_stack_trace(self, req: dict[str, Any]) -> None:
        with self._pause_lock:
            frames = list(self._paused_frames)
        tracked = self._get_tracked_files()
        stack_frames: list[dict[str, Any]] = []
        for idx, frm in enumerate(frames):
            raw_fn = frm.f_code.co_filename
            canon = self.canonic(raw_fn)
            display_path = tracked.get(canon, raw_fn)
            stack_frames.append(
                {
                    "id": idx + 1,
                    "name": frm.f_code.co_name,
                    "source": {
                        "name": os.path.basename(display_path),
                        "path": display_path,
                    },
                    "line": frm.f_lineno,
                    "column": 1,
                }
            )
        self._send_response(
            req,
            body={"stackFrames": stack_frames, "totalFrames": len(stack_frames)},
        )

    def _alloc_var_ref(self, obj: Any) -> int:
        ref = self._next_var_ref
        self._next_var_ref += 1
        self._var_refs[ref] = obj
        return ref

    def _handle_dap_scopes(self, req: dict[str, Any], args: dict[str, Any]) -> None:
        frame_id = int(args.get("frameId", 1))
        with self._pause_lock:
            if not (1 <= frame_id <= len(self._paused_frames)):
                self._send_response(req, body={"scopes": []})
                return
            frm = self._paused_frames[frame_id - 1]
            locals_ref = self._alloc_var_ref(dict(frm.f_locals))
            globals_dict = {
                k: v
                for k, v in frm.f_globals.items()
                if not k.startswith("__") and not isinstance(v, types.ModuleType)
            }
            globals_ref = self._alloc_var_ref(globals_dict)
        self._send_response(
            req,
            body={
                "scopes": [
                    {"name": "Locals", "variablesReference": locals_ref, "expensive": False},
                    {"name": "Globals", "variablesReference": globals_ref, "expensive": True},
                ]
            },
        )

    def _handle_dap_variables(self, req: dict[str, Any], args: dict[str, Any]) -> None:
        ref = int(args.get("variablesReference", 0))
        with self._pause_lock:
            container = self._var_refs.get(ref)
        if container is None:
            self._send_response(req, body={"variables": []})
            return

        items: list[tuple[str, Any]] = []
        if isinstance(container, dict):
            items = [(str(k), v) for k, v in list(container.items())[:100]]
        elif isinstance(container, list | tuple):
            items = [(str(i), v) for i, v in enumerate(container[:100])]
        elif hasattr(container, "__dict__"):
            items = [
                (k, v) for k, v in list(vars(container).items())[:100] if not k.startswith("__")
            ]

        variables: list[dict[str, Any]] = []
        with self._pause_lock:
            for name, val in items:
                child_ref = 0
                if isinstance(val, dict | list | tuple) and len(val) > 0:
                    child_ref = self._alloc_var_ref(val)
                variables.append(
                    {
                        "name": name,
                        "value": _safe_repr(val),
                        "type": type(val).__name__,
                        "variablesReference": child_ref,
                    }
                )
        self._send_response(req, body={"variables": variables})

    def _handle_dap_evaluate(self, req: dict[str, Any], args: dict[str, Any]) -> None:
        expr = str(args.get("expression", "")).strip()
        frame_id = int(args.get("frameId", 1))
        if not expr:
            self._send_response(req, body={"result": "", "variablesReference": 0})
            return
        if not self.paused:
            self._send_response(req, success=False, message="not paused at breakpoint")
            return
        done_ev = threading.Event()
        box: dict[str, Any] = {}
        self._cmd_queue.put(("eval", (expr, frame_id, done_ev, box)))
        if not done_ev.wait(timeout=5.0):
            self._send_response(req, success=False, message="evaluate timeout")
            return
        if err := box.get("error"):
            self._send_response(req, success=False, message=str(err))
            return
        self._send_response(
            req,
            body={"result": str(box.get("result", "")), "variablesReference": 0},
        )

    def apply_breakpoints(self, specs: Sequence[BreakpointSpec]) -> list[dict[str, Any]]:
        with self._breaks_lock:
            self.clear_all_breaks()
            tracked = self._get_tracked_files()
            results: list[dict[str, Any]] = []
            for spec in specs:
                resolved = _resolve_breakpoint_file(spec.file, tracked)
                if resolved is None:
                    results.append(
                        {
                            "file": spec.file,
                            "line": spec.line,
                            "verified": False,
                            "message": "file not deployed",
                        }
                    )
                    continue
                canon, display = resolved
                if not _is_valid_cached_line(canon, spec.line):
                    results.append(
                        {
                            "file": display,
                            "line": spec.line,
                            "verified": False,
                            "message": "line out of range",
                        }
                    )
                    continue
                err = self.set_break(canon, spec.line, cond=spec.condition)
                results.append(
                    {
                        "file": display,
                        "line": spec.line,
                        "verified": err is None,
                        "message": err or "",
                    }
                )
            return results

    def _collect_user_frames(self, top_frame: types.FrameType) -> list[types.FrameType]:
        tracked = self._get_tracked_files()
        frames: list[types.FrameType] = []
        cur: types.FrameType | None = top_frame
        while cur is not None and len(frames) < 32:
            if self.canonic(cur.f_code.co_filename) in tracked or not frames:
                frames.append(cur)
            cur = cur.f_back
        return frames

    def _pause_on_main_thread(self, frame: types.FrameType, *, reason: str) -> None:
        if self._stop_event.is_set():
            self.set_continue()
            return
        if not self._client_event.is_set():
            wait_sec = min(self.timeout, DEFAULT_CONNECT_WAIT)
            self._emit_log(
                "info",
                f"命中断点 {frame.f_code.co_filename}:{frame.f_lineno}，"
                f"等待 DAP 客户端连接 ({wait_sec:.0f}s)...",
                "debug",
            )
            if not self._client_event.wait(timeout=wait_sec):
                self._emit_log("warning", "等待 DAP 客户端超时，自动恢复执行", "debug")
                self.set_continue()
                return

        # 清空残留旧指令
        while True:
            try:
                self._cmd_queue.get_nowait()
            except queue.Empty:
                break

        with self._pause_lock:
            self._paused_frames = self._collect_user_frames(frame)
            self._var_refs.clear()
            self._next_var_ref = 1
            self.paused = True

        self._send_event(
            "stopped",
            {"reason": reason, "threadId": 1, "allThreadsStopped": True},
        )
        try:
            while not self._stop_event.is_set():
                try:
                    action, payload = self._cmd_queue.get(timeout=self.timeout)
                except queue.Empty:
                    msg = f"DAP 断点驻留超过 {self.timeout:.0f}s 无交互，已自动恢复大 QMT 执行"
                    self._emit_log("warning", msg, "debug")
                    self._logger.warning(f"native dap timeout: {msg}")
                    self.set_continue()
                    break

                if action == "eval":
                    expr, frame_id, done_ev, box = payload
                    self._eval_on_main_thread(expr, frame_id, done_ev, box)
                    continue
                if action == "next":
                    self.set_next(frame)
                    break
                if action == "stepIn":
                    self.set_step()
                    break
                if action == "stepOut":
                    self.set_return(frame)
                    break
                # continue / disconnect
                self.set_continue()
                break
        finally:
            with self._pause_lock:
                self.paused = False
                self._paused_frames.clear()
                self._var_refs.clear()
            self._send_event("continued", {"threadId": 1, "allThreadsContinued": True})

    def _eval_on_main_thread(
        self,
        expr: str,
        frame_id: int,
        done_ev: threading.Event,
        box: dict[str, Any],
    ) -> None:
        try:
            with self._pause_lock:
                target_frame = (
                    self._paused_frames[frame_id - 1]
                    if 1 <= frame_id <= len(self._paused_frames)
                    else (self._paused_frames[0] if self._paused_frames else None)
                )
            if target_frame is None:
                box["error"] = "no active frame"
                return
            val = eval(expr, target_frame.f_globals, target_frame.f_locals)
            box["result"] = _safe_repr(val, max_len=300)
        except Exception as exc:
            box["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            done_ev.set()

    def user_line(self, frame: types.FrameType) -> None:
        reason = "breakpoint" if self.break_here(frame) else "step"
        self._pause_on_main_thread(frame, reason=reason)

    def enter_breakpoint(self, frame: types.FrameType) -> None:
        self.reset()
        self.botframe = frame
        self._pause_on_main_thread(frame, reason="breakpoint")
        if not self.quitting and (self.has_breakpoints() or self._is_stepping()):
            frame.f_trace = self.trace_dispatch
            sys.settrace(self.trace_dispatch)

    def is_client_connected(self) -> bool:
        return self._client_event.is_set()

    def stop(self) -> None:
        self.active = False
        self.quitting = True
        self._stop_event.set()
        self.clear_all_breaks()
        self._cmd_queue.put(("disconnect", None))
        self._disconnect_client()
        with contextlib.suppress(OSError):
            self._listen_sock.close()
        if self._io_thread.is_alive():
            self._io_thread.join(timeout=1.0)


type _AnyDebugSession = _RemotePdbSession | _DapDebugSession


class NativeDebugManager:
    """管理单个 ``NativeRunner`` 的会话级远程调试（默认关闭，调用侧按需开启）。"""

    def __init__(
        self,
        *,
        bind_host: str,
        allowed_ips: frozenset[str],
        allow_all_ips: bool,
        has_live_accounts: bool,
        get_tracked_files: Callable[[], dict[str, str]],
        emit_log: Callable[[str, str, str], Any],
        logger: AuditLogger,
    ) -> None:
        self._bind_host = bind_host
        self._allowed_ips = allowed_ips
        self._allow_all_ips = allow_all_ips
        self._has_live_accounts = has_live_accounts
        self._get_tracked_files = get_tracked_files
        self._emit_log = emit_log
        self._logger = logger
        self._session: _AnyDebugSession | None = None

    @property
    def active(self) -> bool:
        return self._session is not None and self._session.active

    def start(
        self,
        *,
        mode: str = "pdb",
        breakpoints: Sequence[dict[str, Any]] = (),
        timeout: float = DEFAULT_DEBUG_TIMEOUT,
        port: int = 0,
    ) -> dict[str, Any]:
        clean_mode = mode.strip().lower()
        if clean_mode not in ("pdb", "dap"):
            raise ValueError(f"debug mode must be 'pdb' or 'dap', got {mode!r}")

        self.stop()
        session_id = f"dbg-{int(time.time() * 1000)}"
        eff_timeout = max(1.0, float(timeout))
        eff_port = max(0, int(port))

        session: _AnyDebugSession
        if clean_mode == "pdb":
            session = _RemotePdbSession(
                session_id=session_id,
                bind_host=self._bind_host,
                port=eff_port,
                allowed_ips=self._allowed_ips,
                allow_all_ips=self._allow_all_ips,
                timeout=eff_timeout,
                get_tracked_files=self._get_tracked_files,
                emit_log=self._emit_log,
                logger=self._logger,
            )
        else:
            session = _DapDebugSession(
                session_id=session_id,
                bind_host=self._bind_host,
                port=eff_port,
                allowed_ips=self._allowed_ips,
                allow_all_ips=self._allow_all_ips,
                timeout=eff_timeout,
                get_tracked_files=self._get_tracked_files,
                emit_log=self._emit_log,
                logger=self._logger,
            )

        self._session = session
        specs = _parse_breakpoint_specs(breakpoints)
        bp_results = session.apply_breakpoints(specs) if specs else []

        warnings_list: list[str] = []
        if self._has_live_accounts:
            warnings_list.append(_LIVE_DEBUG_WARNING)
        if clean_mode == "dap" and self._allow_all_ips:
            warnings_list.append(_DAP_OPEN_WARNING)
        warning = "\n".join(warnings_list)
        for item in warnings_list:
            self._emit_log("warning", item, "debug")
            self._logger.warning(f"native debug warning: {item}")
        self._logger.info(
            f"native debug started mode={clean_mode} listen={self._bind_host}:{session.port} "
            f"timeout={eff_timeout}s bps={len(bp_results)}"
        )
        return {
            "session_id": session.session_id,
            "mode": session.mode,
            "host": self._bind_host,
            "port": session.port,
            "token": session.token,
            "timeout": session.timeout,
            "breakpoints": bp_results,
            "warning": warning,
        }

    def set_breakpoints(self, breakpoints: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        if self._session is None or not self._session.active:
            raise RuntimeError("no active debug session")
        return self._session.apply_breakpoints(_parse_breakpoint_specs(breakpoints))

    def stop(self) -> dict[str, Any]:
        session = self._session
        self._session = None
        if session is None:
            return {"stopped": False}
        session.stop()
        self._logger.info(f"native debug stopped session_id={session.session_id}")
        return {"stopped": True, "session_id": session.session_id}

    def status(self) -> dict[str, Any]:
        session = self._session
        if session is None or not session.active:
            return {
                "active": False,
                "mode": "",
                "host": self._bind_host,
                "port": 0,
                "paused": False,
                "client_connected": False,
                "timeout": 0.0,
                "breakpoints": [],
            }
        return {
            "active": True,
            "session_id": session.session_id,
            "mode": session.mode,
            "host": self._bind_host,
            "port": session.port,
            "paused": session.paused,
            "client_connected": session.is_client_connected(),
            "timeout": session.timeout,
            "breakpoints": session.list_breakpoints(),
        }

    def run_traced(self, fn: Callable[..., Any], *args: Any) -> Any:
        """在策略回调临界区内挂载会话级 ``breakpointhook`` 与按需 ``bdb`` 追踪。"""
        sys_mod = cast(Any, sys)
        prev_hook = sys_mod.breakpointhook
        session = self._session

        if session is None or not session.active:

            def _inactive_bp_hook(*_a: Any, **_kw: Any) -> Any:
                self._emit_log(
                    "warning",
                    "检测到 breakpoint() 但当前未开启远程调试"
                    "（请在 native.run 中设置 debug='on' 或 'vscode'），已自动跳过",
                    "debug",
                )

            sys_mod.breakpointhook = _inactive_bp_hook
            try:
                return fn(*args)
            finally:
                sys_mod.breakpointhook = prev_hook

        def _bp_hook(*_a: Any, **_kw: Any) -> Any:
            caller = sys._getframe(1)
            session.enter_breakpoint(caller)

        sys_mod.breakpointhook = _bp_hook
        prev_trace = sys.gettrace()
        need_trace = session.has_breakpoints() or session._is_stepping()
        if need_trace:
            session.reset()
            session.botframe = sys._getframe()
            session.set_continue()
            sys.settrace(session.trace_dispatch)
        try:
            return fn(*args)
        finally:
            sys.settrace(prev_trace)
            sys_mod.breakpointhook = prev_hook


def _parse_breakpoint_specs(raw_items: Sequence[dict[str, Any]]) -> list[BreakpointSpec]:
    specs: list[BreakpointSpec] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        file_val = str(item.get("file", "")).strip()
        raw_line = item.get("line")
        if not file_val or raw_line is None:
            continue
        try:
            lineno = int(raw_line)
        except (TypeError, ValueError):
            continue
        cond = item.get("condition")
        specs.append(
            BreakpointSpec(
                file=file_val,
                line=lineno,
                condition=str(cond) if cond else None,
            )
        )
    return specs

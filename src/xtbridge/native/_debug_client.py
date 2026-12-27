"""大 QMT 远程调试调用侧适配器（RemotePdb 终端客户端与 VS Code DAP 连接指引）。"""

from __future__ import annotations

import contextlib
import json
import socket
import sys
import threading
from typing import Self, TextIO

_PDB_PROMPT_MARKER = "(qmt-pdb)"
_PDB_RESUME_COMMANDS: frozenset[str] = frozenset({"c", "cont", "continue", "q", "quit", "exit"})


class RemotePdbClient:
    """零依赖 TCP 远程 PDB 交互终端客户端。"""

    def __init__(
        self,
        host: str,
        port: int,
        token: str,
        *,
        stdin: TextIO | None = None,
        stdout: TextIO | None = None,
        timeout: float = 5.0,
    ) -> None:
        self.host = host
        self.port = port
        self.token = token
        self._stdin = stdin if stdin is not None else sys.stdin
        self._stdout = stdout if stdout is not None else sys.stdout
        self._timeout = timeout
        self._stop_event = threading.Event()
        self._in_prompt = threading.Event()
        self._sock: socket.socket | None = None
        self._pending_recv: bytes = b""

    @property
    def in_prompt(self) -> bool:
        """当前是否正停留在远程 PDB 交互提示符等待用户输入。"""
        return self._in_prompt.is_set()

    def connect(self) -> None:
        sock = socket.create_connection((self.host, self.port), timeout=self._timeout)
        try:
            sock.settimeout(self._timeout)
            sock.sendall(f"AUTH {self.token}\n".encode())
            buf = bytearray()
            while b"\n" not in buf and len(buf) < 256:
                chunk = sock.recv(256)
                if not chunk:
                    raise RuntimeError("RemotePdb 握手失败：连接已关闭")
                buf.extend(chunk)
            raw_reply, _, remainder = bytes(buf).partition(b"\n")
            reply = raw_reply.decode("utf-8", errors="replace").strip()
            if reply != "OK":
                raise RuntimeError(f"RemotePdb 鉴权失败: {reply}")
            sock.settimeout(0.5)
        except Exception:
            with contextlib.suppress(OSError):
                sock.close()
            raise
        self._pending_recv = remainder
        self._sock = sock

    def _handle_received_chunk(self, chunk: bytes) -> None:
        text = chunk.decode("utf-8", errors="replace")
        if _PDB_PROMPT_MARKER in text:
            self._in_prompt.set()
        elif "[xtbridge.debug]" in text:
            self._in_prompt.clear()
        self._stdout.write(text)
        self._stdout.flush()

    def _recv_loop(self) -> None:
        sock = self._sock
        if sock is None:
            return
        if pending := self._pending_recv:
            self._pending_recv = b""
            self._handle_received_chunk(pending)
        while not self._stop_event.is_set():
            try:
                chunk = sock.recv(4096)
            except TimeoutError:
                continue
            except OSError:
                break
            if not chunk:
                break
            self._handle_received_chunk(chunk)
        self._in_prompt.clear()
        self._stop_event.set()

    def interact(self) -> int:
        if self._sock is None:
            self.connect()
        assert self._sock is not None
        recv_thread = threading.Thread(
            target=self._recv_loop,
            name=f"xtbridge-pdb-client-{self.port}",
            daemon=True,
        )
        recv_thread.start()
        try:
            while not self._stop_event.is_set():
                line = self._stdin.readline()
                if not line:
                    break
                cmd = line.strip()
                if cmd in (":quit", ":q"):
                    break
                if cmd in _PDB_RESUME_COMMANDS:
                    self._in_prompt.clear()
                try:
                    self._sock.sendall(line.encode("utf-8"))
                except OSError:
                    break
        except KeyboardInterrupt:
            self._in_prompt.clear()
            with contextlib.suppress(OSError):
                self._sock.sendall(b"c\n")
        finally:
            self.close()
            recv_thread.join(timeout=1.0)
        return 0

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._in_prompt.clear()
        self._stop_event.set()
        sock = self._sock
        self._sock = None
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.close()


def format_dap_launch_hint(host: str, port: int) -> str:
    """生成可直接粘贴至 VS Code ``.vscode/launch.json`` 的 Attach 调试配置。"""
    snippet = {
        "name": "Attach QMT Native",
        "type": "debugpy",
        "request": "attach",
        "connect": {"host": host, "port": port},
    }
    return json.dumps(snippet, ensure_ascii=False, indent=2)

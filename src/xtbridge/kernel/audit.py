"""只写审计日志模块。

大 QMT 禁止读取本地文件，仅允许以追加模式写入 ``userdata/logs/xtbridge_YYYYMMDD.log``。
"""

from __future__ import annotations

import contextlib
import datetime
import os
import threading


class AuditLogger:
    """按日切分的只写审计日志记录器（线程安全）。"""

    def __init__(
        self,
        log_dir: str = "userdata/logs",
        enabled: bool = True,
        echo: bool = True,
    ) -> None:
        self.log_dir = log_dir
        self.enabled = enabled
        self.echo = echo
        self._lock = threading.Lock()
        self._dir_ready = False

    def _write_line(self, path: str, line: str) -> None:
        if not self._dir_ready:
            os.makedirs(self.log_dir, exist_ok=True)
            self._dir_ready = True
        with open(path, "a", encoding="utf-8") as fp:
            fp.write(f"{line}\n")

    def log(self, level: str, msg: str) -> None:
        now = datetime.datetime.now()
        line = f"[{now.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}] [{level}] {msg}"
        with self._lock:
            if self.echo:
                with contextlib.suppress(Exception):
                    print(line)
            if not self.enabled:
                return
            path = os.path.join(self.log_dir, f"xtbridge_{now.strftime('%Y%m%d')}.log")
            with contextlib.suppress(Exception):
                try:
                    self._write_line(path, line)
                except FileNotFoundError:
                    self._dir_ready = False
                    self._write_line(path, line)

    def info(self, msg: str) -> None:
        self.log("INFO", msg)

    def warning(self, msg: str) -> None:
        self.log("WARNING", msg)

    def error(self, msg: str) -> None:
        self.log("ERROR", msg)

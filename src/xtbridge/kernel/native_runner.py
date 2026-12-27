"""大 QMT 原生代码热重载执行引擎（零第三方依赖、零读本地文件）。

核心职责：
- 基于内存字典与实例专属 ``__import__`` 钩子支持单文件/多文件策略热重载与多端口隔离
- 透明拦截 ``from xtbridge.native import ...``，将占位符号绑定为当前大 QMT 真实内置函数
- 通过轻量 ``_NativeContextProxy`` 托管 ``run_time``（永久 Trampoline + 幂等去重）与
  ``schedule_run``（自动追踪取消），且绝不污染真实 ``ContextInfo.__dict__``
- 在 ``READ_ONLY`` 模式下拦截原生交易下单/撤单内置函数
- 通过内存 ``linecache``、局部 ``print`` 与有界日志缓冲向外部实时输出源码级日志与堆栈
"""

from __future__ import annotations

import builtins
import collections
import contextlib
import hashlib
import io
import linecache
import os
import sys
import time
import traceback
import types
from collections.abc import Callable, Generator
from dataclasses import dataclass, field
from typing import Any

from ._http import compute_replay
from .audit import AuditLogger
from .native_debug import (
    DEFAULT_DEBUG_TIMEOUT,
    NativeDebugManager,
    canonical_path,
    format_snapshot_vars,
)

DEFAULT_LOG_BUFFER_SIZE = 2000
DEFAULT_ERROR_CIRCUIT_THRESHOLD = 50
DEFAULT_SLOW_EXEC_WARN_MS = 100.0

# READ_ONLY=True 时拦截的大 QMT 原生报单/撤单类全局内置函数
_WRITE_TRADE_BUILTINS: frozenset[str] = frozenset(
    {
        "passorder",
        "cancel",
        "cancel_task",
        "algo_passorder",
        "smart_algo_passorder",
        "do_order",
        "order",
        "order_shares",
        "order_lots",
        "order_value",
        "order_percent",
        "order_target_value",
        "order_target_percent",
        "buy_open",
        "sell_open",
        "buy_close_tdayfirst",
        "buy_close_ydayfirst",
        "sell_close_tdayfirst",
        "sell_close_ydayfirst",
        "margincash_open",
        "margincash_close",
        "margincash_direct_refund",
        "marginsec_open",
        "marginsec_close",
        "marginsec_direct_refund",
        "credit_order_shares",
        "credit_order_lots",
        "credit_order_value",
        "credit_order_percent",
        "credit_order_target_value",
        "credit_order_target_percent",
        "smt_appointment_order",
        "smt_appointment_cancel",
        "smt_batch_appointment_order",
        "smt_batch_appointment_cancel",
        "smt_bid_order",
        "smt_negotiate_order",
        "smt_compact_renewal",
        "smt_compact_return",
        "bank_transfer_in",
        "bank_transfer_out",
        "make_option_combination",
        "release_option_combination",
        "ctp_transfer_future_to_option",
        "ctp_transfer_option_to_future",
    }
)

# 不作为用户策略预注入基线的宿主内部名称
_HOST_RESERVED_NAMES: frozenset[str] = frozenset(
    {
        "init",
        "after_init",
        "poll_io",
        "handlebar",
        "stop",
        "account_callback",
        "order_callback",
        "deal_callback",
        "position_callback",
        "orderError_callback",
        "cancelError_callback",
        "_xtbridge_get_runtime",
        "_k",
        "_just_installed",
    }
)

_NATIVE_CALLBACK_NAMES: tuple[str, ...] = (
    "init",
    "after_init",
    "handlebar",
    "on_reload",
    "stop",
    "account_callback",
    "order_callback",
    "deal_callback",
    "position_callback",
    "orderError_callback",
    "cancelError_callback",
)

type SourceMap = dict[str, tuple[str, str]]
type LogSink = Callable[[dict[str, Any]], None]


class _RuntimeContextInfoType:
    """运行期提供给 ``from xtbridge.native import ContextInfo`` 的类型注解占位符。"""


_RUNTIME_STRUCT_PLACEHOLDERS: tuple[str, ...] = (
    "CAccountDetail",
    "COrderDetail",
    "CDealDetail",
    "CPositionDetail",
)


@dataclass(frozen=True, slots=True)
class NativeLogRecord:
    seq: int
    event_id: str
    payload: dict[str, Any]


@dataclass(slots=True)
class _StrategyGeneration:
    generation: int
    entry_module: str
    entry_filepath: str
    code_hash: str
    files: list[str]
    sources: SourceMap
    loaded_modules: dict[str, types.ModuleType] = field(default_factory=dict)
    sys_module_keys: list[str] = field(default_factory=list)
    linecache_keys: list[str] = field(default_factory=list)
    entry_obj: types.ModuleType | None = None
    active_run_times: set[str] = field(default_factory=set)


class _NativeContextProxy:
    """轻量 ``ContextInfo`` 代理壳。

    绝不修改真实 ``ContextInfo.__dict__``，避免大 QMT 内部 ``__deepcopy__`` 递归报错；
    仅拦截 ``run_time`` / ``schedule_run`` / ``cancel_schedule_run`` 实现热重载定时器托管。
    """

    __slots__ = ("_runner", "_target")

    def __init__(self, target: Any, runner: NativeRunner) -> None:
        object.__setattr__(self, "_target", target)
        object.__setattr__(self, "_runner", runner)

    def _parts(self) -> tuple[NativeRunner, Any]:
        return object.__getattribute__(self, "_runner"), object.__getattribute__(self, "_target")

    def run_time(
        self,
        funcname: str,
        intervalday: str,
        time_str: str,
        exchange: str = "SH",
    ) -> Any:
        runner, target = self._parts()
        return runner._register_run_time(target, funcname, intervalday, time_str, exchange)

    def schedule_run(
        self,
        func: Callable[..., Any],
        time_point: Any,
        repeat_times: int = 0,
        interval: Any = None,
        name: str = "",
    ) -> Any:
        runner, target = self._parts()
        return runner._register_schedule_run(target, func, time_point, repeat_times, interval, name)

    def cancel_schedule_run(self, key: int | str) -> Any:
        runner, target = self._parts()
        return runner._cancel_schedule_run(target, key)

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_target"), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(object.__getattribute__(self, "_target"), name, value)

    def __delattr__(self, name: str) -> None:
        delattr(object.__getattribute__(self, "_target"), name)

    def __repr__(self) -> str:
        return repr(object.__getattribute__(self, "_target"))


def _unwrap_proxy(value: Any) -> Any:
    if isinstance(value, _NativeContextProxy):
        return object.__getattribute__(value, "_target")
    return value


def _linecache_keys_for(filepath: str) -> tuple[str, ...]:
    if not filepath:
        return ()
    keys = [filepath]
    with contextlib.suppress(Exception):
        norm = os.path.normcase(os.path.abspath(filepath))
        if norm != filepath:
            keys.append(norm)
    return tuple(keys)


def _register_linecache(filepath: str, source: str, tracker: list[str]) -> None:
    if not filepath:
        return
    entry = (len(source), None, source.splitlines(True), filepath)
    for key in _linecache_keys_for(filepath):
        linecache.cache[key] = entry
        if key not in tracker:
            tracker.append(key)


def _refresh_generation_linecache(gen: _StrategyGeneration) -> None:
    """将指定策略代的全部源码重新写入内存 ``linecache.cache``。"""
    for filepath, source in gen.sources.values():
        _register_linecache(filepath, source, gen.linecache_keys)


def _compute_bundle_hash(entry: str, files: dict[str, tuple[str, str]]) -> str:
    h = hashlib.sha256()
    h.update(entry.encode("utf-8"))
    for mod_name in sorted(files):
        fp, code = files[mod_name]
        h.update(b"\x00")
        h.update(mod_name.encode("utf-8"))
        h.update(b"\x00")
        h.update(fp.encode("utf-8"))
        h.update(b"\x00")
        h.update(code.encode("utf-8"))
    return h.hexdigest()[:16]


def _normalize_source_text(code: str) -> str:
    """去除可能残留的 UTF-8 BOM 并统一换行符，确保内存编译稳定。"""
    return code.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n")


def _normalize_source_item(clean_name: str, item: Any) -> tuple[str, str]:
    if isinstance(item, str):
        return f"{clean_name}.py", _normalize_source_text(item)
    if isinstance(item, dict):
        code = item.get("code")
        if not isinstance(code, str):
            raise ValueError(f"module {clean_name!r} missing string 'code'")
        filepath = str(item.get("path") or f"{clean_name}.py")
        return filepath, _normalize_source_text(code)
    raise ValueError(f"invalid module payload for {clean_name!r}")


def _resolve_entry_module(sources: SourceMap, entry: str) -> str:
    entry_mod = entry.strip()
    if not entry_mod:
        if len(sources) == 1:
            return next(iter(sources))
        raise ValueError("entry module is required when deploying multiple files")
    if entry_mod not in sources:
        raise ValueError(f"entry module {entry_mod!r} not found in files")
    return entry_mod


def _normalize_sources(
    raw_files: dict[str, Any],
    entry: str,
) -> tuple[SourceMap, str]:
    """规范化部署载荷中的源码映射表，返回 ``(module_name -> (filepath, source), entry_module)``。"""
    sources: SourceMap = {}
    for mod_name, item in raw_files.items():
        clean_name = str(mod_name).strip()
        if not clean_name:
            raise ValueError("module name must be non-empty")
        sources[clean_name] = _normalize_source_item(clean_name, item)
    return sources, _resolve_entry_module(sources, entry)


def _resolve_relative_module(name: str, package: str, level: int) -> str:
    if level <= 0:
        return name
    parts = package.split(".") if package else []
    if level > len(parts):
        raise ImportError("attempted relative import beyond top-level package")
    base = parts[: len(parts) - level + 1]
    if name:
        base.append(name)
    return ".".join(base)


class _VirtualModuleLoader:
    """实例隔离的内存多文件虚拟模块导入器（替代深层嵌套闭包）。"""

    def __init__(
        self,
        runner: NativeRunner,
        gen: _StrategyGeneration,
        local_print: Callable[..., None],
    ) -> None:
        self._runner = runner
        self._gen = gen
        self._orig_import = builtins.__import__
        self.builtins_dict: dict[str, Any] = dict(builtins.__dict__)
        self.builtins_dict["__import__"] = self.import_module
        self.builtins_dict["print"] = local_print

    def _is_virtual_package(self, mod_name: str) -> bool:
        prefix = f"{mod_name}."
        return any(k.startswith(prefix) for k in self._gen.sources)

    def _load_virtual(self, fullname: str) -> types.ModuleType:
        gen = self._gen
        if (cached := gen.loaded_modules.get(fullname)) is not None:
            return cached
        if fullname not in gen.sources:
            raise ModuleNotFoundError(f"No module named {fullname!r}", name=fullname)

        filepath, source = gen.sources[fullname]
        is_pkg = self._is_virtual_package(fullname)
        internal_name = f"_xtbridge_native_{self._runner.instance_tag}_g{gen.generation}.{fullname}"

        mod = types.ModuleType(fullname)
        mod.__file__ = filepath
        mod.__package__ = fullname if is_pkg else fullname.rpartition(".")[0]
        if is_pkg:
            mod.__path__ = []  # type: ignore[assignment]
        mod.__dict__.update(self._runner._qmt_base)
        mod.__dict__["__builtins__"] = self.builtins_dict

        gen.loaded_modules[fullname] = mod
        sys.modules[internal_name] = mod
        gen.sys_module_keys.append(internal_name)
        _register_linecache(filepath, source, gen.linecache_keys)

        try:
            code_obj = compile(source, filepath, "exec")
            exec(code_obj, mod.__dict__, mod.__dict__)
        except Exception:
            gen.loaded_modules.pop(fullname, None)
            sys.modules.pop(internal_name, None)
            raise
        return mod

    def _ensure_chain(self, fullname: str) -> types.ModuleType:
        gen = self._gen
        cur_name = ""
        top_mod: types.ModuleType | None = None
        parent_mod: types.ModuleType | None = None
        for part in fullname.split("."):
            cur_name = f"{cur_name}.{part}" if cur_name else part
            if cur_name in gen.sources:
                mod = self._load_virtual(cur_name)
            elif self._is_virtual_package(cur_name):
                # 支持无 __init__.py 的隐式命名空间包
                if (mod := gen.loaded_modules.get(cur_name)) is None:
                    mod = types.ModuleType(cur_name)
                    mod.__package__ = cur_name
                    mod.__path__ = []  # type: ignore[assignment]
                    gen.loaded_modules[cur_name] = mod
            else:
                raise ModuleNotFoundError(f"No module named {cur_name!r}", name=cur_name)
            if parent_mod is not None:
                setattr(parent_mod, part, mod)
            if top_mod is None:
                top_mod = mod
            parent_mod = mod
        assert top_mod is not None
        return top_mod

    def _is_virtual_target(self, target: str) -> bool:
        return target in self._gen.sources or self._is_virtual_package(target)

    def _preload_fromlist(
        self,
        target: str,
        target_mod: types.ModuleType,
        fromlist: tuple[str, ...] | list[str],
    ) -> None:
        for attr in fromlist:
            if attr == "*" or hasattr(target_mod, attr):
                continue
            sub_name = f"{target}.{attr}"
            if self._is_virtual_target(sub_name):
                self._ensure_chain(sub_name)

    def import_module(
        self,
        name: str,
        globals_dict: dict[str, Any] | None = None,
        locals_dict: Any = None,
        fromlist: tuple[str, ...] | list[str] = (),
        level: int = 0,
    ) -> Any:
        bridged = self._runner._try_import_native_bridge(
            self._orig_import, name, globals_dict, locals_dict, fromlist, level
        )
        if bridged is not None:
            return bridged

        pkg = str((globals_dict or {}).get("__package__") or "")
        target = _resolve_relative_module(name, pkg, level) if level > 0 else name

        if not self._is_virtual_target(target):
            return self._orig_import(name, globals_dict, locals_dict, fromlist, level)

        top_mod = self._ensure_chain(target)
        target_mod = self._gen.loaded_modules[target]
        if not fromlist:
            return top_mod if level == 0 else target_mod

        self._preload_fromlist(target, target_mod, fromlist)
        return target_mod


class NativeRunner:
    """大 QMT 原生策略热重载执行器（每个 ``KernelServer`` 实例独占一个）。"""

    def __init__(
        self,
        *,
        boot_id: str,
        instance_tag: str,
        target_globals: dict[str, Any],
        qmt_globals_snapshot: dict[str, Any],
        read_only: bool = False,
        logger: AuditLogger,
        log_buffer_size: int = DEFAULT_LOG_BUFFER_SIZE,
        error_circuit_threshold: int = DEFAULT_ERROR_CIRCUIT_THRESHOLD,
        now_fn: Callable[[], float] | None = None,
        on_log: LogSink | None = None,
        debug_bind_host: str = "127.0.0.1",
        debug_allowed_ips: frozenset[str] = frozenset({"127.0.0.1"}),
        debug_allow_all_ips: bool = False,
        has_live_accounts: bool = False,
    ) -> None:
        self.boot_id = boot_id
        self.instance_tag = instance_tag
        self._target_globals = target_globals
        self._read_only = bool(read_only)
        self.logger = logger
        self._now_fn = now_fn or time.time
        self._on_log = on_log
        self._error_circuit_threshold = max(1, int(error_circuit_threshold))

        self._qmt_base: dict[str, Any] = self._build_qmt_base(qmt_globals_snapshot)
        self._native_bridge_mod: types.ModuleType = self._build_native_bridge_module()

        self._active_ctx: Any = None
        self._active_proxy: _NativeContextProxy | None = None
        self._active_gen: _StrategyGeneration | None = None
        self._generation_seq: int = 0
        self._deploy_count: int = 0
        self._last_deploy_ms: float = 0.0
        self._last_handlebar_ms: float = 0.0
        self._handlebar_count: int = 0
        self._last_error: str = ""
        self._consecutive_errors: int = 0
        self._circuit_open: bool = False

        # 永久 Trampoline 注册表与幂等去重集合
        self._trampolines: dict[str, Callable[..., Any]] = {}
        self._registered_run_times: set[tuple[str, str, str, str]] = set()
        self._scheduled_keys: set[int | str] = set()

        # 日志环形缓冲
        self._log_seq: int = 0
        self.log_buffer: collections.deque[NativeLogRecord] = collections.deque(
            maxlen=max(100, int(log_buffer_size))
        )

        # 会话级远程调试管理器（默认关闭，调用侧按需开启）
        self.debug_manager = NativeDebugManager(
            bind_host=debug_bind_host,
            allowed_ips=debug_allowed_ips,
            allow_all_ips=debug_allow_all_ips,
            has_live_accounts=has_live_accounts,
            get_tracked_files=self.tracked_files,
            emit_log=lambda level, text, src: self.emit_log(level, text, source=src),
            logger=self.logger,
        )

    def _wrap_qmt_callable(self, name: str, fn: Callable[..., Any]) -> Callable[..., Any]:
        is_write_trade = name in _WRITE_TRADE_BUILTINS

        def _wrapped(*args: Any, **kwargs: Any) -> Any:
            if is_write_trade and self._read_only:
                msg = f"READ_ONLY 模式已开启，禁止调用大 QMT 交易函数 {name}()"
                self.emit_log("warning", msg, source="guard")
                raise PermissionError(msg)
            clean_args = tuple(_unwrap_proxy(a) for a in args)
            clean_kwargs = {k: _unwrap_proxy(v) for k, v in kwargs.items()}
            return fn(*clean_args, **clean_kwargs)

        _wrapped.__name__ = name
        _wrapped.__qualname__ = name
        return _wrapped

    def _build_qmt_base(self, snapshot: dict[str, Any]) -> dict[str, Any]:
        base: dict[str, Any] = {}
        for name, val in snapshot.items():
            if name.startswith("__") or name in _HOST_RESERVED_NAMES:
                continue
            if callable(val) and not isinstance(val, type):
                base[name] = self._wrap_qmt_callable(name, val)
            else:
                base[name] = val
        return base

    def _build_native_bridge_module(self) -> types.ModuleType:
        """构造大 QMT 运行期专属的 ``xtbridge.native`` 代理模块。

        用户策略可直接写 ``from xtbridge import native``、``native.run(...)``、
        ``native.snapshot(locals())`` 以及 ``from xtbridge.native import ContextInfo, passorder``：
        - ``run(...)`` 在大 QMT 进程内自动为空操作，直接继续执行下方原生策略代码
        - ``snapshot(...)`` 非阻塞输出局部变量摘要至外部终端
        - 大 QMT 内置函数自动解析为当前进程真实函数并套用 ``READ_ONLY`` 防护
        """
        mod = types.ModuleType("xtbridge.native")
        mod.__dict__["ContextInfo"] = _RuntimeContextInfoType
        for struct_name in _RUNTIME_STRUCT_PLACEHOLDERS:
            mod.__dict__[struct_name] = type(struct_name, (), {})
        mod.__dict__["run"] = lambda *_args, **_kwargs: None
        mod.__dict__["snapshot"] = self.snapshot
        for name, val in self._qmt_base.items():
            mod.__dict__[name] = val
        return mod

    def _build_xtbridge_bridge_module(
        self,
        orig_import: Callable[..., Any],
        globals_dict: dict[str, Any] | None,
        locals_dict: Any,
        fromlist: tuple[str, ...] | list[str],
    ) -> types.ModuleType:
        """拦截 ``from xtbridge import native``（兼容与其他符号同时导入）。"""
        top = types.ModuleType("xtbridge")
        top.__dict__["native"] = self._native_bridge_mod
        other_names = tuple(a for a in fromlist if a != "native")
        if other_names:
            real_pkg = orig_import("xtbridge", globals_dict, locals_dict, other_names, 0)
            for attr in other_names:
                if hasattr(real_pkg, attr):
                    top.__dict__[attr] = getattr(real_pkg, attr)
        return top

    def _try_import_native_bridge(
        self,
        orig_import: Callable[..., Any],
        name: str,
        globals_dict: dict[str, Any] | None,
        locals_dict: Any,
        fromlist: tuple[str, ...] | list[str],
        level: int,
    ) -> types.ModuleType | None:
        if level != 0:
            return None
        if name == "xtbridge.native":
            if fromlist:
                return self._native_bridge_mod
            top = types.ModuleType("xtbridge")
            top.__dict__["native"] = self._native_bridge_mod
            return top
        if name == "xtbridge" and fromlist and "native" in fromlist:
            return self._build_xtbridge_bridge_module(
                orig_import, globals_dict, locals_dict, fromlist
            )
        return None

    def snapshot(self, data: Any, label: str = "") -> None:
        """非阻塞变量快照探针：将局部变量或对象摘要推送至外部日志流。"""
        summary, rendered = format_snapshot_vars(data)
        tag = label.strip() or "snapshot"
        self.emit_log(
            "snapshot",
            rendered,
            source=tag,
            extra={"snapshot": summary},
        )

    def tracked_files(self) -> dict[str, str]:
        """返回当前已部署策略的 ``{规范化路径: 原始展示路径}`` 映射。"""
        gen = self._active_gen
        if gen is None:
            return {}
        return {canonical_path(fp): fp for fp, _code in gen.sources.values() if fp}

    def set_context(self, ctx: Any) -> None:
        if ctx is None:
            return
        if ctx is not self._active_ctx:
            self._active_ctx = ctx
            self._active_proxy = _NativeContextProxy(ctx, self)

    # ======================== 日志与事件推送 ========================

    def emit_log(
        self,
        level: str,
        text: str,
        *,
        source: str = "strategy",
        extra: dict[str, Any] | None = None,
    ) -> NativeLogRecord:
        self._log_seq += 1
        event_id = f"{self.boot_id}-n{self._log_seq}"
        payload: dict[str, Any] = {
            "seq": self._log_seq,
            "level": level,
            "source": source,
            "text": text,
            "generation": self._active_gen.generation if self._active_gen else 0,
            "ts": self._now_fn(),
        }
        if extra:
            payload.update(extra)
        rec = NativeLogRecord(seq=self._log_seq, event_id=event_id, payload=payload)
        self.log_buffer.append(rec)
        if self._on_log is not None:
            with contextlib.suppress(Exception):
                self._on_log({"event": "log", "event_id": event_id, "payload": payload})
        return rec

    def compute_log_replay(self, last_event_id: str) -> tuple[bool, list[NativeLogRecord]]:
        return compute_replay(
            last_event_id,
            boot_id=self.boot_id,
            sep="-n",
            cur_seq=self._log_seq,
            buffer=self.log_buffer,
            seq_of=lambda rec: rec.seq,
        )

    def _make_local_print(self, capture_sink: list[str] | None = None) -> Callable[..., None]:
        real_print = builtins.print

        def _local_print(*args: Any, **kwargs: Any) -> None:
            if kwargs.get("file") is not None:
                real_print(*args, **kwargs)
                return
            buf = io.StringIO()
            sep = kwargs.get("sep", " ")
            end = kwargs.get("end", "\n")
            real_print(*args, sep=sep, end=end, file=buf)
            text = buf.getvalue().removesuffix("\n")
            if capture_sink is not None:
                capture_sink.append(text)
            self.emit_log("stdout", text, source="print")
            with contextlib.suppress(Exception):
                real_print(text)

        return _local_print

    # ======================== 内存多文件虚拟导入 ========================

    def _make_builtins_dict(
        self,
        gen: _StrategyGeneration,
        capture_sink: list[str] | None = None,
    ) -> dict[str, Any]:
        loader = _VirtualModuleLoader(self, gen, self._make_local_print(capture_sink))
        return loader.builtins_dict

    def _cleanup_generation(
        self,
        gen: _StrategyGeneration | None,
        *,
        keep_linecache_keys: set[str] | frozenset[str] = frozenset(),
    ) -> None:
        if gen is None:
            return
        for mod_key in gen.sys_module_keys:
            sys.modules.pop(mod_key, None)
        for lc_key in gen.linecache_keys:
            if lc_key not in keep_linecache_keys:
                linecache.cache.pop(lc_key, None)
        gen.loaded_modules.clear()
        gen.entry_obj = None

    # ======================== 定时器托管（Trampoline + schedule_run） ========================

    def _ensure_trampoline(self, funcname: str) -> None:
        if funcname in self._trampolines:
            return

        def _trampoline(ctx: Any) -> None:
            self.dispatch_timer(funcname, ctx)

        _trampoline.__name__ = funcname
        _trampoline.__qualname__ = funcname
        self._trampolines[funcname] = _trampoline
        self._target_globals[funcname] = _trampoline

    def _register_run_time(
        self,
        real_ctx: Any,
        funcname: str,
        intervalday: str,
        time_str: str,
        exchange: str,
    ) -> Any:
        clean_name = str(funcname).strip()
        if not clean_name or clean_name in _HOST_RESERVED_NAMES:
            raise ValueError(f"invalid or reserved run_time callback name: {funcname!r}")

        self._ensure_trampoline(clean_name)
        sig = (clean_name, str(intervalday), str(time_str), str(exchange))
        if sig in self._registered_run_times:
            if self._active_gen is not None:
                self._active_gen.active_run_times.add(clean_name)
            self.emit_log(
                "info",
                f"复用已有 run_time 定时器: {clean_name} ({intervalday})",
                source="runtime",
            )
            return None

        ret = real_ctx.run_time(clean_name, intervalday, time_str, exchange)
        self._registered_run_times.add(sig)
        if self._active_gen is not None:
            self._active_gen.active_run_times.add(clean_name)
        return ret

    def _register_schedule_run(
        self,
        real_ctx: Any,
        func: Callable[..., Any],
        time_point: Any,
        repeat_times: int,
        interval: Any,
        name: str,
    ) -> Any:
        gen_id = self._active_gen.generation if self._active_gen is not None else 0

        def _guarded_cb(ctx: Any) -> Any:
            if self._active_gen is None or self._active_gen.generation != gen_id:
                return None
            self.set_context(ctx)
            return self._run_guarded(
                f"schedule_run:{name or getattr(func, '__name__', 'cb')}",
                func,
                self._active_proxy,
            )

        key = real_ctx.schedule_run(
            _guarded_cb,
            time_point,
            repeat_times=repeat_times,
            interval=interval,
            name=name,
        )
        if key is not None:
            self._scheduled_keys.add(key)
        return key

    def _cancel_schedule_run(self, real_ctx: Any, key: int | str) -> Any:
        self._scheduled_keys.discard(key)
        return real_ctx.cancel_schedule_run(key)

    def _cancel_all_scheduled(self) -> int:
        if not self._scheduled_keys or self._active_ctx is None:
            self._scheduled_keys.clear()
            return 0
        cancel_fn = getattr(self._active_ctx, "cancel_schedule_run", None)
        cancelled = 0
        for key in list(self._scheduled_keys):
            self._scheduled_keys.discard(key)
            if callable(cancel_fn):
                with contextlib.suppress(Exception):
                    cancel_fn(key)
                    cancelled += 1
        return cancelled

    # ======================== 异常隔离与熔断 ========================

    def _run_guarded(
        self,
        label: str,
        fn: Callable[..., Any],
        *args: Any,
        count_circuit: bool = False,
    ) -> tuple[bool, Any, str]:
        if count_circuit and self._circuit_open:
            return False, None, "strategy circuit breaker is open due to repeated errors"
        try:
            result = self.debug_manager.run_traced(fn, *args)
            if count_circuit:
                self._consecutive_errors = 0
            return True, result, ""
        except Exception:
            tb = traceback.format_exc()
            self._last_error = tb
            self.emit_log("error", f"[{label}] 未捕获异常:\n{tb.rstrip()}", source=label)
            self.logger.error(f"native {label} exception:\n{tb.rstrip()}")
            if count_circuit:
                self._consecutive_errors += 1
                if self._consecutive_errors >= self._error_circuit_threshold:
                    self._circuit_open = True
                    msg = (
                        f"连续异常达到 {self._consecutive_errors} 次，已自动暂停回调执行"
                        "（修复代码并重新热重载后自动恢复）"
                    )
                    self.emit_log("error", msg, source="circuit")
                    self.logger.warning(f"native circuit opened: {msg}")
            return False, None, tb

    # ======================== 对外控制面操作 ========================

    def _run_deploy_hooks(
        self,
        entry_obj: types.ModuleType,
        *,
        mode: str,
        had_prev: bool,
        run_init: bool | None,
    ) -> tuple[list[str], str]:
        if self._active_proxy is None:
            return [], ""
        should_init = (mode == "reinit") or (not had_prev) if run_init is None else bool(run_init)
        hook_names = ("init", "after_init") if should_init else (("on_reload",) if had_prev else ())
        hooks_called: list[str] = []
        for name in hook_names:
            fn = getattr(entry_obj, name, None)
            if not callable(fn):
                continue
            ok, _, err = self._run_guarded(name, fn, self._active_proxy)
            hooks_called.append(name)
            if not ok:
                return hooks_called, err
        return hooks_called, ""

    def deploy(
        self,
        raw_files: dict[str, Any],
        *,
        entry: str = "",
        mode: str = "hot",
        run_init: bool | None = None,
    ) -> dict[str, Any]:
        """原子编译加载单文件或多文件策略包，失败时保留旧策略运行不受影响。"""
        if mode not in ("hot", "reinit"):
            raise ValueError(f"mode must be 'hot' or 'reinit', got {mode!r}")

        sources, entry_mod = _normalize_sources(raw_files, entry)
        # 第一阶段：先校验全部文件语法，提前暴露 SyntaxError 且不递增版本号、不产生任何副作用
        for fp, code in sources.values():
            compile(code, fp, "exec")

        code_hash = _compute_bundle_hash(entry_mod, sources)
        self._generation_seq += 1
        gen_num = self._generation_seq
        entry_path = sources[entry_mod][0]

        new_gen = _StrategyGeneration(
            generation=gen_num,
            entry_module=entry_mod,
            entry_filepath=entry_path,
            code_hash=code_hash,
            files=sorted(sources.keys()),
            sources=sources,
        )

        t0 = time.perf_counter()
        captured_output: list[str] = []
        local_builtins = self._make_builtins_dict(new_gen, capture_sink=captured_output)
        try:
            local_builtins["__import__"](entry_mod, {}, {}, (), 0)
            entry_obj = new_gen.loaded_modules[entry_mod]
            new_gen.entry_obj = entry_obj
        except Exception:
            self._cleanup_generation(new_gen)
            if self._active_gen is not None:
                _refresh_generation_linecache(self._active_gen)
            raise

        # 第二阶段：原子切换到新一代策略，随后清理旧代缓存
        prev_gen = self._active_gen
        had_prev = prev_gen is not None
        if prev_gen is not None and mode == "hot":
            new_gen.active_run_times.update(prev_gen.active_run_times)

        self._active_gen = new_gen
        self._deploy_count += 1
        self._consecutive_errors = 0
        self._circuit_open = False
        self._last_error = ""

        cancelled_sched = self._cancel_all_scheduled() if mode == "reinit" else 0
        self._cleanup_generation(prev_gen, keep_linecache_keys=set(new_gen.linecache_keys))

        # 第三阶段：按模式执行生命周期钩子（init / after_init / on_reload）
        hooks_called, hook_error = self._run_deploy_hooks(
            entry_obj, mode=mode, had_prev=had_prev, run_init=run_init
        )

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        self._last_deploy_ms = elapsed_ms
        callbacks = [
            name for name in _NATIVE_CALLBACK_NAMES if callable(getattr(entry_obj, name, None))
        ]

        if elapsed_ms >= DEFAULT_SLOW_EXEC_WARN_MS:
            self.emit_log(
                "warning",
                f"部署耗时较长 ({elapsed_ms}ms)，建议避免在模块顶层执行重计算",
                source="runtime",
            )

        self.emit_log(
            "info",
            f"热重载成功 gen={gen_num} entry={entry_mod} hash={code_hash} "
            f"mode={mode} hooks={hooks_called} elapsed={elapsed_ms}ms",
            source="deploy",
        )
        self.logger.info(
            f"native deploy gen={gen_num} entry={entry_mod} hash={code_hash} "
            f"files={len(sources)} mode={mode} hooks={hooks_called} "
            f"cancelled_sched={cancelled_sched} ms={elapsed_ms}"
        )

        return {
            "generation": gen_num,
            "entry": entry_mod,
            "entry_path": entry_path,
            "code_hash": code_hash,
            "files": new_gen.files,
            "mode": mode,
            "callbacks": callbacks,
            "hooks_called": hooks_called,
            "hook_error": hook_error,
            "cancelled_schedules": cancelled_sched,
            "output": captured_output,
            "elapsed_ms": elapsed_ms,
        }

    @contextlib.contextmanager
    def _eval_scope(
        self,
        code: str,
        filename: str,
        captured: list[str],
    ) -> Generator[dict[str, Any], None, None]:
        local_print = self._make_local_print(capture_sink=captured)
        if self._active_gen is not None and self._active_gen.entry_obj is not None:
            env = self._active_gen.entry_obj.__dict__
            prev_builtins = env.get("__builtins__")
            temp_builtins = (
                dict(prev_builtins) if isinstance(prev_builtins, dict) else dict(builtins.__dict__)
            )
            temp_builtins["print"] = local_print
        else:
            env = dict(self._qmt_base)
            prev_builtins = None
            temp_builtins = dict(builtins.__dict__)
            temp_builtins["print"] = local_print
            temp_builtins["__import__"] = self._make_standalone_import()

        had_ctx = "ContextInfo" in env
        prev_ctx = env.get("ContextInfo")
        env["ContextInfo"] = self._active_proxy
        env["__builtins__"] = temp_builtins

        lc_keys: list[str] = []
        _register_linecache(filename, code, lc_keys)
        try:
            yield env
        finally:
            if prev_builtins is not None:
                env["__builtins__"] = prev_builtins
            if had_ctx:
                env["ContextInfo"] = prev_ctx
            else:
                env.pop("ContextInfo", None)
            for k in lc_keys:
                linecache.cache.pop(k, None)

    def eval_code(self, code: str, *, filename: str = "<native-eval>") -> dict[str, Any]:
        """在当前策略上下文与 ``ContextInfo`` 中执行表达式或语句片段。"""
        if not isinstance(code, str) or not code.strip():
            raise ValueError("code must be a non-empty string")
        code = _normalize_source_text(code)

        t0 = time.perf_counter()
        captured: list[str] = []
        result_repr: str | None = None
        error_tb = ""
        with self._eval_scope(code, filename, captured) as env:
            try:
                try:
                    expr_code = compile(code, filename, "eval")
                except SyntaxError:
                    exec(compile(code, filename, "exec"), env, env)
                else:
                    val = eval(expr_code, env, env)
                    if val is not None:
                        result_repr = repr(val)
            except Exception:
                error_tb = traceback.format_exc()
                self._last_error = error_tb
                self.emit_log("error", f"[eval] 执行异常:\n{error_tb.rstrip()}", source="eval")

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        self.logger.info(f"native eval len={len(code)} ok={not error_tb} ms={elapsed_ms}")
        return {
            "ok": not error_tb,
            "result": result_repr,
            "output": captured,
            "error": error_tb,
            "elapsed_ms": elapsed_ms,
        }

    def _make_standalone_import(self) -> Callable[..., Any]:
        orig_import = builtins.__import__

        def _standalone_import(
            name: str,
            globals_dict: dict[str, Any] | None = None,
            locals_dict: Any = None,
            fromlist: tuple[str, ...] | list[str] = (),
            level: int = 0,
        ) -> Any:
            bridged = self._try_import_native_bridge(
                orig_import, name, globals_dict, locals_dict, fromlist, level
            )
            if bridged is not None:
                return bridged
            return orig_import(name, globals_dict, locals_dict, fromlist, level)

        return _standalone_import

    def invoke(self, func_name: str) -> dict[str, Any]:
        """手动触发当前已加载策略的指定入口函数（如 ``init`` / ``handlebar``）。"""
        clean = func_name.strip()
        if not clean:
            raise ValueError("func_name is required")
        if self._active_gen is None or self._active_gen.entry_obj is None:
            raise RuntimeError("no native strategy is currently deployed")
        fn = getattr(self._active_gen.entry_obj, clean, None)
        if not callable(fn):
            raise AttributeError(f"strategy has no callable {clean!r}")

        t0 = time.perf_counter()
        ok, ret, err = self._run_guarded(
            f"invoke:{clean}",
            fn,
            self._active_proxy,
        )
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        return {
            "func": clean,
            "ok": ok,
            "result": repr(ret) if ret is not None else None,
            "error": err,
            "elapsed_ms": elapsed_ms,
        }

    def reset(self) -> dict[str, Any]:
        """卸载当前策略、调用其 ``stop``（若存在）并取消所有托管定时器。"""
        stopped = False
        if (
            self._active_gen is not None
            and self._active_gen.entry_obj is not None
            and self._active_proxy is not None
            and callable(stop_fn := getattr(self._active_gen.entry_obj, "stop", None))
        ):
            self._run_guarded("stop", stop_fn, self._active_proxy)
            stopped = True

        cancelled = self._cancel_all_scheduled()
        prev = self._active_gen
        self._active_gen = None
        self._cleanup_generation(prev)
        self._consecutive_errors = 0
        self._circuit_open = False
        self.emit_log("info", "已卸载当前原生策略并清理托管定时器", source="reset")
        self.logger.info(f"native reset stopped={stopped} cancelled_schedules={cancelled}")
        return {
            "stopped": stopped,
            "cancelled_schedules": cancelled,
        }

    def start_debug(
        self,
        *,
        mode: str = "pdb",
        breakpoints: list[dict[str, Any]] | None = None,
        timeout: float = DEFAULT_DEBUG_TIMEOUT,
        port: int = 0,
    ) -> dict[str, Any]:
        return self.debug_manager.start(
            mode=mode,
            breakpoints=breakpoints or (),
            timeout=timeout,
            port=port,
        )

    def set_debug_breakpoints(self, breakpoints: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return self.debug_manager.set_breakpoints(breakpoints)

    def stop_debug(self) -> dict[str, Any]:
        return self.debug_manager.stop()

    def debug_status(self) -> dict[str, Any]:
        return self.debug_manager.status()

    def status(self) -> dict[str, Any]:
        gen = self._active_gen
        entry_obj = gen.entry_obj if gen is not None else None
        callbacks = (
            [name for name in _NATIVE_CALLBACK_NAMES if callable(getattr(entry_obj, name, None))]
            if entry_obj is not None
            else []
        )
        return {
            "deployed": gen is not None,
            "generation": gen.generation if gen is not None else 0,
            "deploy_count": self._deploy_count,
            "entry": gen.entry_module if gen is not None else "",
            "entry_path": gen.entry_filepath if gen is not None else "",
            "code_hash": gen.code_hash if gen is not None else "",
            "files": list(gen.files) if gen is not None else [],
            "callbacks": callbacks,
            "read_only": self._read_only,
            "handlebar_count": self._handlebar_count,
            "last_deploy_ms": self._last_deploy_ms,
            "last_handlebar_ms": self._last_handlebar_ms,
            "registered_run_times": sorted(gen.active_run_times) if gen is not None else [],
            "scheduled_count": len(self._scheduled_keys),
            "circuit_open": self._circuit_open,
            "consecutive_errors": self._consecutive_errors,
            "last_error": self._last_error,
            "log_seq": self._log_seq,
            "debug": self.debug_manager.status(),
        }

    # ======================== 大 QMT 生命周期回调转发 ========================

    def dispatch_after_init(self, ctx: Any) -> None:
        self.set_context(ctx)
        if self._active_gen is None or self._active_gen.entry_obj is None:
            return
        if callable(fn := getattr(self._active_gen.entry_obj, "after_init", None)):
            self._run_guarded("after_init", fn, self._active_proxy)

    def dispatch_handlebar(self, ctx: Any) -> None:
        self.set_context(ctx)
        if self._active_gen is None or self._active_gen.entry_obj is None:
            return
        fn = getattr(self._active_gen.entry_obj, "handlebar", None)
        if not callable(fn):
            return
        t0 = time.perf_counter()
        self._handlebar_count += 1
        self._run_guarded("handlebar", fn, self._active_proxy, count_circuit=True)
        self._last_handlebar_ms = round((time.perf_counter() - t0) * 1000.0, 3)

    def dispatch_timer(self, funcname: str, ctx: Any) -> None:
        self.set_context(ctx)
        gen = self._active_gen
        if gen is None or gen.entry_obj is None or funcname not in gen.active_run_times:
            return
        fn = getattr(gen.entry_obj, funcname, None)
        if not callable(fn):
            return
        self._run_guarded(f"timer:{funcname}", fn, self._active_proxy, count_circuit=True)

    def dispatch_callback(self, callback_name: str, ctx: Any, *args: Any) -> None:
        self.set_context(ctx)
        if self._active_gen is None or self._active_gen.entry_obj is None:
            return
        fn = getattr(self._active_gen.entry_obj, callback_name, None)
        if not callable(fn):
            return
        self._run_guarded(callback_name, fn, self._active_proxy, *args)

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self.debug_manager.stop()
        with contextlib.suppress(Exception):
            self.reset()

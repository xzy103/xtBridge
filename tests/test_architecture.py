"""包内模块边界、零第三方依赖、无循环导入与大 QMT 内核安全红线静态守卫。"""

from __future__ import annotations

import ast
import pathlib
import sys
from dataclasses import dataclass

SRC_ROOT = pathlib.Path(__file__).resolve().parents[1] / "src"
PKG_ROOT = SRC_ROOT / "xtbridge"
STDLIB_MODULES = sys.stdlib_module_names

_LAZY_EXTERNAL_ALLOWLIST: dict[str, frozenset[str]] = {
    "xtbridge.codec": frozenset({"numpy", "pandas"}),
    "xtbridge._dry_run_data": frozenset({"numpy", "pandas"}),
    "xtbridge._xtdata_remote": frozenset({"pandas"}),
}

_KERNEL_ALLOWED_ROOT_DEPS: frozenset[str] = frozenset(
    {
        "xtbridge",
        "xtbridge._common",
        "xtbridge.codec",
        "xtbridge.xtconstant",
    }
)

_NATIVE_FORBIDDEN_DEPS: frozenset[str] = frozenset(
    {
        "xtbridge._dry_run",
        "xtbridge._dry_run_data",
        "xtbridge.xttrader",
        "xtbridge.xtdata",
        "xtbridge._xtdata_remote",
    }
)

type ImportTarget = tuple[str, int]


@dataclass(frozen=True, slots=True)
class _ModuleInfo:
    name: str
    path: pathlib.Path
    is_pkg: bool
    tree: ast.Module
    runtime_internal: tuple[ImportTarget, ...]
    top_level_external: tuple[ImportTarget, ...]
    all_external: tuple[ImportTarget, ...]


def _module_name_for(path: pathlib.Path) -> tuple[str, bool]:
    rel = path.relative_to(SRC_ROOT).with_suffix("")
    parts = list(rel.parts)
    is_pkg = parts[-1] == "__init__"
    if is_pkg:
        parts.pop()
    return ".".join(parts), is_pkg


def _is_type_checking_guard(test: ast.expr) -> bool:
    match test:
        case ast.Name(id="TYPE_CHECKING"):
            return True
        case ast.Attribute(attr="TYPE_CHECKING"):
            return True
        case _:
            return False


def _resolve_relative_import(
    cur_module: str,
    is_pkg: bool,
    level: int,
    target: str | None,
) -> str:
    base = cur_module.split(".") if is_pkg else cur_module.split(".")[:-1]
    if level > 1:
        base = base[: -(level - 1)]
    if target:
        base.append(target)
    return ".".join(base)


def _extract_import_targets(
    node: ast.Import | ast.ImportFrom,
    cur_module: str,
    is_pkg: bool,
) -> list[str]:
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if node.level > 0:
        resolved = _resolve_relative_import(cur_module, is_pkg, node.level, node.module)
        if node.module:
            return [resolved]
        return [f"{resolved}.{alias.name}" for alias in node.names]
    if node.module:
        return [node.module]
    return []


def _parse_module(path: pathlib.Path) -> _ModuleInfo:
    name, is_pkg = _module_name_for(path)
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    runtime_internal: list[ImportTarget] = []
    top_level_external: list[ImportTarget] = []
    all_external: list[ImportTarget] = []

    def record_import(stmt: ast.Import | ast.ImportFrom, *, top_level: bool) -> None:
        for target in _extract_import_targets(stmt, name, is_pkg):
            root_pkg = target.split(".", 1)[0]
            if root_pkg == "xtbridge":
                runtime_internal.append((target, stmt.lineno))
                continue
            if root_pkg in STDLIB_MODULES:
                continue
            all_external.append((root_pkg, stmt.lineno))
            if top_level:
                top_level_external.append((root_pkg, stmt.lineno))

    def walk_block(stmts: list[ast.stmt], *, top_level: bool) -> None:
        for stmt in stmts:
            if isinstance(stmt, (ast.Import, ast.ImportFrom)):
                record_import(stmt, top_level=top_level)
                continue
            if isinstance(stmt, ast.If) and _is_type_checking_guard(stmt.test):
                walk_block(stmt.orelse, top_level=top_level)
                continue
            child_top_level = top_level and not isinstance(
                stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
            )
            for child in ast.iter_child_nodes(stmt):
                if isinstance(child, ast.stmt):
                    walk_block([child], top_level=child_top_level)
                elif isinstance(child, (ast.ExceptHandler, ast.match_case)):
                    walk_block(child.body, top_level=child_top_level)

    walk_block(tree.body, top_level=True)
    return _ModuleInfo(
        name=name,
        path=path,
        is_pkg=is_pkg,
        tree=tree,
        runtime_internal=tuple(runtime_internal),
        top_level_external=tuple(top_level_external),
        all_external=tuple(all_external),
    )


def _load_package_modules() -> dict[str, _ModuleInfo]:
    modules: dict[str, _ModuleInfo] = {}
    for path in sorted(PKG_ROOT.rglob("*.py")):
        info = _parse_module(path)
        modules[info.name] = info
    return modules


def _canonical_internal_module(target: str, known: set[str]) -> str:
    candidate = target
    while candidate and candidate not in known:
        candidate, sep, _ = candidate.rpartition(".")
        if not sep:
            return target
    return candidate


def _is_in_subpackage(module_name: str, subpackage: str) -> bool:
    return module_name == subpackage or module_name.startswith(f"{subpackage}.")


def test_zero_third_party_dependencies_for_kernel_native_and_core_modules() -> None:
    modules = _load_package_modules()
    top_level_violations: list[str] = []
    lazy_violations: list[str] = []

    for mod_name, info in sorted(modules.items()):
        for ext_pkg, lineno in info.top_level_external:
            top_level_violations.append(f"{mod_name}:{lineno} 顶层导入了第三方包 {ext_pkg!r}")
        allowed = _LAZY_EXTERNAL_ALLOWLIST.get(mod_name, frozenset())
        for ext_pkg, lineno in info.all_external:
            if ext_pkg not in allowed:
                lazy_violations.append(f"{mod_name}:{lineno} 导入了未允许的第三方包 {ext_pkg!r}")

    assert not top_level_violations, "\n".join(top_level_violations)
    assert not lazy_violations, "\n".join(lazy_violations)


def test_module_domain_boundaries() -> None:
    modules = _load_package_modules()
    known = set(modules)
    violations: list[str] = []

    for mod_name, info in sorted(modules.items()):
        for raw_target, lineno in info.runtime_internal:
            target = _canonical_internal_module(raw_target, known)

            if mod_name == "xtbridge._common":
                violations.append(f"{mod_name}:{lineno} 底层共享模块不得依赖 {target}")
                continue

            if _is_in_subpackage(mod_name, "xtbridge.kernel"):
                if not (
                    _is_in_subpackage(target, "xtbridge.kernel")
                    or target in _KERNEL_ALLOWED_ROOT_DEPS
                ):
                    violations.append(f"{mod_name}:{lineno} 内核域不得依赖 {target}")
                continue

            if _is_in_subpackage(target, "xtbridge.kernel"):
                sub = target.removeprefix("xtbridge.kernel.")
                if target != "xtbridge.kernel" and sub.startswith("_"):
                    violations.append(f"{mod_name}:{lineno} 不得穿透导入内核私有模块 {target}")

            if _is_in_subpackage(mod_name, "xtbridge.native") and (
                _is_in_subpackage(target, "xtbridge.kernel") or target in _NATIVE_FORBIDDEN_DEPS
            ):
                violations.append(f"{mod_name}:{lineno} native 域不得依赖 {target}")

    assert not violations, "\n".join(violations)


def test_no_runtime_circular_imports() -> None:
    modules = _load_package_modules()
    known = set(modules)
    graph: dict[str, set[str]] = {name: set() for name in known}

    for mod_name, info in modules.items():
        for raw_target, _ in info.runtime_internal:
            target = _canonical_internal_module(raw_target, known)
            if target in known and target != mod_name:
                graph[mod_name].add(target)

    state: dict[str, int] = {}
    cycles: list[str] = []

    def dfs(node: str, stack: list[str]) -> None:
        state[node] = 1
        stack.append(node)
        for nxt in sorted(graph[node]):
            nxt_state = state.get(nxt, 0)
            if nxt_state == 1:
                idx = stack.index(nxt)
                cycles.append(" -> ".join([*stack[idx:], nxt]))
            elif nxt_state == 0:
                dfs(nxt, stack)
        stack.pop()
        state[node] = 2

    for mod_name in sorted(known):
        if state.get(mod_name, 0) == 0:
            dfs(mod_name, [])

    assert not cycles, "检测到运行时循环导入:\n" + "\n".join(cycles)


def _is_os_path_dirname_call(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "dirname"
        and isinstance(node.func.value, ast.Attribute)
        and node.func.value.attr == "path"
        and isinstance(node.func.value.value, ast.Name)
        and node.func.value.value.id == "os"
    )


def test_kernel_sandbox_safety_guards() -> None:
    modules = _load_package_modules()
    violations: list[str] = []

    for mod_name, info in sorted(modules.items()):
        if not _is_in_subpackage(mod_name, "xtbridge.kernel"):
            continue

        parents: dict[ast.AST, ast.AST] = {}
        for parent in ast.walk(info.tree):
            for child in ast.iter_child_nodes(parent):
                parents[child] = parent

        for node in ast.walk(info.tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "importlib.metadata" or alias.name.startswith(
                        "importlib.metadata."
                    ):
                        violations.append(
                            f"{mod_name}:{node.lineno} 内核禁止导入 importlib.metadata"
                        )
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if mod == "importlib.metadata" or mod.startswith("importlib.metadata."):
                    violations.append(f"{mod_name}:{node.lineno} 内核禁止导入 importlib.metadata")
                if any(alias.name == "spec_from_file_location" for alias in node.names):
                    violations.append(
                        f"{mod_name}:{node.lineno} 内核禁止使用 spec_from_file_location"
                    )
            elif isinstance(node, ast.Attribute):
                if node.attr == "spec_from_file_location":
                    violations.append(
                        f"{mod_name}:{node.lineno} 内核禁止使用 spec_from_file_location"
                    )
                elif (
                    node.attr == "metadata"
                    and isinstance(node.value, ast.Name)
                    and node.value.id == "importlib"
                ):
                    violations.append(f"{mod_name}:{node.lineno} 内核禁止访问 importlib.metadata")
                elif (
                    node.attr == "executable"
                    and isinstance(node.value, ast.Name)
                    and node.value.id == "sys"
                    and not _is_os_path_dirname_call(parents.get(node, ast.AST()))
                ):
                    violations.append(f"{mod_name}:{node.lineno} 内核禁止直接使用 sys.executable")

    assert not violations, "\n".join(violations)

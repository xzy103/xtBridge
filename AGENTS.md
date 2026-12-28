# AGENTS.md

## 基本约束

- 大 QMT 内的 Python 使用 3.12 版本编码
- 修改代码和功能不考虑前向兼容，不保留旧逻辑
- 编写 MarkDown 文档要简洁清晰，不使用 `---` 分割线
- 代码、测试与文档的命名和注释中不残留开发过程信息（如 P0/P1、Phase 1/2/3、DESIGN.md 等），统一按功能语义命名

## 代码质量规范

- 优先使用卫语句早返回、表驱动映射与职责单一的辅助函数拍平深层嵌套
- 充分利用 Python 3.12 现代语法，如 `type` 类型别名、PEP 695 泛型、`match/case`、`X | None`、`TypedDict`、`contextlib.closing`/`suppress` 等
- 变更完成后确保 `uv run ruff format --check .`、`uv run ruff check .`、`uv run ty check`、`uv run complexipy` 与 `uv run pytest -n auto --maxprocesses=8` 全部通过

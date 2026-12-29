---
title: 本地开发与联调
description: xtBridge 仓库开发环境搭建、静态检查、自动化测试、大 QMT 本地联调与架构约束。
---

## 环境准备

项目使用 `uv` 管理 Python 3.12 虚拟环境与依赖：

```bash frame="terminal"
uv sync
# 如需使用国内镜像
# uv sync --default-index https://pypi.tuna.tsinghua.edu.cn/simple
```

## 静态检查与自动化测试

提交变更前需确保以下命令全部通过：

```bash frame="terminal"
uv run ruff format --check .
uv run ruff check .
uv run ty check
uv run complexipy
uv run pytest -n auto --maxprocesses=8
```

:::note[免 QMT 全量测试]
`tests/mock_kernel.py` 在本地单线程仿真宿主上驱动真实的 `xtbridge.kernel`，无需真实大 QMT 客户端即可完成全部单元测试与端到端回归测试。
:::

## 大 QMT 本地联调

1. 在大 QMT 所在的 Windows 主机上，用大 QMT 内置的 Python 3.12 以可编辑模式安装本地仓库：

   ```powershell
   <大QMT安装目录>\bin.x64\python312\python.exe -m pip install --no-deps -e <本地仓库路径>
   # 示例
   C:\QMT\中航证券QMT实盘-交易端\bin.x64\python312\python.exe -m pip install --no-deps -e C:\workspace\xtBridge
   ```

2. 运行 `uv run xtbridge bootstrap` 获取内核引导脚本并粘贴到大 QMT，填入 `ACCOUNT_IDS`，并将 `XTBRIDGE_VERSION` 设为当前本地版本号（如 `"0.2.1"`，跳过 PyPI 拉取）后启动。若同一大 QMT 内运行多个实例，修改源码后需先停止全部实例再重启大 QMT。
3. 验证链路：
   - 在策略侧执行 `uv run xtbridge doctor` 检查版本一致性、安全配置与账号 `ready` 状态。
   - 实盘联调时先将引导脚本设为 `READ_ONLY = True` 验证查询与回调，再切回 `False` 进行盘中小单验证，并检查 `userdata\logs\xtbridge_YYYYMMDD.log` 审计日志。
   - 日志目录：`<大QMT安装目录>\bin.x64\userdata\logs`。

## 打包构建

```bash
uv build
```

检查 `dist/` 中生成的 `.whl` 与 `.tar.gz`，确保仅包含 `xtbridge/`、`py.typed`、`LICENSE` 等发布文件，不含 `scripts/`、`xtquant/`、前端依赖或任何账号/令牌配置。

## 核心开发约束

- **内核零第三方依赖**：`src/xtbridge/kernel/`、包根与交易链路保持纯 Python 3.12 标准库；客户端 `xtdata` 按平台在 `pyproject.toml` 中声明 `xtquant`（Windows）或 `pandas`/`numpy`（非 Windows），`codec.py` 顶层零依赖并按需懒加载。
- **内核零读本地文件**：大 QMT 沙箱内禁止读取任意本地文件（含 `importlib.metadata`、`spec_from_file_location` 等），审计日志仅以追加模式写入 `userdata/logs/`。
- **子进程解析规范**：大 QMT 进程内 `sys.executable` 指向 `XtItClient.exe`，子进程调用须解析同目录下的 `python312/python.exe`。
- **编码规范**：源码统一 UTF-8；`src/xtbridge/_bootstrap.py` 内嵌的引导脚本模板保留 `#coding:gbk`，且全部字符须可无损编码为 GBK。
- **敏感信息隔离**：账号、Token、白名单 IP 仅存在于引导脚本或环境变量，严禁硬编码进包内。

## 本地预览文档站

文档站基于 [Astro Starlight](https://github.com/withastro/starlight)，位于 `docs/` 目录，使用 `pnpm` 管理：

```bash frame="terminal"
pnpm --dir docs install
pnpm --dir docs dev      # 本地热重载预览
pnpm --dir docs build    # 静态产物构建验证
```

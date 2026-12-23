# 开发指南

## 环境准备

本项目使用 `uv` 管理虚拟环境与依赖：

```bash
uv sync
# uv sync --default-index https://mirrors.aliyun.com/pypi/simple/
```

## 静态检查与自动化测试

```bash
uv run ruff check src tests
uv run ruff format --check src tests
uv run ty check src tests
uv run pytest -v
```

> `tests/mock_kernel.py` 在本地单线程仿真宿主上驱动真实的 `xtbridge.kernel`，无需大 QMT 环境即可完成全部单元测试与端到端回归测试。

## 大 QMT 本地联调

1. 在大 QMT 所在的 Windows 中，使用终端安装开发包

   ```powershell
   <大QMT安装目录>\bin.x64\python312\python.exe -m pip install --no-deps -e <本地仓库路径>
   # 示例
   C:\QMT\中航证券QMT实盘-交易端\bin.x64\python.exe -m pip install --no-deps -e C:\workspace\xtBridge
   ```

2. 执行 `uv run xtbridge bootstrap`（或在 Python 中调用 `xtbridge.print_bootstrap()`）获取内核引导脚本，粘贴到大 QMT 策略编辑器中，填入 `ACCOUNT_ID`，并将 `XTBRIDGE_VERSION` 设为当前本地版本号（如 `"0.1.0"`，跳过 PyPI 拉取）后启动。若同一大 QMT 进程内同时运行多个 xtBridge 实例，修改本地源码后需先停止全部实例再重启，以触发模块热重载。
3. 验证服务与链路：
   - 先请求 `GET http://<大QMT主机IP>:<端口>/v1/ping`（配置了 Token 时附带 `X-Bridge-Token` 请求头），确认返回版本号、`capabilities` 与 `ready` 状态。
   - 在策略环境通过 `xtbridge.connect(ip=..., trade_port=..., data_port=..., token=...)` 发起账户查询、行情拉取或盘中小单报撤单联调，同时查看大 QMT `userdata/logs/xtbridge_YYYYMMDD.log` 审计日志。

## 构建与发布检查

```bash
uv build
```

检查 `dist/` 中生成的 `.whl` 与 `.tar.gz`，确保仅包含 `xtbridge/`、`py.typed`、`LICENSE` 等发布文件，不含 `scripts/`、`xtquant/` 或任何账号/Token 配置。

## 开发约束

- 大 QMT 内核（`src/xtbridge/kernel/`）、包根与交易链路保持零第三方依赖，目标语法兼容 Python 3.12；客户端 `xtdata` 按平台在 `pyproject.toml` 中声明 `xtquant`（Windows）或 `pandas`/`numpy`（非 Windows），`codec.py` 顶层零依赖并按需懒加载。
- 内核禁止读取任何本地文件（含 `importlib.metadata`、`spec_from_file_location` 等），审计日志仅以追加模式写入 `userdata/logs/`。
- 子进程调用禁止直接使用 `sys.executable`（在大 QMT 中指向 `XtItClient.exe`），需解析同目录下的 `python312/python.exe`。
- 包内源码统一 UTF-8；内核引导脚本模板内嵌于 `src/xtbridge/_bootstrap.py`，内容保留 `#coding:gbk` 且全部字符须可无损编码为 GBK。
- 账号、Token、白名单 IP 等敏感配置仅留在引导壳或环境变量中，严禁硬编码进包内。

## 未开发的扩展/高级功能

这部分功能用户可借助AI自行开发实现，这里仅做提示与参考：

1. 多账号：内核支持 `ACCOUNT_IDS` 列表并批量 `set_account()`；SSE 支持 `?account_id=...` 过滤。
2. 两融/信用账户（`CREDIT`）：扩展 `opType` 与 `query_credit_detail` / `query_stk_compacts` 等查询。
3. 期货/期权账户（`FUTURE` / `STOCK_OPTION`）：扩展开平今昨 `opType`、`direction` / `offset_flag` 映射与期货持仓统计。
4. 其它非常用功能：银证转账（bank_transfer_* / query_bank_*）、新股申购查询（query_new_purchase_limit / query_ipo_data）、智能算法单（\*\_smart_algo\*）、约券（smt_\*）
5. 增值能力：内核侧轻量风控开关（单笔金额上限、单日下单次数上限、全局紧急撤单/暂停下单接口）。
6. 热重载大 QMT 代码：通过 `exec(compile(...))` 可实现对大 QMT 代码的热重载。

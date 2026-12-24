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

2. 执行 `uv run xtbridge bootstrap`（或在 Python 中调用 `xtbridge.print_bootstrap()`）获取内核引导脚本，粘贴到大 QMT 策略编辑器中，填入 `ACCOUNT_IDS`（支持单账号或多账号列表），并将 `XTBRIDGE_VERSION` 设为当前本地版本号（如 `"0.1.1"`，跳过 PyPI 拉取）后启动。若同一大 QMT 进程内同时运行多个 xtBridge 实例，修改本地源码后需先停止全部实例再重启，以触发模块热重载。
3. 验证服务与链路：
   - 在策略环境执行 `uv run xtbridge doctor`（或请求 `GET /v1/ping` / `GET /v1/health`），确认版本一致性、安全配置、账号恢复 `ready` 状态与运行指标。
   - 无需真实大 QMT 时，可直接执行 `uv run xtbridge dry-run --port 18766 --account 8880001 --auto-fill` 或在脚本中调用 `xtbridge.dry_run()` 进行离线仿真联调。
   - 实盘联调阶段可先将引导脚本中 `READ_ONLY = True` 验证查询与回调，再关闭只读或配置轻量风控限额进行盘中小单报撤单联调，同时查看大 QMT `userdata/logs/xtbridge_YYYYMMDD.log` 审计日志。

## 构建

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

## 离线仿真模式（dry-run）

xtBridge 内置离线仿真模式（`dry-run`），无需安装或连接真实大 QMT 客户端、不触碰真实资金，直接在本地后台驱动 `xtbridge.kernel` 运行，适合：

- 在 Linux / macOS 或无 QMT 环境下开发、联调原有 miniQMT 策略
- 在自动化测试或 Jupyter 中验证策略逻辑、资金持仓变化与委托回调顺序
- 演练大 QMT 重启断线重连、拒单处理、部分成交撤单与跨日切换等异常场景
- 为跨语言客户端提供可本地复现的 `/v1/*` HTTP/SSE 调试服务

### Python 内嵌用法

```python
import xtbridge
from xtbridge import xxx

# 方式一：上下文用法（推荐）
with xtbridge.dry_run(account_id="8880001", cash=1_000_000, auto_fill=True) as env:
    ...  # 直接跑原有 miniQMT 策略

# 方式二：单行启动用法
xtbridge.dry_run(account_id="8880001", auto_fill=True)
...  # 直接跑原有 miniQMT 策略
```

### 命令行独立运行

如需在独立进程中启动仿真网关，可直接运行：

```bash
# 启动默认端口 18766、账号 8880001、自动成交的仿真网关
xtbridge dry-run --port 18766 --account 8880001 --auto-fill

# 多账号 + 自定义资金 + 风控示例
xtbridge dry-run --port 18766 --account 8880001 --account 8880002 --cash 500000 --max-order-value 50000 --auto-fill
```

运行期间可使用 `xtbridge doctor --port 18766` 检查仿真内核健康状态，按 `Ctrl+C` 停止服务。

### 参数说明

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `account_id` | `"8880001"` | 模拟资金账号，支持单账号字符串或多账号列表如 `["8880001", "8880002"]` |
| `cash` | `1_000_000.0` | 初始可用资金，可传统一数值或按账号字典 `{"8880001": 500_000}` |
| `positions` | `None` | 初始持仓列表，如 `[{"stock_code": "600000.SH", "volume": 1000, "avg_price": 10.0}]` |
| `prices` | `None` | 自定义标的参考价字典，如 `{"600000.SH": 12.5}`，未指定默认 `10.0` |
| `auto_fill` | `False` | `True` 时报单自动按委托价/参考价全部成交；`False` 时保持已报状态待撤单 |
| `t_plus_one` | `False` | 是否启用 T+1 卖出限制 |
| `commission_rate` | `0.0003` | 仿真佣金费率 |
| `read_only` | `False` | 与 [内核参数](../README.md#31-大-qmt-内核引导代码配置) 一致 |
| `<风控参数>` | `0` | 与 [内核参数](../README.md#31-大-qmt-内核引导代码配置) 一致 |

## 未开发的扩展 / 高级功能

这部分功能用户可借助 AI 自行开发实现，这里仅做提示与参考：

1. Windows Named Pipe 传输层：部分券商大 QMT 沙箱若在进程内禁止监听 TCP 端口，可参考基于 `ctypes` 调用 `kernel32.dll` 的 Windows 命名管道方案（`CreateNamedPipeW` / `CreateFileW`）增加可选本地 IPC 传输层，再由本机轻量转发进程对外复用现有 `/v1/*` HTTP/SSE 协议（详见 [protocol.md](protocol.md)）。
2. 两融/信用账户（`CREDIT`）：扩展 `opType` 与 `query_credit_detail` / `query_stk_compacts` 等查询。
3. 期货/期权账户（`FUTURE` / `STOCK_OPTION`）：扩展开平今昨 `opType`、`direction` / `offset_flag` 映射与期货持仓统计。
4. 其它非常用功能：银证转账（`bank_transfer_*` / `query_bank_*`）、新股申购查询（`query_new_purchase_limit` / `query_ipo_data`）、智能算法单（`*_smart_algo*`）、约券（`smt_*`）。
5. 热重载大 QMT 代码：通过 `exec(compile(...))` 可实现对大 QMT 代码的热重载。

# xtBridge

**核心能力**

- **miniQMT 兼容适配层**：使原有的 miniQMT 脚本仅需修改极少量代码，即可通过大 QMT 执行股票交易与跨平台获取行情。
- **大 QMT 原生开发**：在外部编辑器（如 VS Code、PyCharm）中按大 QMT 原生写法编写 `ContextInfo` 策略，直接运行脚本即可热重载到大 QMT 执行、拉取历史回测并支持零依赖远程调试。

## 重要提示（必读）

- **项目作者未对所有功能在所有可能的环境/情境下做实盘测试，使用该项目的风险及造成的任何损失需自行承担。**
- miniQMT 兼容模式只适用股票账户，暂不包括：两融/信用账户、期货/期权账户、银证转账、新股申购查询、智能算法单、约券。
- 不同券商的 QMT 权限不同，功能也可能随版本更新发生变化，本项目开发使用的是中航证券 QMT。
- 本项目仅供学习，使用时须遵守法律法规。

## 01 快速开始

### 1.1 安装

在需要运行策略代码的外部 Python 环境中安装：

```bash
pip install xtbridge
```

获取大 QMT 内核引导代码（[配置项说明](#31-大-qmt-内核引导代码配置)）：

```bash
# 方式一：在命令行执行
xtbridge bootstrap
# 方式二：在 Python 中执行
import xtbridge
xtbridge.print_bootstrap()
```

复制输出的内核引导代码，粘贴到大 QMT（Python 3.12）新建的空白策略中，填写资金账号 `ACCOUNT_IDS`，保存后在实盘页启动并设置为随软件自启。若在同一大 QMT 内并行多个内核实例，需配置不同的 `PORT` 参数避免端口冲突。

### 1.2 miniQMT 桥接模式

修改原 miniQMT 代码（[跨主机配置](#32-miniqmt-适配器连接配置)）：

```python
# 将原 miniQMT 代码中的 xtquant 替换为 xtbridge，其余业务代码不变
from xtbridge import xxx
```

### 1.3 大 QMT 原生热重载模式

- 在 VS Code 等外部编辑器编写标准大 QMT 策略，在脚本顶部加两行即可直接运行推送：

```python
from xtbridge import native
native.run(ip="127.0.0.1", port=18768)

# 正常编写大 QMT 原生代码
def init(ContextInfo):
    ...
```

直接运行该脚本即可，会推送到大 QMT 实时执行、监听保存自动热重载并在终端输出大 QMT 实时日志。更多用法见 [05 Native 模式](#05-native-模式大-qmt-原生代码热重载回测与远程调试)。

## 02 相关概念

- **miniQMT**：启动 QMT 客户端时勾选极简模式，运行的就是 miniQMT，miniQMT 的代码在软件之外运行，自由度较高。
- **大 QMT**：启动 QMT 客户端时不勾选极简模式，运行的就是大 QMT，大 QMT 的代码只能在软件内运行，且与 miniQMT 代码不互通。
- **xtquant**：miniQMT 所使用的库，只能在 Windows 环境运行，包含两部分：
  - 用于账户交易的 `xttrader`，必须依赖 miniQMT 服务才能使用
  - 获取行情数据的 `xtdata`，在大 QMT 和 miniQMT 模式下均能使用
- **内核**：粘贴到大 QMT 作为策略运行的统一引导脚本（及其挂载的运行时），对外提供 HTTP/SSE 服务，同一大 QMT 内多实例需填写不同的 `PORT`。
- **适配器**：连接 miniQMT 代码与大 QMT 内核，将原始 miniQMT 代码翻译为大 QMT 指令交由内核执行，不局限于 Windows 环境。
- **miniQMT 模式**：将 `xtquant` 修改为 `xtbridge`后，实现大 QMT 执行 miniQMT 代码。
- **Native 模式**：独立于 miniQMT 适配层的原生大 QMT 开发模式。在外部编辑器直接编写并运行标准大 QMT 策略（`ContextInfo`），支持实盘热重载、历史回测 Pull 拉取与远程断点调试，零 RPC 交易延迟并保留大 QMT 全部原生能力。

## 03 配置项

### 3.1 大 QMT 内核引导代码配置

大 QMT 内核引导代码通过执行 `xtbridge bootstrap` 或 `xtbridge.print_bootstrap()` 获取，其顶部配置区：

- `ACCOUNT_IDS`：股票资金账号列表，支持单账号或多账号（纯行情或 Native 热重载内核可留空 `[]`）
- `XTBRIDGE_VERSION`：配置为 `""` 或 `"latest"` 则每次启动策略拉取最新版内核；也可指定版本如 `"0.1.2"`
- `PORT`：内核服务监听端口（默认 `18766`）；同一大 QMT 内同时运行多个内核实例时不能相同
- `API_TOKEN`：默认留空不做鉴权，跨机访问强烈建议设为强随机令牌
- `ALLOWED_IPS`：允许连接的 IP 白名单；默认 `[]` 表示仅本机可连（等价 `["127.0.0.1"]`），配置 `["0.0.0.0"]` 表示不限制来源 IP
- `READ_ONLY`：只读模式，默认 `False`；设为 `True` 时仅允许查询，禁止报单与撤单（Native 模式也适用）
- 轻量风控闸门（默认 `0` 表示不限制，仅作用于 miniQMT 交易模式）：
  - `MAX_ORDER_VALUE`：单笔下单金额上限（元）
  - `MAX_ORDER_VOLUME`：单笔下单股数上限
  - `MAX_ORDERS_PER_MINUTE`：每分钟下单次数上限
  - `MAX_ORDERS_PER_DAY`：当日下单总次数上限

修改配置后**需要重启**大 QMT 客户端才能确保生效，不同模式的配置方式见 [常见运行方式](#04-常见运行方式)。

### 3.2 miniQMT 适配器连接配置

miniQMT 统一通过 `xtbridge.connect()` 配置与大 QMT 的连接，参数优先级：显式传参 > 环境变量 > 默认值。

```python
from xtbridge import xxx
import xtbridge

xtbridge.connect(ip="127.0.0.1", trade_port=18766, data_port=18767, token="xxx")
```

> 如果 miniQMT 代码与大 QMT 在同一台主机运行且使用默认参数，可以省略 `xtbridge.connect()`。
> 代码中原有的 `XtQuantTrader()` / `xtdata.connect()` / `xtdata.reconnect()` 无需修改，不会生效。

| 参数 | 对应环境变量 | 默认值 | 含义与说明 |
| --- | --- | --- | --- |
| `ip` | `XTBRIDGE_IP` | `"127.0.0.1"` | 大 QMT 所在主机 IP |
| `trade_port` | `XTBRIDGE_TRADE_PORT` | `18766` | 大 QMT 交易内核端口 |
| `data_port` | `XTBRIDGE_DATA_PORT` | `None` | 行情端口（见下方规则） |
| `token` | `XTBRIDGE_TOKEN` | `""` | 大 QMT 中设置的鉴权令牌 |

关于 `data_port` 默认值 `None`：
- Windows 环境：自动走大 QMT 本地原生行情端口 `58610`
- Linux / macOS 单内核：复用 `trade_port`
- Linux / macOS 双内核：显式指定独立行情内核的 `PORT`（与 `trade_port` 不同）

## 04 常见运行方式

根据 `大 QMT`（简称 QMT）与 `miniQMT 代码运行环境`（简称 miniQMT）所在的位置，分为以下情况：

### 4.1 同机运行（推荐）

- 描述：QMT 和 miniQMT 都运行在同一台 Windows 主机
- [大 QMT 内核配置](#31-大-qmt-内核引导代码配置)：填写 `ACCOUNT_IDS`，其余保持默认或按需配置 `API_TOKEN`
- [miniQMT 配置](#32-miniqmt-适配器连接配置)：不写或空参 `xtbridge.connect()`

### 4.2 跨机运行（Windows）

- 描述：QMT 和 miniQMT 运行在不同的 Windows 主机
- 大 QMT 内核配置：
  - `ALLOWED_IPS`：填 `["0.0.0.0"]` 或 miniQMT 所在主机 IP
  - `API_TOKEN`：推荐配置强随机令牌
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", token="<your-token>")`

### 4.3 跨机运行（非 Windows + 双内核）

如果 miniQMT 中用到了 `xtdata`，建议使用双内核：将[内核引导代码](#01-快速开始)分别粘贴到两个大 QMT 策略中，分别承接交易和行情，避免批量拉取行情影响下单延迟。

- 交易内核配置：同 [跨机运行（Windows）](#42-跨机运行windows)，如 `PORT = 18766`
- 数据内核配置：设置与交易内核不同的 `PORT`
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", data_port=<数据内核中的PORT>, token="<your-token>")`

### 4.4 跨机运行（非 Windows + 单内核）

- 描述：QMT 运行在 Windows 主机，miniQMT 运行在 Linux / macOS，QMT 中只启动一个内核
- 大 QMT 内核配置：同 [跨机运行（Windows）](#42-跨机运行windows)
- miniQMT 配置：同 [跨机运行（Windows）](#42-跨机运行windows)

## 05 Native 模式

如果你编写的是**大 QMT 原生策略**（使用 `ContextInfo`、`init`、`handlebar`、`passorder` 等），但希望在 VS Code / PyCharm 中获得现代化编辑、保存即热重载、历史回测与断点调试体验，只需在策略脚本顶部调用 `native.run(...)` 即可。

### 5.1 实盘 / 模拟盘热重载（Push 模式）

1. 在大 QMT 新建空白策略，粘贴 `xtbridge bootstrap` 输出的统一内核引导代码，设置不冲突的端口（如 `PORT = 18768`）后在实盘页启动。
2. 在外部编辑器编写策略脚本并直接运行（`python strategy.py` 或 IDE 一键运行）：

```python
from xtbridge import native
# 可选导入：仅用于 IDE 类型补全与消除红线，不写或省略类型注解也能 100% 正常执行
from xtbridge.native import ContextInfo, passorder

# 直接运行本脚本即读取自身并推送到大 QMT 执行；被推送到大 QMT 内执行时本行自动跳过
native.run(port=18768)


def init(ContextInfo: ContextInfo) -> None:
    ContextInfo.account_id = "8880001"
    ContextInfo.set_account(ContextInfo.account_id)
    ContextInfo.stock = "000001.SZ"
    ContextInfo.counter = 0
    print("初始化完成:", ContextInfo.get_stock_name(ContextInfo.stock))


def on_reload(ContextInfo: ContextInfo) -> None:
    # 可选钩子：保存热替换代码时触发，刷新参数同时保留 ContextInfo 已有运行状态
    print("代码已热更新，当前计数:", ContextInfo.counter)


def handlebar(ContextInfo: ContextInfo) -> None:
    ContextInfo.counter += 1
    tick = ContextInfo.get_full_tick([ContextInfo.stock])
    print(f"bar={ContextInfo.barpos} count={ContextInfo.counter} tick={tick}")
```

常见用法速览：

- **默认持续热重载（`watch=True`）**：首次运行推送并执行 `init`，后续每次保存文件自动热替换函数（保留 `ContextInfo` 运行状态），终端实时输出大 QMT `print()` 与可直接点击跳转的本地路径异常堆栈，且检测到大 QMT 重启后自动重新推送。
- **单次推送即退出**：`native.run(port=18768, watch=False)`
- **每次保存重跑 `init`**：`native.run(port=18768, reinit=True)`
- **多文件项目策略**：`native.run(port=18768, project_dir=True)` 自动打包当前脚本所在目录（或传相对/绝对目录路径如 `project_dir="./my_strategy"`），通过纯内存模块钩子加载，支持子包与相对导入，完全绕过大 QMT 禁读本地文件限制，且多端口同名模块彼此隔离。
- **跨机推送**：`native.run(ip="192.168.1.50", port=18768, token="your-token")`（也支持环境变量 `XTBRIDGE_IP` / `XTBRIDGE_NATIVE_PORT` / `XTBRIDGE_TOKEN`）。

### 5.2 历史回测（Pull 模式）

模型研究（历史回测）点击“回测”后会在极短时间内连续跑完 `init` 与全量历史 `handlebar`，采用反向 **Pull-on-Start** 拉取机制无缝打通外部编辑器：

1. 在大 QMT 模型研究（回测）策略中粘贴同一份 `xtbridge bootstrap` 引导代码，设置 `PORT = 18769`（也可直接调用 `xtbridge.kernel.mount_pull(globals(), url="http://127.0.0.1:18769")`）。当大 QMT 以回测模式（`do_back_test=True`）运行时，内核会自动切换为 Pull 模式。
2. 在外部编辑器策略顶部设为 `backtest=True` 并运行脚本：

```python
from xtbridge import native

native.run(port=18769, backtest=True)  # 多文件项目可加 project_dir=True


def init(ContextInfo):
    ContextInfo.stock = "000001.SZ"


def handlebar(ContextInfo):
    print("backtest bar:", ContextInfo.barpos)
```

3. 保持外部脚本运行，在大 QMT 中修改完代码直接点击“回测”：大 QMT `init()` 会即时拉取最新源码在内存中编译执行，并按批次将 `print()`、变量快照与回测汇总实时回传到外部终端。原理细节见 [回测 Pull 模式文档](docs/native-backtest-pull.md)。

### 5.3 远程调试与非阻塞探针

所有调试开关均位于调用侧（内核无需额外配置），支持三种由轻到重的手段：

1. **非阻塞变量快照（实盘与回测均安全可用）**：

```python
def handlebar(ContextInfo):
    price = 10.5
    signal = "BUY"
    native.snapshot(locals(), "check_signal")  # 不阻塞主线程，实时推送变量摘要到外部终端
```

2. **零依赖远程 PDB 命令行调试**（支持标准 `breakpoint()` 与预设行号断点）：

```python
native.run(port=18768, debug="pdb", breakpoints=[15])  # 也可用环境变量 XTBRIDGE_NATIVE_DEBUG=pdb
```

命中断点后直接在外部终端使用标准 `n` / `s` / `c` / `p` / `bt` / `l` 交互排查（源码列表直接命中内存 `linecache`，零读盘报错）。

3. **VS Code 原生红点调试（轻量 DAP Server）**：

```python
native.run(port=18768, debug="dap", debug_port=5678)
```

运行后终端会输出可直接粘贴进 `.vscode/launch.json` 的 Attach 配置，点击 Attach 后即可在 VS Code 源码行直接打红点、单步（F10/F11）、查看调用栈/局部变量并在调试控制台安全求值 `ContextInfo` 方法（路径零映射，无需 `pathMappings`）。

> **防卡死护栏**：调试通信运行在独立 TCP Socket 上，默认断点驻留超时 `60s` 无交互自动恢复执行（可通过 `debug_timeout` 调整），调试连接断开时自动清理断点并恢复，防止大 QMT 主线程长时间挂起。架构细节见 [远程调试方案文档](docs/native-debug-design.md)。

### 5.4 `native.run()` 参数一览与运行时保障

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `ip` / `port` / `token` | `127.0.0.1` / `18768`（回测 `18769`） / `""` | 连接配置（支持 `XTBRIDGE_IP` / `XTBRIDGE_NATIVE_PORT` / `XTBRIDGE_TOKEN`） |
| `watch` | `True` | `True` 保存即自动热重载并输出实时日志；`False` 单次推送后退出 |
| `reinit` | `False` | `True` 每次热重载重跑 `init`；`False` 首次跑 `init`，后续热替换并触发 `on_reload` |
| `project_dir` | `None` | 多文件项目支持：`True` 打包当前脚本所在目录，或传入指定目录路径 |
| `backtest` | `False` | `True` 启动本地回测 Pull 服务，供大 QMT 模型研究拉取执行 |
| `debug` | `None` | 远程调试开关：`True`/`"pdb"` 启动远程 PDB，`"dap"` 启动 VS Code DAP（默认读 `XTBRIDGE_NATIVE_DEBUG`） |
| `debug_port` | `0` | 调试监听端口（DAP 默认 `5678`，PDB 默认随机端口） |
| `debug_timeout` | `60.0` | 断点无交互自动恢复超时秒数 |
| `breakpoints` | `None` | 初始断点列表，支持当前文件行号如 `[15, 28]` 或 `"utils.py:10"` |
| `logs` | `True` | 是否流式输出大 QMT 实时日志 |
| `reset_on_exit` | `False` | 退出监听时是否卸载大 QMT 中当前运行的策略 |

运行时保障机制：
- **原子热切换与失败回滚**：推送前先全量语法预检并在全新模块空间编译，任意错误均保留旧版本继续运行。
- **状态保留与 `__deepcopy__` 避坑**：通过轻量代理壳透传 `ContextInfo`，不向真实 `ContextInfo.__dict__` 挂入 bound method，避免大 QMT 内部 `copy.deepcopy(ContextInfo)` 递归报错。
- **定时器安全托管**：为 `run_time` 挂载永久 Trampoline 转发桩并按签名幂等去重（防止大 QMT 缓存旧函数引用与重复叠加定时器）；对 `schedule_run` 自动追踪并在 `reinit` / `reset` 时调用 `cancel_schedule_run` 清理。
- **异常隔离与连续报错熔断**：高频回调连续异常达到阈值（默认 50 次）自动熔断暂停回调，修复代码重新热重载后自动恢复。

## 06 同类项目对比

对比日期 2026-12-25，详情见：[对比详情文档](./docs/project-comparison.md)。

| 对比项 | **xtBridge** | [quant-qmt-proxy](https://github.com/liqimore/quant-qmt-proxy) | [cfquant](https://github.com/95ge/cfquant) | [Xorcerer/qmt](https://github.com/Xorcerer/qmt) |
| --- | :---: | :---: | :---: | :---: |
| 上手难度 | **很低** | 中 | 中 | 高 |
| 改造难度 | **低** | 中低 | 高 | 中 |
| 开源协议 | **MIT** | **MIT** | **MIT** | （无） |
| miniQMT 代码兼容度 | **极高** | 不兼容 | 中高 | 不兼容 |
| 跨平台支持 | **原生支持** | **支持** | 部分支持 | 不直接支持 |
| 性能与稳定性 | **高** | 中高 | **高** | 中低 |
| 大 QMT 代码热重载 | ✅ | ❌ | ❌ | ❌ |
| 股票买卖（市/限价） | ✅ | ✅ | ✅ | ⚠️ |
| 异步下单 | ✅ | ❌ | ✅ | ❌ |
| 撤单 | ✅ | ✅ | ✅ | ❌ |
| 查询账户信息 | ✅ | ✅ | ✅ | ✅ |
| 成交与委托实时推送 | ✅ | ⚠️ | ✅ | ❌ |
| 多股票账号同时交易 | ✅ | ⚠️ | ✅ | ❌ |
| 批量下单 / 篮子单 | ❌ | ❌ | ✅ | ❌ |
| 算法拆单 | ❌ | ❌ | ✅ | ❌ |
| 条件单 | ❌ | ❌ | ✅ | ❌ |
| 两融 / 信用交易 | ⚠️ | ❌ | ⚠️ | ❌ |
| 期货 / 期权交易 | ⚠️ | ❌ | ⚠️ | ⚠️ |
| 新股申购 / 银证转账 | ⚠️ | ❌ | ⚠️ | ❌ |
| 防误操作保护 | ✅ | ⚠️ | ⚠️ | ⚠️ |
| 防网络超时重复下单 | ✅ | ❌ | ⚠️ | ⚠️ |
| 实时五档快照行情 | ✅ | ✅ | ✅ | ⚠️ |
| 实时行情推送 | ✅ | ✅ | ✅ | ✅ |
| 历史 K 线与分笔数据 | ✅ | ✅ | ✅ | ⚠️ |
| 下载历史行情 / 基础数据 | ✅ | ❌ | ⚠️ | ❌ |
| 财务报表数据查询 | ✅ | ⚠️ | ⚠️ | ❌ |
| 板块成分股 / 合约信息 | ✅ | ⚠️ | ✅ | ✅ |
| 交易日历与节假日 | ✅ | ⚠️ | ⚠️ | ✅ |
| L2 逐笔行情 | ⚠️ | ⚠️ | ⚠️ | ❌ |
| 离线模拟试跑 | ✅ | ✅ | ❌ | ❌ |
| 跨语言调用 | ✅ | ✅ | ✅ | ⚠️ |
| 连通性与健康体检 | ✅ | ✅ | ✅ | ✅ |

**什么情况适合选本项目**

- 已有成熟 miniQMT 代码，想无痛迁移到大 QMT
- 编写原生大 QMT（`ContextInfo`）策略，希望在 VS Code 中获得自动补全、多文件热重载、历史回测联动与断点调试
- 想将策略运行在 Linux / macOS 上，且希望尽可能接近原生运行性能
- 想基于 AI 二次开发、增加功能，希望代码轻量干净、无侵入

## 07 项目开发指南

- **执行流**
  - 原生 xtquant 模式：miniQMT 代码 -> miniQMT 客户端
  - miniQMT 适配模式：miniQMT 代码 -> xtbridge 适配器 -> 大 QMT 内核 -> 大 QMT 交易代码
  - Native 实盘热重载模式：外部编辑器策略脚本-> 大 QMT 内核进程内原生执行
  - Native 历史回测模式：大 QMT 模型研究 -> 拉取外部策略脚本本地服务 -> 内存编译执行与日志批量回传
- **日志目录**：`<大QMT所在目录>\bin.x64\userdata\logs`

- [架构设计文档](docs/arch-design.md)
- [开发指南](docs/development-guide.md)：未实现的扩展功能、`dry-run` 仿真调试、诊断工具及本地开发流程。
- [HTTP/SSE 协议](docs/protocol.md)：可供其它语言（Go、Rust、Node.js 等）实现客户端或工具集成。
- [同类项目对比详情](docs/project-comparison.md)：与常见 QMT 桥接开源项目的属性、功能对比与选择建议。

## 参考资料

- [miniQMT 文档](https://dict.thinktrader.net/nativeApi/xttrader.html)
- [大 QMT 文档](https://dict.thinktrader.net/innerApi/start_now.html)

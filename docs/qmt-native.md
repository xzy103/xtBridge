## 05 Native 模式

如果你编写的是**大 QMT 原生策略**（使用 `ContextInfo`、`init`、`handlebar`、`passorder` 等），但希望在 VS Code / PyCharm 中获得现代化编辑、保存即热重载、历史回测与断点调试体验，只需在策略脚本顶部调用 `native.run(...)` 即可。

### 5.1 实盘 / 模拟盘热重载（Push 模式）

1. 在大 QMT 新建空白策略，粘贴 `xtbridge bootstrap` 输出的统一内核引导代码，保持默认端口 `PORT = 18766`（同一大 QMT 并行多个内核时设置不冲突的端口）后在实盘页启动。
2. 在外部编辑器编写策略脚本并直接运行（`python strategy.py` 或 IDE 一键运行），无论是否写 `#coding:gbk`、文件为 UTF-8 或 GBK 编码均会自动处理执行：

```python
from xtbridge import native

# 可选导入：仅用于 IDE 类型补全与消除红线，不写或省略类型注解也能 100% 正常执行
from xtbridge.native import ContextInfo, passorder

# 脚本与大 QMT 同机且使用默认端口 18766 时可空参调用；被推送到大 QMT 内执行时本行自动跳过
native.run()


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
- **单次推送即退出**：`native.run(watch=False)`
- **每次保存重跑 `init`**：`native.run(reinit=True)`
- **多文件项目策略**：`native.run(project_dir=True)` 自动打包当前脚本所在目录（或传相对/绝对目录路径如 `project_dir="./my_strategy"`），通过纯内存模块钩子加载，支持子包与相对导入，完全绕过大 QMT 禁读本地文件限制，且多端口同名模块彼此隔离。
- **指定端口 / 跨机推送**：并行多个内核时传入对应 `port`（如 `native.run(port=18768)`）；跨机访问使用 `native.run(ip="192.168.1.50", token="your-token")`（也支持环境变量 `XTBRIDGE_IP` / `XTBRIDGE_NATIVE_PORT` / `XTBRIDGE_TOKEN`）。

### 5.2 历史回测（Pull 模式）

模型研究（历史回测）点击“回测”后会在极短时间内连续跑完 `init` 与全量历史 `handlebar`，采用反向 **Pull-on-Start** 拉取机制无缝打通外部编辑器：

1. 在大 QMT 模型研究（回测）策略中粘贴同一份 `xtbridge bootstrap` 引导代码，默认使用 `PORT = 18766`（若与实盘内核同时运行，改为不冲突的端口如 `PORT = 18769`，也可直接调用 `xtbridge.kernel.mount_pull(globals(), url="http://127.0.0.1:18766")`）。当大 QMT 以回测模式（`do_back_test=True`）运行时，内核会自动切换为 Pull 模式。
2. 在外部编辑器策略顶部设为 `backtest=True` 并运行脚本：

```python
from xtbridge import native

native.run(backtest=True)  # 若修改了内核 PORT 可传 port=...；多文件项目可加 project_dir=True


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
native.run(debug="pdb", breakpoints=[15])  # 也可用环境变量 XTBRIDGE_NATIVE_DEBUG=pdb
```

命中断点后直接在外部终端使用标准 `n` / `s` / `c` / `p` / `bt` / `l` 交互排查（源码列表直接命中内存 `linecache`，零读盘报错）。

3. **VS Code 原生红点调试（轻量 DAP Server）**：

```python
native.run(debug="dap", debug_port=5678)
```

运行后终端会输出可直接粘贴进 `.vscode/launch.json` 的 Attach 配置，点击 Attach 后即可在 VS Code 源码行直接打红点、单步（F10/F11）、查看调用栈/局部变量并在调试控制台安全求值 `ContextInfo` 方法（路径零映射，无需 `pathMappings`）。

> **防卡死护栏**：调试通信运行在独立 TCP Socket 上，默认断点驻留超时 `60s` 无交互自动恢复执行（可通过 `debug_timeout` 调整），调试连接断开时自动清理断点并恢复，防止大 QMT 主线程长时间挂起。架构细节见 [远程调试方案文档](docs/native-debug-design.md)。

### 5.4 `native.run()` 参数一览与运行时保障

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `ip` / `port` / `token` | `127.0.0.1` / `18766` / `""` | 连接配置（支持 `XTBRIDGE_IP` / `XTBRIDGE_NATIVE_PORT` / `XTBRIDGE_TOKEN`） |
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
- **源码编码自动兼容**：自动兼容 UTF-8（含 BOM）与 GBK/GB18030 文件，无论策略代码中是否保留 `#coding:gbk` 均可正常加载执行。
- **原子热切换与失败回滚**：推送前先全量语法预检并在全新模块空间编译，任意错误均保留旧版本继续运行。
- **状态保留与 `__deepcopy__` 避坑**：通过轻量代理壳透传 `ContextInfo`，不向真实 `ContextInfo.__dict__` 挂入 bound method，避免大 QMT 内部 `copy.deepcopy(ContextInfo)` 递归报错。
- **定时器安全托管**：为 `run_time` 挂载永久 Trampoline 转发桩并按签名幂等去重（防止大 QMT 缓存旧函数引用与重复叠加定时器）；对 `schedule_run` 自动追踪并在 `reinit` / `reset` 时调用 `cancel_schedule_run` 清理。
- **异常隔离与连续报错熔断**：高频回调连续异常达到阈值（默认 50 次）自动熔断暂停回调，修复代码重新热重载后自动恢复。

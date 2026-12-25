# 大 QMT 原生代码热重载与远程编码（`xtbridge.native`）

`xtbridge.native` 让开发者在外部编辑器（如 VS Code、PyCharm）中编写原生大 QMT 策略（基于 `ContextInfo`、`init`、`handlebar`、`passorder` 等），并实时热重载至大 QMT 进程内原生执行，摆脱大 QMT 内置编辑器和频繁手动粘贴的痛点。

该能力与现有的 miniQMT 适配层（`xttrader` / `xtdata`）完全解耦，零 RPC 交易延迟，完整兼容大 QMT 原生全部业务能力（股票、期货、期权、两融、算法单、指标绘图等）。

## 1. 启动大 QMT 原生热重载内核

通过 `xtbridge bootstrap` 获取大 QMT 内核引导脚本，粘贴至大 QMT 新建空白策略中。建议为原生策略热重载单独开启一个策略槽位，与 miniQMT 交易内核分端口隔离：

```python
ACCOUNT_IDS = []  # 留空即可，由远程策略代码在 init(ContextInfo) 中自行 set_account
PORT = 18768  # 建议使用独立端口，避免与交易内核 18766、行情内核 18767 冲突
API_TOKEN = ""  # 仅本机访问可留空；允许非本机访问时必填
ALLOWED_IPS = []  # 默认 [] 仅监听 127.0.0.1
READ_ONLY = False  # 设为 True 时会同步拦截原生策略中的 passorder / cancel 等交易函数
ENABLE_NATIVE = True  # 显式开启原生代码热重载（默认 False）
```

> 安全联动约束：由于热重载会在大 QMT 进程内动态执行推送的 Python 代码，当 `ENABLE_NATIVE = True` 且 `ALLOWED_IPS` 允许非本机访问（如包含 `"0.0.0.0"` 或局域网 IP）但未设置 `API_TOKEN` 时，内核会**强制拒绝启用**原生代码热重载并在日志与 `xtbridge doctor` 中明确报错。

## 2. 在外部编辑器编写策略（免 `TYPE_CHECKING` 便捷写法）

直接从 `xtbridge.native` 导入 `ContextInfo` 与常用大 QMT 全局内置函数，即可在 VS Code / PyCharm 中获得完整的类型提示、方法签名补全与中文文档，无需包裹 `if TYPE_CHECKING:`：

```python
# strategy.py
from xtbridge.native import ContextInfo, get_trade_detail_data, passorder


def init(ContextInfo: ContextInfo) -> None:
    ContextInfo.account_id = "8880001"
    ContextInfo.set_account(ContextInfo.account_id)
    ContextInfo.stock = "000001.SZ"
    ContextInfo.counter = 0
    print("初始化完成:", ContextInfo.get_stock_name(ContextInfo.stock))


def on_reload(ContextInfo: ContextInfo) -> None:
    # 可选钩子：热替换代码时触发，用于刷新参数同时保留 ContextInfo 已有运行状态
    print("策略代码已热更新，当前计数:", ContextInfo.counter)


def handlebar(ContextInfo: ContextInfo) -> None:
    ContextInfo.counter += 1
    tick = ContextInfo.get_full_tick([ContextInfo.stock])
    print(f"bar={ContextInfo.barpos} count={ContextInfo.counter} tick={tick}")
```

工作原理：
- 在外部编辑器中，`xtbridge.native` 提供基于大 QMT Python 3.12 实测签名生成的静态类型声明；若误在普通 Python 环境直接调用 `passorder()` 等占位函数，会抛出明确提示。
- 推送至大 QMT 运行时，内核在策略专属的局部导入钩子中透明拦截 `from xtbridge.native import ...`，将其直接绑定为当前大 QMT 进程内的真实内置函数（并自动套用 `READ_ONLY` 保护）。

## 3. CLI 使用方式

默认连接解析优先级：`CLI 参数` > `环境变量（XTBRIDGE_IP / XTBRIDGE_NATIVE_PORT / XTBRIDGE_TOKEN）` > `默认值（127.0.0.1:18768）`。

### 3.1 自动监听热重载（推荐）

```bash
# 单文件监听：保存即自动推送热重载，并在终端实时输出大 QMT print() 与可点击的本地路径堆栈
xtbridge native watch strategy.py --port 18768

# 多文件项目目录监听（纯内存多文件导入，绕过大 QMT 禁读本地文件限制）
xtbridge native watch ./my_strategy --entry main.py --port 18768

# 每次保存均重新执行 init(ContextInfo)
xtbridge native watch strategy.py --port 18768 --reinit
```

`watch` 运行期间还会自动感知大 QMT 内核重启（检测 `boot_id` 变化），重启后自动重新推送当前最新代码。

### 3.2 单次推送、交互式 Shell 与管理命令

```bash
# 单次推送（首次默认执行 init，后续默认热替换函数并保留 ContextInfo 状态）
xtbridge native push strategy.py --port 18768
xtbridge native push ./my_strategy --entry main.py --reinit --port 18768

# 打开交互式 REPL，直接在当前 ContextInfo 与策略上下文中求值探查大 QMT API
xtbridge native shell --port 18768

# 手动触发远端策略入口函数
xtbridge native invoke handlebar --port 18768

# 查看已部署策略状态（版本号、代码哈希、耗时、熔断状态等）
xtbridge native status --port 18768

# 卸载当前热重载策略、调用策略 stop() 并取消托管定时器
xtbridge native reset --port 18768
```

## 4. Python API 使用方式

`xtbridge.native` 同时提供完整 Python API，适合在脚本、自动化流程或 Jupyter Notebook 中调用：

```python
from xtbridge import native

with native.connect(ip="127.0.0.1", port=18768, token="") as client:
    # 推送单文件或项目目录
    res = client.push("./my_strategy", entry="main.py")
    print(f"gen={res.generation} hash={res.code_hash} elapsed={res.elapsed_ms}ms")

    # 直接推送内存源码字符串
    client.push_code("def handlebar(ContextInfo): print(ContextInfo.barpos)\n")

    # 在当前 ContextInfo 上下文中即时求值
    ev = client.eval("ContextInfo.get_stock_name('000001.SZ')")
    print(ev.result)

    # 手动调用入口、查看状态与重置
    client.invoke("handlebar")
    print(client.status())
    client.reset()
```

也可直接调用模块级快捷函数 `native.push(...)`、`native.eval_code(...)` 与 `native.watch(...)`。

## 5. 关键运行时保障机制

- **原子热切换与失败回滚**：推送代码先进行全量语法检查并在全新独立模块环境中编译执行，任意语法或顶层异常都会直接返回错误，正在运行的旧版本策略不受任何影响。
- **状态保留与 `__deepcopy__` 避坑**：大 QMT 在策略初始化后会触发 `copy.deepcopy(ContextInfo)`。内核仅向用户代码传递轻量代理壳，绝不向真实 `ContextInfo` 挂载 bound method 或不可深拷贝对象；用户在 `ContextInfo` 上挂载的常规状态数据在热替换期间完整保留。
- **多文件内存导入与多端口隔离**：目录内所有 `.py` 文件打包后通过策略实例专属的局部 `__import__` 钩子纯内存加载，完全不触发大 QMT 的 `Forbidden fileIO`；不同端口策略即使都有同名模块（如 `utils.py`）也彼此完全隔离。
- **定时器安全托管**：大 QMT 的 `run_time` 会永久缓存注册时的函数对象引用且重复调用会叠加定时器。内核自动为每个 `run_time` 名称挂载永久 Trampoline 转发桩并做幂等去重；对 `schedule_run` 自动追踪返回的 `key`，在 `--reinit` 或 `reset` 时自动调用 `cancel_schedule_run` 清理。
- **内存源码堆栈与局部日志**：编译时使用本地真实文件路径并将源码写入内存 `linecache.cache`，异常 Traceback 显示精准源码行且可在 VS Code 终端直接点击跳转；`print()` 仅在用户模块作用域内局部双写拦截，不污染同进程其他策略。
- **异常隔离与连续报错熔断**：策略回调全部隔离捕获，连续异常达到阈值（默认 50 次）自动熔断暂停回调执行，防止刷爆日志和阻塞主线程；修复代码重新热重载后自动恢复。

## 6. 演进规划文档

- 远程断点调试方案（`RemotePdb` 与轻量 DAP）：见 [native-debug-design.md](native-debug-design.md)
- 回测 Pull 模式方案（`init()` 同步拉取本地最新代码）：见 [native-backtest-pull.md](native-backtest-pull.md)

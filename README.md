# xtBridge

xtBridge 提供一个大 QMT 的轻量级兼容适配层，使原有的 miniQMT 脚本仅需修改极少量代码，实现通过大 QMT 执行交易与获取行情。

## 重要提示（必读）

- **项目作者未对所有功能在所有可能的环境/情境下做实盘测试，不保证代码行为可靠，使用该项目的风险及造成的任何损失需自行承担。**
- **本项目只适用股票账户，功能不包括：两融/信用账户、期货/期权账户、银证转账、新股申购查询、智能算法单、约券。**
- **不同券商的 QMT 权限不同，QMT 功能也可能随版本更新发生变化，不保证所有券商的 QMT 都能使用该项目。**
- **本项目仅供学习，使用时须遵守法律法规。**

## 01 快速开始

- 安装

    ```bash
    # 在需要执行 miniQMT 代码的环境安装
    pip install xtbridge
    ```

- 获取并启动大 QMT 内核引导代码

    ```bash
    # （方式一）激活 pyhton venv 后 在命令行执行
    xtbridge bootstrap
    # （方式二）在空 Python 脚本中执行
    import xtbridge
    xtbridge.print_bootstrap()
    ```

    按提示复制输出的内核引导代码，粘贴到大 QMT (Python 3.12) 新建的空白 Python 策略中，填写资金账号列表 `ACCOUNT_IDS`，保存后在实盘页启动并设置为随软件自启。

- 检查连通性与运行状态（可选）

    ```bash
    xtbridge doctor
    ```

- 修改原 miniQMT 代码

    ```python
    # 将原 miniQMT 代码中的 xtquant 替换为 xtbridge，其余业务代码不变
    from xtbridge import xxx
    # 设置连接参数（与大 QMT 同主机可以不写）
    import xtbridge
    xtbridge.connect()
    ```

## 02 相关概念

- **miniQMT**：启动 QMT 客户端时勾选极简模式，运行的就是 miniQMT，miniQMT 的代码在软件之外运行，自由度较高。
- **大 QMT**：启动 QMT 客户端时不勾选极简模式，运行的就是大 QMT，大 QMT 的代码只能在软件内运行，且与 miniQMT 代码不互通。
- **xtquant**：miniQMT 所使用的代码库，只能在 Windows 环境运行，包含用于交易的 `xttrader` 和获取行情数据的 `xtdata` 两部分，其中 `xttrader` 必须依赖 miniQMT 服务才能使用，`xtdata` 在大 QMT 和 miniQMT 模式下均能使用。
- **内核**：粘贴到大 QMT 的做为策略启动的引导脚本（及其挂载的运行时），内核会启动一个 HTTP/SSE 服务，接收适配器的指令来执行大 QMT 命令。
- **适配器**：连接 miniQMT 代码与大 QMT 内核，将原始 miniQMT 的代码“翻译”成大 QMT 指令，交由内核执行，适配器不局限于 Windows 环境。

## 03 配置项

### 3.1 大 QMT 内核引导代码配置

大 QMT 内核引导代码通过执行 `xtbridge bootstrap` 或 `xtbridge.print_bootstrap()` 获取，其顶部配置区：

- `ACCOUNT_IDS`：股票资金账号列表，支持单账号（`["8880001"]`）或多账号（`["8880001", "8880002"]`）；独立纯行情内核留空 `[]`（双内核详见 [跨机运行 - 非 Windows · 双内核](#跨机运行非-windows--双内核)）
- `XTBRIDGE_VERSION`：配置为 `""` 或 `"latest"` 则每次启动策略都拉取最新版内核；也可指定版本如 `"0.1.0"`
- `PORT`：本内核中启动的 HTTP/SSE 服务端口，默认 `18766`，该配置在双内核时不能相同
- `API_TOKEN`：默认留空不做鉴权，跨机建议设为强随机令牌
- `ALLOWED_IPS`：允许连接的 IP 白名单；默认 `[]` 表示仅本机可连（等价 `["127.0.0.1"]`），配置 `["0.0.0.0"]` 表示不限制来源 IP
- `READ_ONLY`：只读模式，默认 `False`；设为 `True` 时只能查询，禁止报单与撤单，适合联调与排查
- 轻量风控闸门（均默认 `0` 或 `[]` 表示不限制）：
  - `MAX_ORDER_VALUE`：单笔下单金额上限（元）
  - `MAX_ORDER_VOLUME`：单笔下单股数上限
  - `MAX_ORDERS_PER_MINUTE`：每分钟下单次数上限
  - `MAX_ORDERS_PER_DAY`：当日下单总次数上限
  - `BLOCKED_CODES`：禁止交易标的黑名单，如 `["600000.SH"]`

不同模式的配置方式见 [常见运行方式](#常见运行方式)。

### 3.2 miniQMT 适配器连接配置

miniQMT 统一通过 `xtbridge.connect(...)` 配置与大 QMT 的连接，参数优先级：显式传参 > 环境变量 > 默认值。

| 参数 | 对应环境变量 | 默认值 | 含义与说明 |
| --- | --- | --- | --- |
| ip | `XTBRIDGE_IP` | `"127.0.0.1"` | 大 QMT 所在主机 IP |
| trade_port | `XTBRIDGE_TRADE_PORT` | `18766` | 大 QMT 交易网关端口 |
| data_port | `XTBRIDGE_DATA_PORT` | `None` | （见本表格后方） |
| token | `XTBRIDGE_TOKEN` | `""` | 大 QMT 中设置的鉴权令牌 |

关于 data_port 参数默认值 `None`：

- 如果 miniQMT 代码运行环境是 Windows，则连接时实际走 QMT 默认的 `58610`
- 如果 miniQMT 代码运行环境不是 Windows，且大 QMT 的交易和数据在同一个内核中，则复用参数 `trade_port` 的值
- 如果 miniQMT 代码运行环境不是 Windows，且大 QMT 侧启动了交易和数据两个独立的内核，则应当配置该参数且不能和 `trade_port` 相同

配置示例：

```python
import xtbridge
xtbridge.connect(ip="127.0.0.1", trade_port=18766, data_port=18767, token="xxx")
# 代码中原有的 XtQuantTrader() / xtdata.connect() / xtdata.reconnect() 无需修改，不会生效
```

## 04 常见运行方式

根据 `大QMT`（简称QMT） 和 `miniQMT代码运行环境`（简称miniQMT） 所在的位置，分为以下情况：

### 4.1 同机运行（推荐）

- 描述：QMT 和 miniQMT 都运行在同一台 Windows 主机上
- [大 QMT 内核配置](#大-qmt-内核引导代码配置)：保持默认或者只配置 `API_TOKEN` 即可
- [miniQMT 配置](#miniqmt-代码连接配置)：不写或空参 `xtbridge.connect()`

### 4.2 跨机运行（Windows）

- 描述：QMT 和 miniQMT 运行在不同的 Windows 主机上
- 大 QMT 内核配置：
  - ALLOWED_IPS：填 ["0.0.0.0"] 或者 miniQMT 所在 Windows 主机的 ip
  - API_TOKEN：可保持默认，但推荐配置（尤其是涉及公网传输）
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", token="<your-token>")`

### 4.3 跨机运行（非 Windows + 双内核）

如果 miniQMT 中用到了 xtdata，尤其是用于高频或获取大量数据时，强烈建议使用双内核：将内核引导脚本分别粘贴到两个不同的大 QMT 策略中，分别负责交易和行情获取，这样能减小交易延迟，提升获取数据的性能。

- 描述：QMT 运行在 Windows 主机，miniQMT 运行在 Linux / macOS，QMT中同时启动行情内核和交易内核
- 交易内核配置：同 [跨机运行 - Windows](#跨机运行windows)
- 数据内核配置：
  - PORT：不能和交易内核相同
  - ACCOUNT_IDS：留空 `[]`
  - 其它配置和交易内核相同
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", data_port=<数据内核中的PORT>, token="<your-token>")`

### 4.4 跨机运行（非 Windows + 单内核）

单内核模式（不推荐）：

- 描述：QMT 运行在 Windows 主机，miniQMT 运行在 Linux / macOS，QMT中只启动一个内核
- 大 QMT 内核配置：同 [跨机运行（Windows）](#跨机运行windows)
- miniQMT 配置：同 [跨机运行（Windows）](#跨机运行windows)

## 05 离线仿真（dry-run）

xtBridge 内置离线仿真模式（`dry-run`），无需安装或打开真实大 QMT 客户端、不触碰真实资金，直接在本地后台线程中驱动真实的 `xtbridge.kernel` 运行，适合：

- 在 Linux / macOS 或无 QMT 环境下开发、联调原有 miniQMT 策略；
- 在自动化测试或 Jupyter 中验证策略逻辑、资金持仓变化与委托回调顺序；
- 主动演练大 QMT 重启断线重连、拒单处理、部分成交撤单与跨日切换等异常场景；
- 为跨语言客户端提供可本地复现的 `/v1/*` HTTP/SSE 调试服务。

仿真网关内置的能力包括：

- **股票账户账务闭环**：支持单账号与多账号，自动模拟买入冻结资金、成交扣款与佣金、持仓成本与浮盈计算、撤单解冻资金/持仓，以及可选的 A 股 T+1 卖出约束；
- **可控撮合方式**：支持 `auto_fill=True` 报单即自动全成，也支持 `auto_fill=False` 保持挂单，再通过 `env.fill_order()` 手动模拟部分成交、全部成交或撤单；
- **全平台离线行情**：内置仿真 `xtdata` 后端；在 Windows 下进入 `xtbridge.dry_run()` 时会自动将 `xtbridge.xtdata` 临时路由至仿真内核，退出后自动还原原有配置，无需连接真实 QMT 行情端口；
- **异常演练控制**：通过返回的 `env` 句柄可随时调用 `env.restart()`（模拟大 QMT 重启与 SSE `gap` 对账）、`env.reject_next_order()`（注入拒单）、`env.set_price()` / `env.push_quote()`（更新行情与触发实时推送）及 `env.advance_clock()`（推进时钟模拟日切）。

### 5.1 Python 内嵌用法

```python
import xtbridge
from xtbridge import xtconstant, xtdata
from xtbridge.xttrader import XtQuantTrader
from xtbridge.xttype import StockAccount

# 方式一：上下文用法（推荐，退出自动关闭仿真内核并还原连接配置，适合脚本 / Jupyter / pytest）
with xtbridge.dry_run(account_id="8880001", cash=1_000_000, auto_fill=True) as env:
    # 下面直接跑原有 miniQMT 策略，零业务改动
    trader = XtQuantTrader("", session=1)
    trader.start()
    trader.connect()

    acc = StockAccount("8880001")
    trader.order_stock(acc, "600000.SH", xtconstant.STOCK_BUY, 100, xtconstant.FIX_PRICE, 10.0)
    tick = xtdata.get_full_tick(["600000.SH"])

    # 如需演练异常，可直接通过句柄触发
    # env.restart()                 # 模拟大 QMT 重启，测试断线重连与对账
    # env.reject_next_order("测试")  # 注入下一笔柜台拒单
    # env.push_quote("600000.SH", 10.5)  # 推送实时行情回调
    trader.stop()

# 方式二：单行启动用法（进程退出时由 atexit 自动清理）
xtbridge.dry_run(account_id="8880001", auto_fill=True)
```

常用参数说明：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `account_id` | `"8880001"` | 股票资金账号，支持单账号字符串或多账号列表如 `["8880001", "8880002"]` |
| `cash` | `1_000_000.0` | 初始可用资金，可传统一数值或按账号字典 `{"8880001": 500_000}` |
| `positions` | `None` | 初始持仓列表（如 `[{"stock_code": "600000.SH", "volume": 1000, "avg_price": 10.0}]`） |
| `prices` | `None` | 自定义标的参考价字典（如 `{"600000.SH": 12.5}`，未指定默认 `10.0`） |
| `auto_fill` | `False` | `True` 时报单自动按委托价/参考价全部成交；`False` 时保持已报状态待撤单或 `env.fill_order()` |
| `t_plus_one` | `False` | 是否启用 A 股 T+1 卖出限制 |
| `commission_rate` | `0.0003` | 仿真佣金费率 |
| `read_only` / 风控参数 | `False` / `0` | 与真实内核一致，可演练只读拦截与单笔额/量/频次/黑名单风控 |

### 5.2 命令行独立运行

如需在独立进程中启动仿真网关（供其他终端、多进程策略或跨语言客户端接入），可直接运行：

```bash
# 启动默认端口 18766、账号 8880001、自动成交的仿真网关
xtbridge dry-run --port 18766 --account 8880001 --auto-fill

# 多账号 + 自定义资金 + 风控示例
xtbridge dry-run --port 18766 --account 8880001 --account 8880002 --cash 500000 --max-order-value 50000 --auto-fill
```

运行期间可使用 `xtbridge doctor --port 18766` 检查仿真内核健康状态，按 `Ctrl+C` 停止服务。

## 06 理解项目与开发指南

- **大 QMT 内核（`xtbridge[kernel]`）**：纯主线程非阻塞 `HTTP/1.1 + SSE` 交易引擎 + 专属单工作线程异步 `xtdata` 行情服务，零第三方依赖、零文件读取，支持多账号隔离与 SSE 按账号过滤、多实例同进程按端口隔离、鉴权、IP 白名单、防 DNS Rebinding、只读模式、轻量风控闸门、紧急停单/全撤、下单幂等防重与只写审计日志。
- **外部 Python 适配层（`xtbridge`）**：直接包含交易、行情与离线 `dry-run` 仿真能力，1:1 对齐 `xtquant.xttrader` / `xttype` / `xtconstant` 接口与回调模型；`xtbridge.xtdata` 在 Windows 上经轻量代理直通本地原生 `xtquant.xtdata`（`dry-run` 时自动切至仿真内核），在 Linux 及其他平台自动切换为远程模式（支持列式二进制帧 `XTB1`、自动分片与独立行情 SSE 订阅）。
- **执行流**
  - 改造前：miniQMT 代码 -> miniQMT 客户端
  - 改造后：miniQMT 代码 -> xtbridge适配器 -> 大 QMT 内核 -> 大 QMT 交易代码
- **日志位置**：`<大QMT所在目录>\bin.x64\userdata\logs`

- [开发指南](docs/development-guide.md)：未实现的高级功能、扩展功能，以及如何开发本项目。
- [架构设计文档](docs/arch-design.md)
- [HTTP/SSE 协议文档](docs/protocol.md)：`/v1/*` 接口、SSE 事件流与 `XTB1` 二进制帧规范。
- [同类项目对比](docs/project-comparison.md)：与常见 QMT 桥接开源项目的属性、功能对比与选择建议。

## 参考资料

- [miniQMT 文档](https://dict.thinktrader.net/nativeApi/xttrader.html)
- [大 QMT 文档](https://dict.thinktrader.net/innerApi/start_now.html)

# xtBridge

**核心能力**

- 提供一个大 QMT 的轻量级兼容适配层，使原有的 miniQMT 脚本仅需修改极少量代码，实现通过大 QMT 执行交易与获取行情。
- 支持独立的 native 模式，在外部编辑器（例如 vscode）中编辑代码推送到大 QMT 内核执行，实现策略热重载。

## 重要提示（必读）

- **项目作者未对所有功能在所有可能的环境/情境下做实盘测试，使用该项目的风险及造成的任何损失需自行承担。**
- 本项目只适用股票账户，功能暂不包括：两融/信用账户、期货/期权账户、银证转账、新股申购查询、智能算法单、约券。
- 不同券商的 QMT 权限不同，功能也可能随版本更新发生变化，本项目开发使用的是中航证券 QMT。
- 本项目仅供学习，使用时须遵守法律法规。

## 01 快速开始

### 1.1 安装

    在需要执行 miniQMT 代码的环境安装。

    ```bash
    pip install xtbridge
    ```

- 获取并启动大 QMT 内核引导代码[（可配置项）](#31-大-qmt-内核引导代码配置)

    ```bash
    # 方式一：激活 pyhton venv 后 在命令行执行
    xtbridge bootstrap
    # 方式二：在空 Python 脚本中执行
    import xtbridge
    xtbridge.print_bootstrap()
    ```

    复制输出的内核引导代码，粘贴到大 QMT (Python 3.12) 新建的空白策略中，保存。

### 1.2 miniQMT 桥接模式

- 大 QMT 内核引导代码填写资金账号 `ACCOUNT_IDS` 配置，保存后在实盘页启动并设置为随软件自启。



- 修改原 miniQMT 代码[（跨主机配置）](#32-miniqmt-适配器连接配置)

    ```python
    # 将原 miniQMT 代码中的 xtquant 替换为 xtbridge，其余业务代码不变
    from xtbridge import xxx
    ```

### 1.3 大 QMT 热重载模式

- 大 QMT 内核引导代码设置 `ENABLE_NATIVE = True` 保存后在实盘页启动并设置为随软件自启。

- 在 vscode 等外部编辑器编写大 QMT 代码

```python
from xtbridge.native import ContextInfo, passorder

def init(ContextInfo: ContextInfo) -> None:
    ...
```

## 02 相关概念

- **miniQMT**：启动 QMT 客户端时勾选极简模式，运行的就是 miniQMT，miniQMT 的代码在软件之外运行，自由度较高。
- **大 QMT**：启动 QMT 客户端时不勾选极简模式，运行的就是大 QMT，大 QMT 的代码只能在软件内运行，且与 miniQMT 代码不互通。
- **xtquant**：miniQMT 所使用的库，只能在 Windows 环境运行，包含两部分：
  - 用于账户交易的 `xttrader`，必须依赖 miniQMT 服务才能使用
  - 获取行情数据的 `xtdata` 两部分，在大 QMT 和 miniQMT 模式下均能使用
- **内核**：粘贴到大 QMT 的作为策略启动的引导脚本（及其挂载的运行时），内核会启动一个 HTTP/SSE 服务，接收适配器的指令来执行大 QMT 命令。
- **适配器**：连接 miniQMT 代码与大 QMT 内核，将原始 miniQMT 的代码“翻译”成大 QMT 指令，交由内核执行，适配器不局限于 Windows 环境。
- **Native 模式**：独立于 miniQMT 适配层的原生大 QMT 开发模式。在 VS Code 等外部编辑器编写标准大 QMT 策略（`ContextInfo`），通过 `xtbridge.native` 推送至大 QMT 内核进程内原生执行与热重载，零 RPC 交易延迟并完整保留大 QMT 全部原生能力。

## 03 配置项

### 3.1 大 QMT 内核引导代码配置

大 QMT 内核引导代码通过执行 `xtbridge bootstrap` 或 `xtbridge.print_bootstrap()` 获取，其顶部配置区：

- `ACCOUNT_IDS`：股票资金账号列表，支持单账号或多账号；独立纯行情或原生热重载内核可留空 `[]`（[关于双内核](#43-跨机运行非-windows--双内核)）
- `XTBRIDGE_VERSION`：配置为 `""` 或 `"latest"` 则每次启动策略都拉取最新版内核；也可指定版本如 `"0.1.0"`
- `PORT`：本内核中启动的 HTTP/SSE 服务端口，同时启动多个内核不能相同
- `API_TOKEN`：默认留空不做鉴权，跨机建议设为强随机令牌
- `ALLOWED_IPS`：允许连接的 IP 白名单；默认 `[]` 表示仅本机可连（等价 `["127.0.0.1"]`），配置 `["0.0.0.0"]` 表示不限制来源 IP
- `READ_ONLY`：只读模式，默认 `False`；设为 `True` 时只能查询，无法报单与撤单（native模式也适用）
- `ENABLE_NATIVE`：大 QMT 原生代码热重载模式开关，默认 `False` （[原生热重载模式](docs/native-guide.md)）
- 轻量风控闸门（默认 `0` 表示不限制）：
  - `MAX_ORDER_VALUE`：单笔下单金额上限（元）
  - `MAX_ORDER_VOLUME`：单笔下单股数上限
  - `MAX_ORDERS_PER_MINUTE`：每分钟下单次数上限
  - `MAX_ORDERS_PER_DAY`：当日下单总次数上限

修改配置后**需要重启**大 QMT 客户端才能确保生效，不同模式的配置方式见 [常见运行方式](#04-常见运行方式)。

### 3.2 miniQMT 适配器连接配置

miniQMT 统一通过 `xtbridge.connect()` 配置与大 QMT 的连接，参数优先级：显式传参 > 环境变量 > 默认值。

示例：

```python
from xtbridge import xxx
import xtbridge
xtbridge.connect(ip="127.0.0.1", trade_port=18766, data_port=18767, token="xxx")
```

> 如果 miniQMT 代码与大 QMT 在相同的主机运行且使用默认参数，可以省略 `xtbridge.connect()`  
> 代码中原有的 XtQuantTrader() / xtdata.connect() / xtdata.reconnect() 无需修改，不会生效

| 参数 | 对应环境变量 | 默认值 | 含义与说明 |
| --- | --- | --- | --- |
| ip | `XTBRIDGE_IP` | `"127.0.0.1"` | 大 QMT 所在主机 IP |
| trade_port | `XTBRIDGE_TRADE_PORT` | `18766` | 大 QMT 内核网关端口 |
| data_port | `XTBRIDGE_DATA_PORT` | `None` | （见本表格后方） |
| token | `XTBRIDGE_TOKEN` | `""` | 大 QMT 中设置的鉴权令牌 |

关于 data_port 参数默认值 `None`：
- 如果 miniQMT 脚本运行在 Windows，则连接时实际走 QMT 默认的 `58610`
- 如果 miniQMT 脚本运行在 Linux / macOS，且大 QMT 侧只启动了一个内核，则复用参数 `trade_port` 的值
- 如果 miniQMT 脚本运行在 Linux / macOS，且大 QMT 侧启动了交易和数据两个内核，则需要配置该参数且不能和 `trade_port` 相同



## 04 常见运行方式

根据 `大QMT`（简称QMT） 和 `miniQMT代码运行环境`（简称miniQMT） 所在的位置，分为以下情况：

### 4.1 同机运行（推荐）

- 描述：QMT 和 miniQMT 都运行在同一台 Windows 主机
- [大 QMT 内核配置](#31-大-qmt-内核引导代码配置)：保持默认或者只配置 `API_TOKEN`
- [miniQMT 配置](#32-miniqmt-适配器连接配置)：不写或空参 `xtbridge.connect()`

### 4.2 跨机运行（Windows）

- 描述：QMT 和 miniQMT 运行在不同的 Windows 主机
- 大 QMT 内核配置：
  - ALLOWED_IPS：填 ["0.0.0.0"] 或者 miniQMT 所在 Windows 主机的 ip
  - API_TOKEN：可保持默认，但推荐配置（尤其是涉及公网传输）
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", token="<your-token>")`

### 4.3 跨机运行（非 Windows + 双内核）

如果 miniQMT 中用到了 `xtdata`，建议使用双内核：将 [内核引导代码](#01-快速开始) 分别粘贴到两个不同的大 QMT 策略中，分别负责交易和行情获取，这样能减小交易延迟，提升性能。

- 描述：QMT 运行在 Windows 主机，miniQMT 运行在 Linux / macOS，QMT中同时启动行情内核和交易内核
- 交易内核配置：同 [跨机运行 - Windows](#42-跨机运行windows)
- 数据内核配置：
  - PORT：不能和交易内核相同
  - ACCOUNT_IDS：留空 `[]`
  - 其它配置和交易内核相同
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", data_port=<数据内核中的PORT>, token="<your-token>")`

### 4.4 跨机运行（非 Windows + 单内核）

单内核模式：

- 描述：QMT 运行在 Windows 主机，miniQMT 运行在 Linux / macOS，QMT中只启动一个内核
- 大 QMT 内核配置：同 [跨机运行（Windows）](#42-跨机运行windows)
- miniQMT 配置：同 [跨机运行（Windows）](#42-跨机运行windows)

## 05 Native 模式（大 QMT 原生代码热重载）

如果你本身编写的是**大 QMT 原生策略**（使用 `ContextInfo`、`init`、`handlebar`、`passorder` 等），但希望在 VS Code / PyCharm 中开发并保存即热重载，可使用独立的 `xtbridge.native` 模式（不依赖也不影响 miniQMT 适配层）。

### 快速上手

1. **在大 QMT 中启动独立 Native 内核**：通过 `xtbridge bootstrap` 获取引导脚本，粘贴到大 QMT 新建空白策略中并修改配置区（建议与交易/行情内核分端口隔离）：

    ```python
    ACCOUNT_IDS = []  # 留空即可，由远程策略代码在 init(ContextInfo) 中自行 set_account
    PORT = 18768  # 建议使用独立端口，避免与交易(18766)/行情(18767)冲突
    ENABLE_NATIVE = True  # 显式开启 Native 模式（允许非本机访问时必须设置 API_TOKEN）
    ```

2. **在外部编辑器编写大 QMT 策略**：直接从 `xtbridge.native` 导入 `ContextInfo` 与常用大 QMT 内置函数（免 `TYPE_CHECKING` 写法，IDE 自动获得完整方法补全，推送到大 QMT 后自动绑定为真实内置函数）：

    ```python
    from xtbridge.native import ContextInfo, passorder


    def init(ContextInfo: ContextInfo) -> None:
        ContextInfo.stock = "000001.SZ"
        print("初始化完成:", ContextInfo.get_stock_name(ContextInfo.stock))


    def handlebar(ContextInfo: ContextInfo) -> None:
        print("bar:", ContextInfo.barpos)
    ```

3. **启动热重载监听或通过 Python API 推送**：

    ```bash
    # 监听单文件或项目目录：保存即热重载，终端实时显示大 QMT print() 与可跳转堆栈
    xtbridge native watch strategy.py --port 18768

    # 单次推送 / 交互式 REPL 探查 ContextInfo
    xtbridge native push strategy.py --port 18768
    xtbridge native shell --port 18768
    ```

    Python API 调用：

    ```python
    from xtbridge import native

    with native.connect(ip="127.0.0.1", port=18768) as client:
        client.push("strategy.py")
        print(client.eval("ContextInfo.get_stock_name('000001.SZ')").result)
    ```

完整配置、多文件项目热重载、定时器托管、`READ_ONLY` 防护与全部 CLI/API 用法见 [Native 模式详情指南](docs/native-guide.md)。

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
| 股票买卖（市/限价） | ✅ | ✅ | ✅ | ⚠️ |
| 异步下单 | ✅ | ❌ | ✅ | ❌ |
| 撤单 | ✅ | ✅ | ✅ | ❌ |
| 查询账户信息 | ✅ | ✅ | ✅ | ✅ |
| 成交与委托实时推送 | ✅ | ⚠️ | ✅ | ❌ |
| 多股票账号同时交易 | ✅ | ⚠️ | ✅ | ❌ |
| 批量下单 / 篮子单 | ❌ | ❌ | ✅ | ❌ |
| 算法拆单 | ❌ | ❌ | ✅ | ❌ |
| 条件单 | ❌ | ❌ | ✅ | ❌ |
| 两融 / 信用交易 | ❌ | ❌ | ⚠️ | ❌ |
| 期货 / 期权交易 | ❌ | ❌ | ⚠️ | ⚠️ |
| 新股申购 / 银证转账 | ❌ | ❌ | ⚠️ | ❌ |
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
- 想将策略运行在 Linux / macOS 上，且希望尽可能接近原生运行性能
- 想基于 AI 二次开发、增加功能
- 只做股票交易，只希望把大 QMT 变成一个干净、无侵入的执行通道。

## 07 项目开发指南

- **执行流**
  - 原生 xtquant 模式：miniQMT 代码 -> miniQMT 客户端
  - miniQMT 适配模式：miniQMT 代码 -> xtbridge 适配器 -> 大 QMT 内核 -> 大 QMT 交易代码
  - Native 热重载模式：外部编辑器原生大 QMT 代码 -> `xtbridge.native` -> 大 QMT 内核进程内原生执行
- **日志目录**：`<大QMT所在目录>\bin.x64\userdata\logs`

- [架构设计文档](docs/arch-design.md)
- [Native 模式详情指南](docs/native-guide.md)：在 VS Code 等外部编辑器编写大 QMT 原生 `ContextInfo` 策略并自动热重载（支持 CLI 与 Python API）。
- [开发指南](docs/development-guide.md)：未实现的扩展功能、dry-run调试，以及如何开发本项目。
- [HTTP/SSE 协议](docs/protocol.md)：可供其它语言（Go、Rust、Node.js 等）实现 miniQMT 适配器。
- [同类项目对比详情](docs/project-comparison.md)：与常见 QMT 桥接开源项目的属性、功能对比与选择建议。

## 参考资料

- [miniQMT 文档](https://dict.thinktrader.net/nativeApi/xttrader.html)
- [大 QMT 文档](https://dict.thinktrader.net/innerApi/start_now.html)

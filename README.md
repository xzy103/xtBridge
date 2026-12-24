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

    复制输出的内核引导代码，粘贴到大 QMT (Python 3.12) 新建的空白 Python 策略中，填写资金账号 `ACCOUNT_IDS`，保存后在实盘页启动并设置为随软件自启。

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
- **xtquant**：miniQMT 所使用的库，只能在 Windows 环境运行，包含两部分：
  - 用于账户交易的 `xttrader`，必须依赖 miniQMT 服务才能使用
  - 获取行情数据的 `xtdata` 两部分，在大 QMT 和 miniQMT 模式下均能使用
- **内核**：粘贴到大 QMT 的作为策略启动的引导脚本（及其挂载的运行时），内核会启动一个 HTTP/SSE 服务，接收适配器的指令来执行大 QMT 命令。
- **适配器**：连接 miniQMT 代码与大 QMT 内核，将原始 miniQMT 的代码“翻译”成大 QMT 指令，交由内核执行，适配器不局限于 Windows 环境。

## 03 配置项

### 3.1 大 QMT 内核引导代码配置

大 QMT 内核引导代码通过执行 `xtbridge bootstrap` 或 `xtbridge.print_bootstrap()` 获取，其顶部配置区：

- `ACCOUNT_IDS`：股票资金账号列表，支持单账号或多账号；独立纯行情内核留空 `[]`（[关于双内核](#43-跨机运行非-windows--双内核)）
- `XTBRIDGE_VERSION`：配置为 `""` 或 `"latest"` 则每次启动策略都拉取最新版内核；也可指定版本如 `"0.1.0"`
- `PORT`：本内核中启动的 HTTP/SSE 服务端口，默认 `18766`，该配置在双内核时不能相同
- `API_TOKEN`：默认留空不做鉴权，跨机建议设为强随机令牌
- `ALLOWED_IPS`：允许连接的 IP 白名单；默认 `[]` 表示仅本机可连（等价 `["127.0.0.1"]`），配置 `["0.0.0.0"]` 表示不限制来源 IP
- `READ_ONLY`：只读模式，默认 `False`；设为 `True` 时只能查询，无法报单与撤单
- 轻量风控闸门（默认 `0` 表示不限制）：
  - `MAX_ORDER_VALUE`：单笔下单金额上限（元）
  - `MAX_ORDER_VOLUME`：单笔下单股数上限
  - `MAX_ORDERS_PER_MINUTE`：每分钟下单次数上限
  - `MAX_ORDERS_PER_DAY`：当日下单总次数上限

不同模式的配置方式见 [常见运行方式](#04-常见运行方式)。

### 3.2 miniQMT 适配器连接配置

miniQMT 统一通过 `xtbridge.connect()` 配置与大 QMT 的连接，参数优先级：显式传参 > 环境变量 > 默认值。

| 参数 | 对应环境变量 | 默认值 | 含义与说明 |
| --- | --- | --- | --- |
| ip | `XTBRIDGE_IP` | `"127.0.0.1"` | 大 QMT 所在主机 IP |
| trade_port | `XTBRIDGE_TRADE_PORT` | `18766` | 大 QMT 内核网关端口 |
| data_port | `XTBRIDGE_DATA_PORT` | `None` | （见本表格后方） |
| token | `XTBRIDGE_TOKEN` | `""` | 大 QMT 中设置的鉴权令牌 |

> 关于 data_port 参数默认值 `None`：
> - 如果 miniQMT 脚本运行在 Windows，则连接时实际走 QMT 默认的 `58610`
> - 如果 miniQMT 脚本运行在 Linux / macOS，且大 QMT 侧只启动了一个内核，则复用参数 `trade_port` 的值
> - 如果 miniQMT 脚本运行在 Linux / macOS，且大 QMT 侧启动了交易和数据两个内核，则需要配置该参数且不能和 `trade_port` 相同

配置示例：

```python
import xtbridge
xtbridge.connect(ip="127.0.0.1", trade_port=18766, data_port=18767, token="xxx")
# 代码中原有的 XtQuantTrader() / xtdata.connect() / xtdata.reconnect() 无需修改，不会生效
```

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

## 05 同类项目对比

对比日期 2026-12-25，详情见：[对比详情文档](./docs/project-comparison.md)。

| 对比项 | **xtBridge** | [quant-qmt-proxy](https://github.com/liqimore/quant-qmt-proxy) | [cfquant](https://github.com/95ge/cfquant) | [Xorcerer/qmt](https://github.com/Xorcerer/qmt) |
| --- | :---: | :---: | :---: | :---: |
| 上手难度 | **很低** | 中 | 中 | 高 |
| 改造难度 | **低** | 中低 | 高 | 中 |
| 开源协议 | **MIT** | **MIT** | **MIT** | （无） |
| 原 miniQMT 代码兼容度 | **极高** | 不兼容 | 中高 | 不兼容 |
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
| 历史 K 线与分笔数据查询 | ✅ | ✅ | ✅ | ⚠️ |
| 下载历史行情 / 基础数据 | ✅ | ❌ | ⚠️ | ❌ |
| 财务报表数据查询 | ✅ | ⚠️ | ⚠️ | ❌ |
| 板块成分股 / 合约信息 | ✅ | ⚠️ | ✅ | ✅ |
| 交易日历与节假日 | ✅ | ⚠️ | ⚠️ | ✅ |
| L2 逐笔行情 | ⚠️ | ⚠️ | ⚠️ | ❌ |
| 离线模拟试跑 | ✅ | ✅ | ❌ | ❌ |
| 网页操作后台 | ❌ | ⚠️ | ✅ | ❌ |
| 手机 App 远程查看与重启 | ❌ | ❌ | ✅ | ❌ |
| 企业微信等渠道消息通知 | ❌ | ❌ | ✅ | ❌ |
| 跨语言调用 | ✅ | ✅ | ✅ | ⚠️ |
| 连通性与健康体检 | ✅ | ✅ | ✅ | ✅ |

**什么情况适合选本项目：**

- 已有成熟 miniQMT 代码，想无痛迁移到大 QMT：xtBridge 只需要改 import 就能让大 QMT 运行原有的 miniQMT 代码。
- 想将策略运行在 Linux / macOS 上：xtBridge 原生支持非 Windows 端，并支持用“双内核”把交易和行情拆开减少延迟。
- 打算基于 AI 二次开发、增加功能：xtBridge 无中间进程、模块清晰，人工审查或交给 AI 改功能都很容易。
- 只做股票交易，只希望把大 QMT 变成一个干净、无侵入、行为可预期的底层执行通道，xtBridge 的冗余复杂度最低。

## 06 项目开发指南

- **执行流**
  - 原生 xtquant 模式：miniQMT 代码 -> miniQMT 客户端
  - 改用 xtbridge 后：miniQMT 代码 -> xtbridge适配器 -> 大 QMT 内核 -> 大 QMT 交易代码
- **日志目录**：`<大QMT所在目录>\bin.x64\userdata\logs`

- [架构设计文档](docs/arch-design.md)
- [开发指南](docs/development-guide.md)：未实现的扩展功能、dry-run调试，以及如何开发本项目。
- [HTTP/SSE 协议](docs/protocol.md)：可供其它语言（Go、Rust、Node.js 等）实现 miniQMT 适配器。
- [同类项目对比详情](docs/project-comparison.md)：与常见 QMT 桥接开源项目的属性、功能对比与选择建议。

## 参考资料

- [miniQMT 文档](https://dict.thinktrader.net/nativeApi/xttrader.html)
- [大 QMT 文档](https://dict.thinktrader.net/innerApi/start_now.html)

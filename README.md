# xtBridge

**核心能力**

- **miniQMT 桥**：原有的 miniQMT 脚本仅需修改 `import` 包名称，即可通过大 QMT 执行，无需做完整迁移。
- **大 QMT 原生开发**：在外部编辑器（如 VS Code）中编写大 QMT `ContextInfo` 策略，直接运行即可热重载到大 QMT 执行和调试，无需将写好的策略手动粘贴到大 QMT 执行。

## 重要提示（必读）

- **项目作者未对所有功能在所有可能的环境/情境下做实盘测试，使用该项目的风险及造成的任何损失需自行承担。**
- miniQMT 兼容模式只适用股票账户，暂不包括：两融/信用账户、期货/期权账户、银证转账、新股申购查询、智能算法单、约券。
- 不同券商的 QMT 权限不同，功能也可能随版本更新发生变化，本项目开发使用的是中航证券 QMT。
- 本项目仅供学习，使用时须遵守法律法规。

## 00 核心概念

- **miniQMT**：启动 QMT 客户端时勾选极简模式，运行的就是 miniQMT，miniQMT 的代码在软件之外运行，自由度较高。
- **大 QMT**：启动 QMT 客户端时不勾选极简模式，运行的就是大 QMT，大 QMT 的代码只能在软件内运行，且与 miniQMT 代码不互通。
- **xtquant**：miniQMT 所使用的库，只能在 Windows 环境运行，包含两部分：
  - `xttrader`：交易模块，必须依赖 miniQMT 服务才能使用
  - `xtdata`：行情数据模块，只要启动 QMT 客户端就可以使用
- **内核**：粘贴到大 QMT 作为策略运行的引导脚本，提供 HTTP/SSE 服务，同一大 QMT 内运行多个内核需填写不同的 `PORT`。
- **miniQMT 桥接模式**：将导包区域 `xtquant` 修改为 `xtbridge` 后，实现让大 QMT 执行 miniQMT 代码的模式。
- **Native 模式**：在外部编辑器直接编写并运行标准大 QMT 策略（`ContextInfo`）的模式，支持实盘热重载、历史回测 Pull 拉取与远程断点调试，零 RPC 交易延迟并保留大 QMT 全部原生能力。

## 01 快速开始

### 安装

- 在需要运行策略代码的环境中执行

    ```bash
    pip install xtbridge
    ```

- 获取大 QMT 内核引导代码

    ```bash
    # 方式一：在命令行执行
    xtbridge bootstrap
    # 方式二：在 Python 中执行
    import xtbridge
    xtbridge.print_bootstrap()
    ```

- 在大 QMT 启动内核

    - 确保大 QMT 使用 Python 3.12
    - 新建一个空白策略（不勾选原生 Python）
    - 复制并粘贴上一步输出的**内核引导代码**
    - 填写 [参数](#02-内核引导代码配置)：资金账号 `ACCOUNT_IDS`，可选但推荐填写 `API_TOKEN`
    - 保存并在实盘页启动（勾选 `终端启动后自动运行`）
    - 支持启动多个内核，多个内核需修改 `PORT` 参数避免冲突

### miniQMT 桥接模式

只需要将原 miniQMT 代码中导包部分的 `xtquant` 替换为 `xtbridge` 即可：

```python
# form xtquant import xtdata, xttrader, xxx
form xtbridge import xtdata, xttrader, xxx

# 正常编写 miniQMT 原生代码
...
```

连接参数等更多用法见 [miniQMT 桥接模式文档]()。

### 大 QMT Native 模式

在 VS Code 等外部编辑器编写标准大 QMT 策略，在脚本顶部加两行，编写完直接运行即可：

```python
from xtbridge import native
native.run()

# 正常编写大 QMT 原生代码 (ContextInfo)
...
```

更多用法见 [Native 模式文档]()。

## 02 内核引导代码配置

```python
# 配置区域默认值
ACCOUNT_IDS = ["你的资金账号"]
XTBRIDGE_VERSION = "latest"
PORT = 18766
API_TOKEN = ""
ALLOWED_IPS = []
READ_ONLY = False
MAX_ORDER_VALUE = 0.0
MAX_ORDER_VOLUME = 0
MAX_ORDERS_PER_MINUTE = 0
MAX_ORDERS_PER_DAY = 0
```

- `ACCOUNT_IDS`：股票资金账号列表，支持多个账号（纯行情或 Native 热重载内核可留空）
- `XTBRIDGE_VERSION`：内核版本，默认 `"latest"` 每次启动拉取最新版内核，也可指定版本如 `"0.1.2"`
- `PORT`：内核服务监听端口，默认 `18766`，同时启动多个内核时不能相同
- `API_TOKEN`：鉴权密钥，默认留空，跨机访问强烈建议设为强随机令牌
- `ALLOWED_IPS`：允许连接的 IP 白名单，默认 `[]`（等价 `["127.0.0.1"]`）表示仅本机可连，配置 `["0.0.0.0"]` 表示不限制来源 IP
- `READ_ONLY`：只读模式，默认 `False`，设为 `True` 时仅允许查询，禁止报单与撤单，miniQMT 桥接模式和 Native 模式均生效
- 风控闸门，默认 `0` 表示不限制，仅 miniQMT 交易模式生效：
  - `MAX_ORDER_VALUE`：单笔下单金额上限（元）
  - `MAX_ORDER_VOLUME`：单笔下单股数上限
  - `MAX_ORDERS_PER_MINUTE`：每分钟下单次数上限
  - `MAX_ORDERS_PER_DAY`：当日下单总次数上限

修改配置后需要**重启**大 QMT 客户端才能确保生效。

## 03 同类项目对比

对比日期 2026-12-25，详情见：[对比详情文档](./docs/project-comparison.md)。

| 对比项 | **xtBridge** | [quant-qmt-proxy](https://github.com/liqimore/quant-qmt-proxy) | [cfquant](https://github.com/95ge/cfquant) | [Xorcerer/qmt](https://github.com/Xorcerer/qmt) |
| --- | :---: | :---: | :---: | :---: |
| 上手难度 | **低** | 中 | 中 | 高 |
| 改造难度 | **低** | 中低 | 高 | 中 |
| 性能与稳定性 | **高** | 中高 | **高** | 中低 |
| miniQMT 代码兼容度 | **极高** | 不兼容 | 中高 | 不兼容 |
| 跨平台支持 | **原生支持** | **支持** | 部分支持 | 不直接支持 |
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

- 已有成熟 miniQMT 代码，或习惯编写 miniQMT 脚本，想无痛迁移到大 QMT
- 希望在 VS Code 等主流编辑器中编写并直接运行原生大 QMT（`ContextInfo`）策略
- 想将策略运行在 Linux / macOS 上，且希望尽可能接近原生运行性能
- 想基于 AI 二次开发、增加功能，同时希望代码轻量、无侵入

## 04 项目开发指南

- **内核日志目录**：`<大QMT所在目录>\bin.x64\userdata\logs`
- [开发指南](docs/development-guide.md)：未实现的扩展功能、`dry-run` 仿真调试、诊断工具及本地开发流程。
- [HTTP/SSE 协议](docs/protocol.md)：可供其它语言（Go、Rust、Node.js 等）实现客户端或工具集成。

## 参考资料

- [miniQMT 文档](https://dict.thinktrader.net/nativeApi/xttrader.html)
- [大 QMT 文档](https://dict.thinktrader.net/innerApi/start_now.html)

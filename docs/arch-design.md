# xtBridge 架构设计

## 1. 定位与边界

xtBridge 提供两套平行且解耦的核心能力：

- **miniQMT 兼容适配模式（`xttrader` / `xtdata`）**：面向原有 miniQMT 实盘策略，在几乎不改业务代码的前提下（仅替换导入并调用 `xtbridge.connect()`），将 A 股股票单账号/多账号交易与跨平台 `xtdata` 行情桥接到大 QMT，并支持本地离线 `dry-run` 仿真联调；该模式暂不包含两融/信用、期货/期权交易，非 Windows 远程 `xtdata` 不支持本地文件读写、公式系统、L2 逐笔/千档及板块写入类接口。
- **Native 原生热重载模式（`xtbridge.native`）**：面向原生大 QMT（`ContextInfo`）策略开发者，支持在外部编辑器中编写单文件或多文件策略，推送至大 QMT 内核进程内原生执行与热重载，零 RPC 交易延迟，完整覆盖大 QMT 全部原生接口与交易品种（详见 [native-guide.md](native-guide.md)）。

核心模块划分：

| 模块 | 职责 |
| --- | --- |
| `src/xtbridge/_bootstrap.py` / `_doctor.py` / `__main__.py` | 内嵌大 QMT 策略引导壳模板，以及 `xtbridge bootstrap` / `doctor` / `dry-run` / `native` CLI 入口 |
| `src/xtbridge/dry_run.py` | 离线 `dry-run` 仿真大 QMT 网关（`xtbridge.dry_run()` 与 `xtbridge dry-run`），支持资金/持仓/成交模拟、仿真行情与内核重启演练 |
| `src/xtbridge/kernel/__init__.py` | 内核挂载入口：版本同步与模块重载、按端口多实例注册表、批量 `set_account()`、内置交易 API 提取与 6 类回调注入 |
| `src/xtbridge/kernel/server.py` | 纯主线程非阻塞 `HTTP/1.1 + SSE` 引擎：准入与风控校验、多账号路由与 SSE 过滤、下单/撤单流转、延迟回包、诊断与紧急控制 |
| `src/xtbridge/kernel/registry.py` | 订单注册表（按账号隔离）：号段分配、`order_id <-> order_sysid` 双向映射、重启恢复、提前撤单队列与幂等缓存 |
| `src/xtbridge/kernel/mapper.py` | 大 QMT 原始对象与 miniQMT 结构体/枚举的字段映射、哨兵清洗与券商口径适配 |
| `src/xtbridge/kernel/data_service.py` | 内核侧异步 `xtdata` 服务：专属单工作线程、查询/下载串行执行与订阅回调合批 |
| `src/xtbridge/kernel/native_runner.py` | 内核侧大 QMT 原生策略热重载引擎：多文件内存导入、免 `TYPE_CHECKING` 符号绑定、Trampoline 定时器托管、`READ_ONLY` 防护与实时日志流 |
| `src/xtbridge/kernel/audit.py` | 按日切分的只写审计日志（仅追加写入 `userdata/logs/`） |
| `src/xtbridge/_config.py` / `_state.py` | 进程级统一连接配置解析，以及跨交易/行情共用同实例的告警状态表 |
| `src/xtbridge/codec.py` | 零顶层依赖的 `XTB1` 列式二进制帧编解码与 `gzip` 压缩辅助 |
| `src/xtbridge/client.py` / `sse.py` | 线程级 HTTP Keep-Alive 客户端、下单超时防重重试、交易 SSE 消费与断线对账补发 |
| `src/xtbridge/xttrader.py` / `xttype.py` / `xtconstant.py` | 兼容 `xtquant.xttrader` 的交易客户端、回调基类、数据结构与常量 |
| `src/xtbridge/xtdata.py` / `_xtdata_remote.py` | 按操作系统路由的 `xtdata` 入口（Windows 原生直通代理 / 非 Windows 远程客户端） |
| `src/xtbridge/native/` | 大 QMT 原生代码热重载客户端、文件监听器、`xtbridge native` CLI 及 `ContextInfo` 静态类型存根 |

## 2. 总体架构与运行模型

```mermaid
flowchart LR
    subgraph External["外部策略 / 编辑器进程"]
        Config["xtbridge.connect() 统一连接配置"]
        Trader["XtQuantTrader (HTTP Keep-Alive + 交易 SSE + 回调执行器)"]
        WinData["xtbridge.xtdata (Windows 原生直通代理)"]
        RemoteData["xtbridge.xtdata (非 Windows 远程客户端 + 行情 SSE + XTB1)"]
        NativeCli["xtbridge.native (CLI watch/push/shell + Python API + 类型存根)"]
        Config -.-> Trader
        Config -.-> WinData
        Config -.-> RemoteData
    end

    subgraph QMT["大 QMT 进程 (Windows，共享主线程)"]
        subgraph TradeInst["交易实例 (配置 ACCOUNT_IDS，如 :18766)"]
            Loop1["主线程 poll_io (10ms selectors 非阻塞 HTTP/SSE + 按账号 OrderRegistry/Mapper)"]
            QmtTrade["大 QMT 内置交易 API (passorder/cancel/get_trade_detail_data + 6 类回调)"]
        end

        subgraph DataInst["独立行情实例 (ACCOUNT_IDS 留空 []，如 :18767，推荐)"]
            Loop2["主线程 poll_io (10ms selectors 非阻塞 HTTP/SSE)"]
            Worker["XtDataService 专属单工作线程 (内置 xtquant.xtdata + XTB1 编码)"]
        end

        subgraph NativeInst["Native 热重载实例 (ENABLE_NATIVE=True，建议 :18768)"]
            Loop3["主线程 poll_io (HTTP/SSE + /v1/native/*)"]
            Runner["NativeRunner (多文件内存导入 + 代理 ContextInfo + Trampoline 定时器)"]
            QmtNative["大 QMT 原生策略环境 (ContextInfo + 全部内置函数/回调)"]
        end

        NativePort["大 QMT 原生行情服务 (:58610)"]
    end

    Trader -->|"HTTP/1.1 + SSE (/v1/*)"| Loop1
    Loop1 <--> QmtTrade
    WinData -->|"本地直通 xtquant.xtdata"| NativePort
    RemoteData -->|"HTTP/1.1 + XTB1 + 行情 SSE (/v1/data/*)"| Loop2
    Loop2 <-->|"任务 / 结果 / 推送队列"| Worker
    NativeCli -->|"HTTP/1.1 + 日志 SSE (/v1/native/*)"| Loop3
    Loop3 <--> Runner
    Runner <--> QmtNative
```

### 实例角色与部署形态

内核不设额外模式参数，仅通过是否配置 `ACCOUNT_IDS` 自动决定能力集合（`capabilities`）：

- **交易实例（`ACCOUNT_IDS` 非空）**：启用交易路由与按需行情路由（`["trader", "xtdata"]`），支持单账号与多账号股票并发交易，启动时不导入 `xtquant.xtdata`，避免给纯交易场景引入额外开销。
- **独立纯行情实例（`ACCOUNT_IDS == []`）**：禁用交易路由（`["xtdata"]`），不调用 `set_account()`，启动后在后台工作线程预热 `xtquant.xtdata`，专职承接非 Windows 远程行情。
- **原生代码热重载实例（`ENABLE_NATIVE = True`，建议 `ACCOUNT_IDS == []` 且使用独立端口如 `18768`）**：在 `capabilities` 中启用 `"native"`，支持外部编辑器推送单文件/多文件大 QMT 原生策略在大 QMT 进程内原生执行。当 `ALLOWED_IPS` 允许非本机访问且 `API_TOKEN` 为空时，内核强制拒绝启用该能力。
- **共用实例告警**：当客户端 `XtQuantTrader` 与远程 `xtdata` 连接到同一 `boot_id`（或内核检测到同一实例同时存在交易与行情请求）时，客户端与内核日志均输出警告，提示拆分为独立行情实例。
- **离线 `dry-run` 仿真模式**：通过 `xtbridge.dry_run()` 或 `xtbridge dry-run` 在本地线程宿主中直接驱动真实 `KernelServer`，在无需真实 QMT 的前提下完整演练报撤单、资金持仓变化、仿真行情与内核重启断线对账；在 Python 上下文模式中会自动将 Windows 下的 `xtbridge.xtdata` 临时路由至仿真内核，并在退出时还原全部连接配置。

### 统一连接配置

客户端通过 `xtbridge.connect(ip, trade_port, data_port, token)` 声明式配置连接，状态保存在 `sys._xtbridge_config_state`，参数按「显式传参 > 环境变量（`XTBRIDGE_*`）> 默认值」解析：

- `ip` 默认 `127.0.0.1`，`trade_port` 默认 `18766`，`token` 默认 `""`。
- `data_port` 默认 `None`：Windows 走原生行情端口 `58610`；非 Windows 复用 `trade_port`，双内核部署时显式指定行情实例端口。
- 每次调用 `xtbridge.connect()` 递增配置版本号 `generation`，交易与行情客户端按需懒连接并在配置变化时自动切换目标地址；原策略遗留的 `XtQuantTrader(path, ...)`、`xtdata.connect(ip, port)` 参数自动忽略。

## 3. 关键机制

### 3.1 大 QMT 单线程非阻塞引擎与多实例隔离

大 QMT 内所有运行中的策略共享同一进程、同一 `sys` 模块与同一主线程，且交易 API 必须在主线程调用。

- **主线程事件循环**：内核不额外开启网络线程，而是通过 `ContextInfo.run_time("poll_io", "10nMilliSecond", ...)` 在主线程高频触发 `KernelServer.poll()`，以 `selectors.select(timeout=0)` 非阻塞驱动所有 HTTP/1.1 Keep-Alive 与 SSE 套接字的读写、超时维护及回调广播。
- **按端口隔离多实例**：内核实例集中注册于 `sys._xtbridge_runtimes[port]`，不依赖易在帧切换时丢失的 `ContextInfo` 动态属性。`init()` 与 `stop()` 仅关闭本策略自身或目标端口的旧实例，允许交易实例与独立行情实例在同一大 QMT 进程内并行运行。
- **引导壳职责收敛**：由 `src/xtbridge/_bootstrap.py` 提供的引导壳仅保留用户配置、缺包时调用内置 `python312/python.exe -m pip install --no-deps` 安装以及一次 `mount(globals(), ...)`。`mount()` 负责版本同步、清理 `sys.modules` 重载代码、从策略全局命名空间提取内置函数（`passorder`/`cancel`/`get_trade_detail_data`），并以普通函数形式写回 `init`/`poll_io`/`handlebar`/`stop` 及 6 个交易回调（含 `cancelError_callback`）。

### 3.2 订单号映射、重启恢复与撤单闭环

大 QMT 的 `passorder` 异步下单不返回 miniQMT 风格的数值 `order_id`，且内核无法读写本地状态文件，因此订单标识与生命周期通过以下机制闭环：

- **号段分配与 Remark 编码**：内核下单时由 `OrderRegistry` 分配递增 `order_id`，并在 `passorder` 的 `userOrderId` 参数（落入回报 `m_strRemark`）中编码为 `q{order_id}|{原order_remark}`，回报与查询时再无损还原。每次启动按当日秒数计算起始基址 `(sec_of_day + 1) * 10000`，避免未入柜台的本地废单号在重启后被复用；外部途径下的委托按 `order_sysid` 的 CRC32 映射到 `900_000_000..999_999_998` 独立号段。
- **多账号隔离与独立恢复**：每个配置账号拥有独立的 `OrderRegistry`、状态与资产/持仓去重基线，`pending_http_acks` 与撤单追踪按 `(account_id, order_id)` 隔离；各账号在达到 `ACCOUNT_STATUS_OK` 后独立完成当日委托恢复，互不阻塞。SSE 支持 `GET /v1/events?account_id=...` 按账号过滤推送与增量回放，客户端 `XtQuantTrader(..., account_ids=...)` 可按需只订阅子集账号。
- **无文件重启恢复门控**：内核启动或跨日后各账号处于未就绪状态（`registry.ready = False`），在账户状态达到 `ACCOUNT_STATUS_OK` 后自动拉取柜台当日全量委托，解析 `q{order_id}|...` 重建 `order_id <-> order_sysid` 双向映射，并将 `next_order_id` 推进到 `max(boot_base, max_own_id) + 1`。恢复完成前拒绝该账号新报单（返回 `ACCOUNT_NOT_READY`）。
- **提前撤单队列（Pending Cancel）**：`order_stock` 即时返回 `order_id` 时可能尚未拿到柜台合同号 `order_sysid`。若策略立刻撤单，内核将其暂存至 `pending_cancels`，待 `order_callback` 回推有效 `order_sysid` 时自动补发 `cancel()`；若订单已先进入终态、被拒单或等待超时（默认 10s），则广播 `cancel_error`。
- **可选同步等待回包（`sync_wait_ms`）**：下单支持即时返回（默认 `wait_ms=0`）或在服务端挂起 HTTP 响应等待柜台已报/废单回报（上限 `5000ms`），超时后返回 `wait_timeout=True` 由 SSE 续传状态。

### 3.3 下单幂等防重与交易 SSE 断线对账

- **同 `boot_id` 幂等防重**：每次报单携带唯一 `client_req_id`，内核在有界 `OrderedDict`（上限 20000 条）中维护 `waiting / accepted / rejected` 状态机。客户端遇网络断连或超时时，在确认 `boot_id` 未变的前提下携带同一 `client_req_id` 与 `expected_boot_id` 自动重发一次；若内核已重启（`boot_id` 变更），服务端返回 `BOOT_ID_MISMATCH` 拒绝重发，避免重复下单。
- **交易 SSE 增量回放与 `gap` 对账**：内核为每条交易推送分配 `{boot_id}-{seq}` 事件 ID 并写入环形缓冲（默认 2000 条），每 10s 发送注释心跳，客户端 25s 读超时触发指数退避重连并携带 `Last-Event-ID`。同 `boot_id` 且在缓冲窗口内时直接增量补发；若内核重启、跨日或事件溢出，内核在 `hello` 帧返回 `gap=true`，客户端自动查询 `/v1/orders` 与 `/v1/trades`，与本地当日状态签名基线比对并仅补发缺失事件，同时对重复到达的实时事件去重。
- **跨日自动重置**：主循环检测到本地日期变更时，自动清空注册表、幂等缓存与 SSE 缓冲，刷新 `boot_id` 并断开旧交易 SSE，促使客户端重建新交易日基线。

### 3.4 客户端回调线程模型与异步保序

`XtQuantTrader` 对齐原版 `xtquant.xttrader` 的并发与回调顺序语义：

- **三类执行器分离**：异步请求 I/O 线程池（默认 4 线程）、主推回调单线程 `executor`（串行派发委托/成交/资产/持仓/错误回调）、以及可选的宽松响应单线程 `relaxed_resp_executor`（由 `set_relaxed_response_order_enabled()` 切换）。
- **异步响应先于主推**：`order_stock_async` 与 `cancel_order_stock_async` 在发请求前将 `client_req_id` 记为 pending；若 SSE 推送的相关 `stock_order`、`stock_trade`、`order_error` 或 `cancel_error` 先于 HTTP 响应到达，客户端将其暂存，待对应异步响应回调执行后再按原顺序释放，确保策略先建立 `seq <-> order_id` 关联。

### 3.5 跨平台 `xtdata` 行情机制

- **按平台自动路由**：
  - Windows：`xtbridge.xtdata` 用 `_NativeXtDataProxy`（`types.ModuleType` 子类）包装本地 `xtquant.xtdata`，拦截 `connect`/`reconnect` 及业务调用，按 `xtbridge.connect()` 配置自动连接或切换原生行情端口。
  - 非 Windows：`xtbridge.xtdata` 导出 `_xtdata_remote`，通过 HTTP/1.1 Keep-Alive 与独立行情 SSE 对接大 QMT 内核。
- **内核专属单工作线程**：`XtDataService` 在单一 daemon 工作线程中懒加载大 QMT 内置 `xtquant.xtdata`，通过有界队列（默认 64，满时返回 `503 DATA_BUSY`）串行执行行情查询、二进制编码、压缩与历史下载，不阻塞大 QMT 主线程；客户端断连时标记排队任务取消，避免无效计算。
- **列式二进制帧 `XTB1` 与自动分片**：行情、财务、除权等 `DataFrame` / `ndarray` 载荷采用自定义 `XTB1` 帧传输（JSON 元数据树 + 连续 C 布局数值字节流 + 可选 `zlib level=1` 压缩），完整保真 `float64`/`int64`/`NaN`/`Inf`、结构化数组、`DatetimeIndex`、pandas 3.x `StringDtype` 与 tick 嵌套列表；普通 JSON 响应超过 4KB 时自动 `gzip`。客户端对大批量请求按固定批次自动分片并合并结果（行情 50 只、tick/合约详情 200 只、财务 20 只）。
- **独立行情 SSE 与订阅治理**：实时订阅走独立端点 `GET /v1/data/events?client_id=...`。大 QMT 后台 C++ 线程触发的订阅回调仅向 `SimpleQueue` 投递原始载荷，由主线程 `poll_io` 排空并按 `(client_id, sub_id, kind)` 合批推送（K 线按相同 `time` 合并，全推按标的保留最新快照），发送缓冲超限时丢帧或断开慢消费者。SSE 断连超过宽限期（默认 30s）后内核自动退订回收僵尸订阅；客户端重连收到 `hello` 后在独立线程自动重订阅全部活跃标的。

### 3.6 Native 模式（大 QMT 原生代码热重载引擎）

Native 模式是独立于 miniQMT 适配层的原生策略运行引擎，核心由内核侧 `src/xtbridge/kernel/native_runner.py` 与外部侧 `src/xtbridge/native/` 协同实现（完整用法见 [native-guide.md](native-guide.md)）：

- **显式开关与 Fail-Closed 安全准入**：内核引导脚本默认关闭 `ENABLE_NATIVE = False`；一旦开启且 `ALLOWED_IPS` 允许非本机访问但未设置 `API_TOKEN`，内核直接拒绝启用并记录原因（`/v1/native/*` 返回 `NATIVE_DISABLED`）。`READ_ONLY = True` 时同步拦截用户代码对大 QMT 原生报撤单内置函数的调用。
- **纯内存多文件导入与免 `TYPE_CHECKING` 绑定**：客户端通过 `collect_source_bundle()` 将单文件或目录源码打包推送（`/v1/native/*` 请求体上限 `4 MiB`）。内核为每个实例构造专属局部 `__import__` 钩子：既支持多文件/子包/相对导入的纯内存加载与多端口同名模块隔离（零磁盘读取，彻底绕过 `Forbidden fileIO`），又透明拦截 `from xtbridge.native import ContextInfo, passorder, ...`，运行期直接绑定为当前大 QMT 进程内的真实内置函数。
- **原子热切换、状态保留与定时器托管**：部署时先全量语法校验并在新模块空间编译执行，成功后再原子替换活跃句柄（出错时旧版本策略继续运行），常规热替换保留挂在 `ContextInfo` 上的业务状态并按需触发 `on_reload(ContextInfo)`。内核通过轻量 `_NativeContextProxy` 透传 `ContextInfo`（避免污染真实 `ContextInfo.__dict__` 引发 `__deepcopy__` 递归）：对 `run_time` 挂载永久 Trampoline 转发桩并按签名幂等去重，对 `schedule_run` 自动追踪 `key` 并在 `reinit` / `reset` 时批量调用 `cancel_schedule_run` 清理。
- **源码级日志流与异常熔断**：编译时使用本地真实路径并向内存 `linecache.cache` 同时登记原路径与 Windows `normcase` 键，确保异常堆栈含精准源码行且可在外部终端直接点击跳转；局部替换策略模块 `print` 实现双写并通过 `GET /v1/native/logs`（SSE，支持 `Last-Event-ID` 增量回放与 `boot_id` 重启自动重推）实时回传；高频回调连续异常达到阈值后自动熔断，修复并重新热重载后自动恢复。
- **后续演进预留**：远程断点调试方案见 [native-debug-design.md](native-debug-design.md)，回测 Pull 模式方案见 [native-backtest-pull.md](native-backtest-pull.md)。

### 3.7 安全准入、轻量风控与可观测性

- **基于 `ALLOWED_IPS` 的监听与白名单收敛**：移除独立的 `HOST` 配置，统一由 `ALLOWED_IPS` 决定绑定地址与来源校验：
  - 默认 `[]` 等价于 `["127.0.0.1"]`，内核仅绑定 `127.0.0.1` 且只放行回环连接；
  - 配置具体策略机 IP 列表时绑定 `0.0.0.0`，并在接受 TCP 连接时拦截非白名单来源（返回 `403 FORBIDDEN_IP`）；
  - 配置包含 `"0.0.0.0"` 表示不限制来源 IP；若同时未设置 `API_TOKEN`，大 QMT 内核启动日志、miniQMT `xtbridge.connect()` / 建连握手与 `xtbridge doctor` 均会发出安全警告（不阻止启动）。
- **协议与头校验**：统一拒绝携带浏览器 `Origin` 头的跨站请求（`403 FORBIDDEN_ORIGIN`），并在回环监听模式下校验 `Host` 头仅允许 `127.0.0.1` / `localhost` / `::1`（`403 FORBIDDEN_HOST`），防范 DNS Rebinding。除 `/v1/ping` 外全部请求校验 `X-Bridge-Token`（配置非空时恒定时间比对）与 `X-Bridge-Version`（不一致返回 `409 VERSION_MISMATCH`）；`/v1/ping` 未通过 Token 校验时仅返回版本号。
- **只读开关与轻量风控闸门**：
  - `READ_ONLY = True` 时放行全部查询，拒绝报单、撤单与一键全撤（`READ_ONLY`）；
  - 支持配置单笔金额上限（`MAX_ORDER_VALUE`，市价单自动结合最新行情/昨收估算）、单笔股数上限（`MAX_ORDER_VOLUME`）与每分钟/当日下单次数上限（`MAX_ORDERS_PER_MINUTE` / `MAX_ORDERS_PER_DAY`，幂等重试不重复计次），触发时返回 `RISK_REJECTED`；
  - 提供紧急控制端点 `POST /v1/admin/pause`（暂停/恢复新下单，期间仍允许撤单）与 `POST /v1/admin/cancel_all`（一键撤销当前全部可撤委托并把未落 sysid 订单加入提前撤单队列）。
- **诊断与只写审计**：提供 `GET /v1/health` 返回主循环耗时、SSE 客户端数、按账号明细、待撤/挂起队列、最近回调时间戳、风控计数与 `xtdata` 队列深度，配合客户端 CLI `xtbridge doctor` 一键体检；内核仅以追加模式写 `userdata/logs/xtbridge_YYYYMMDD.log`。完整 HTTP/SSE 端点与 `XTB1` 帧格式见 [protocol.md](protocol.md)。

## 4. 重要注意点

### 大 QMT 运行环境红线

- **禁止读取本地文件**：大 QMT 沙箱拦截读文件操作（包括 `open(..., 'r')`、`importlib.metadata`、`spec_from_file_location` 等，会抛 `PermissionError: Forbidden fileIO`）。内核必须保持零读文件，日志仅允许以追加模式写入 `userdata/logs/`。
- **禁止直接调用 `sys.executable`**：在大 QMT 内 `sys.executable` 指向 `XtItClient.exe`，子进程调用 Python/pip 必须定位同级目录的 `python312/python.exe`。
- **依赖与编码边界**：`src/xtbridge/kernel/`、包根及交易链路保持零第三方依赖，源码统一 UTF-8；仅通过 `src/xtbridge/_bootstrap.py` 输出并粘贴进大 QMT 策略编辑器的引导脚本内容保留 `#coding:gbk` 且须可无损编码为 GBK。敏感配置仅保留在引导壳或环境变量中。
- **回调前置与异常隔离**：交易实例必须在 `init()` 中为每个账号调用 `ContextInfo.set_account(account_id)` 才能接收交易回调；`poll_io` 与全部原生 `*_callback` 必须捕获所有异常，防止中断大 QMT 宿主循环。
- **`ContextInfo.__deepcopy__` 与 `run_time` 约束**：大 QMT 初始化后会调用 `copy.deepcopy(ContextInfo)`，严禁将引用 `ContextInfo` 自身的 bound method 或不可深拷贝对象直接写入真实 `ContextInfo.__dict__`；`ContextInfo.run_time` 会在注册时永久缓存顶层模块的函数对象引用且重复调用会叠加定时器，因此原生热重载通过代理壳 + 永久 Trampoline 桩 + 幂等签名表实现无叠加安全托管。

### 大 QMT 交易与数据口径差异

- **市价单行情预热与保护限价**：大 QMT `passorder` 对非限价单依赖内部行情缓存，内核下单前先调用 `get_full_tick` 预热；沪/北市价单未传 `price` 时，自动取合约详情中的涨/跌停价补齐保护限价。
- **可用资金冻结口径适配**：部分券商大 QMT 挂单冻结期间 `m_dAvailable` 未扣减 `m_dFrozenCash`。`mapper.map_asset` 通过对比总资产恒等式（`available + market_value` 与 `available + frozen_cash + market_value` 距 `total_asset` 的误差）自动判断是否扣减，避免对已扣减券商重复扣减。
- **C++ 极值哨兵清洗**：大 QMT 原始结构体未赋值字段可能返回 `>= 2147483647`、`DBL_MAX`、`NaN` 或 `Inf`，均在 `mapper` 层统一清洗为默认值。
- **字段映射特例**：
  - `strategy_name` 取自 `m_xtTag.m_strStrategyName`，不取 `m_strOptName`。
  - `orderError_callback` 的 `userOrderId` 位于 `passOrderInfo.strategyName`，且本地拦截时会拼接为 `{strategy_name}_&&&_q{order_id}|{remark}`，内核同时兼容两种形态解析。
  - `CAccountDetail.m_strStatus` 为中文状态字符串，内核按精确表与关键词规则归一化为 `ACCOUNT_STATUS_*` 整数常量。
  - 委托回报 `m_nOrderPriceType` 的 49/50 映射回 `LATEST_PRICE`/`FIX_PRICE`；本网关下单记录优先保留下单时的原始 `price_type`、`strategy_name` 与 `order_remark`。
- **高频主推去重**：大 QMT 的资产与持仓回调触发频繁，内核对关键数值字段做签名去重，仅在实际变化时广播 SSE。

### 多实例与运维注意

- **多实例热重载限制**：同一大 QMT 进程存在其他活跃 xtBridge 实例时，重启单个策略不会清理 `sys.modules` 或执行跨版本热切换；升级或更新本地代码前需先停止全部 xtBridge 策略实例。
- **高频行情隔离**：非 Windows 场景若执行大批量历史拉取或大范围 `subscribe_whole_quote`（超过 200 只或含市场级代码），会触发内核与客户端高负载告警，应拆分独立纯行情实例并缩小标的列表。

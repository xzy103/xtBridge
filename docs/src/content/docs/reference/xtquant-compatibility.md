---
title: xtquant 接口适配清单
description: 对照原版 xtquant 源码，逐项说明 xtBridge 对 xtdata、xttrader、回调、数据结构与常量的适配情况与行为边界。
---

本清单以原版 `xtquant`（`xtquant_250807` / `250807.1.2`）源码中的 `xtdata`、`xttrader`、`xttype`、`xtconstant` 与交易返回结构为基准，对照当前 `xtBridge` 实现逐项核对整理。

:::note[双轨架构提示]
- **`xtdata` 按运行平台路由**：**Windows** 下 `xtbridge.xtdata` 默认通过轻量代理直通本地原生 `xtquant.xtdata`，除 `connect` / `reconnect` / `disconnect` 统一改用 `xtbridge.connect()` 配置的 IP 与端口（默认 `58610`）外，其余全部原版接口无裁剪透传；**Linux / macOS**（及 `dry-run` 离线仿真）自动切换为远程模式，经 HTTP/SSE 与 `XTB1` 列式二进制帧调用大 QMT 内核内置的 `xtquant.xtdata`。
- **`xttrader` 跨平台统一桥接**：所有平台均经 HTTP/SSE 桥接大 QMT 内置交易函数（`passorder`、`cancel`、`get_trade_detail_data`）与六大交易回调，当前聚焦股票现货（`STOCK`）交易场景（支持单/多股票资金账号）。
:::

## 范围与标记

- **收录边界**：统计原版 `xtquant.xtdata` 顶层公开函数、`xtquant.xttrader.XtQuantTrader` 公开方法（含构造函数）、`XtQuantTraderCallback` 回调方法、`xtquant.xttype` 及 `xtpythonclient` 交易数据结构与 `xtconstant` 常量。不计入包内内部辅助函数、回调包装器及简写别名（如 `xtdata` 中的 `try_except`、`create_array`、`get_field_list`、`*_ori`、`subscribe_callback_wrapper*`、`getDividFactors`、`timetagToDateTime`、`gmd`/`gmd2`/`gmd3`/`gld`/`t2d`/`gsl`、`supply_history_data`、`get_stock_type`，以及 `XtQuantTrader` 中的 `common_op_*_with_seq`、`query_account_info`）；已兼容的别名在对应主接口说明中注明。
- **状态含义**：
  - ✅ **已适配**：签名与核心功能均已对齐，可直接替换原版调用。
  - 🟡 **部分适配**：核心能力可用，但连接路由、适用账号/品种范围、参数名或个别字段与原版存在明确差异。
  - ⚪ **无需适配**：仅在原生本地 `xtquant` 进程或宿主端维护场景有意义，桥接模式下无需适配且不影响正常使用。
  - ❌ **未适配**：属于实际业务功能边界，当前暂未在对应模式中实现。

## 适配总览

下表统计严格对应后文逐项清单：

| 模块 / 范围 | 条目数 | ✅ 已适配 | 🟡 部分适配 | ⚪ 无需适配 | ❌ 未适配 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `xtdata`（Windows 直通） | 112 | 110 | 2 | 0 | 0 |
| `xtdata`（远程：Linux / macOS） | 112 | 40 | 7 | 21 | 44 |
| `XtQuantTrader`（含构造函数） | 77 | 21 | 10 | 0 | 46 |
| `XtQuantTraderCallback` | 16 | 11 | 0 | 0 | 5 |
| 交易数据结构与账号对象 | 23 | 8 | 3 | 0 | 12 |
| `xtconstant` 常量 | 539 | 539 | 0 | 0 | 0 |

- **`xtdata`（Windows 直通）**：除 `connect` / `reconnect` 改用 `xtbridge.connect()` 路由外，其余全部直通本地原生 `xtquant.xtdata`。
- **`xtdata`（远程：Linux / macOS）**：经内核 HTTP/SSE + `XTB1` 转发；21 项为原生本地/运维专用无需适配，44 项为扩展行情与公式能力未实现。
- **`XtQuantTrader`（含构造函数）**：覆盖股票现货完整生命周期、查询与同步/异步报撤单；不含两融、期货/期权、约券、银证转账与算法单。
- **`XtQuantTraderCallback`**：连接与股票交易 11 项回调全部触发；其余 5 项基类保留空方法签名以兼容继承。
- **交易数据结构与账号对象**：覆盖 `xtbridge.xttype` 全部 11 个股票交易对象（含 `XtAccountInfo`）。
- **`xtconstant` 常量**：与原版 `xtquant.xtconstant` 1:1 完全对齐。

## `xtdata` 行情模块

本节逐项列出**远程模式（Linux / macOS 及 `dry-run`）**的适配情况。若策略运行在 **Windows** 且未启用 `dry-run`，`xtbridge.xtdata` 会直接代理到本地原生 `xtquant.xtdata`（包含 `QuoteServer` 类及以下远程未适配的全部接口），仅 `connect` / `reconnect` 统一使用 `xtbridge.connect()` 配置的主机与行情端口。

:::note[底层数据权限依赖]
远程模式由大 QMT 内核后台工作线程直接调用宿主内置 `xtquant.xtdata`，接口实际能否返回数据仍取决于大 QMT 终端版本与账号行情权限。
:::

### 连接与运行控制

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `connect` | 连接行情数据服务 | 🟡 部分适配 | Windows 与远程模式均忽略入参 `ip` / `port`，统一使用 `xtbridge.connect()` 或环境变量；远程模式探测 `/v1/ping` 并返回 `RemoteXtData` 实例。 |
| `reconnect` | 断开并重新连接行情服务 | 🟡 部分适配 | 同 `connect`，断开当前连接并按 `xtbridge.connect()` 最新配置重连。 |
| `disconnect` | 断开行情连接并清理资源 | ✅ 已适配 | 远程模式退订本客户端活跃订阅，关闭行情 SSE、回调线程池与 HTTP 客户端。 |
| `hello` | 打印连接成功欢迎信息 | ✅ 已适配 | 支持模块级开关 `xtdata.enable_hello = False` 关闭打印。 |
| `run` | 阻塞线程以维持行情回调 | 🟡 部分适配 | 远程模式循环等待维持 SSE 回调（按 `Ctrl+C` 退出），不复刻原生断线时抛异常退出循环的行为。 |
| `get_client` | 获取底层行情客户端对象 | ⚪ 无需适配 | 原生本地 C++ BSON 客户端句柄；桥接模式走 HTTP/SSE，不存在该对象。 |
| `get_quote_server_config` | 获取行情服务器连接配置 | ⚪ 无需适配 | 上游行情连接由 Windows 宿主大 QMT 维护，远程客户端无需管理。 |
| `get_quote_server_status` | 获取全局行情连接状态 | ⚪ 无需适配 | 桥接链路健康状态由 `xtbridge doctor` 与 `/v1/health` 替代。 |
| `show_quote_server_status` | 查看各行情键对应服务地址 | ⚪ 无需适配 | 仅原生直连上游行情节点时有意义。 |
| `watch_quote_server_status` | 监听全局行情连接状态变化 | ⚪ 无需适配 | 仅原生直连上游行情节点时有意义。 |
| `fetch_quote_server_from_config` | 从配置文件读取行情服务器地址 | ⚪ 无需适配 | 依赖本机 `userdata_mini/users/xtquoterconfig.xml`，远端机器无此文件。 |
| `watch_xtquant_status` | 监听 `xtquant` 连接状态变化 | ⚪ 无需适配 | 桥接模式下连接状态由内核健康检查与 SSE 重连机制托管。 |

### 实时订阅与退订

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `subscribe_quote` | 按证券和周期订阅实时行情 | ✅ 已适配 | 经 `/v1/data/subscribe` 与独立行情 SSE 推送，支持断线自动重订阅与内核侧同 `time` K 线合批；不传 `callback` 时不建立 SSE 连接。 |
| `subscribe_quote2` | 支持复权参数的实时行情订阅 | ✅ 已适配 | 支持 `dividend_type` 参数，经 `/v1/data/subscribe`（`kind="quote2"`）转发并支持断线自动重订阅。 |
| `subscribe_whole_quote` | 订阅证券列表或全市场分笔推送 | ✅ 已适配 | 支持标的列表与市场级全推、断线重订阅；标的数超过 200 或传入市场代码时发出 `RuntimeWarning` 提示带宽压力。 |
| `unsubscribe_quote` | 按订阅号取消行情订阅 | ✅ 已适配 | 退订远端订阅，所有订阅清空后自动关闭行情 SSE；异常断连超过 30 秒宽限期由内核自动回收僵尸订阅。 |
| `get_current_connect_sub_info` | 查询当前连接的订阅信息 | ⚪ 无需适配 | 原生客户端本地订阅自省接口；桥接模式下可通过 `/v1/health` 查看 `xtdata.active_subscriptions`。 |
| `get_all_sub_info` | 查询客户端全部订阅信息 | ⚪ 无需适配 | 同上，由内核 `/v1/health` 统一暴露订阅统计。 |

### 行情与历史数据查询

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `get_full_tick` | 查询最新盘口 Tick 快照 | ✅ 已适配 | 客户端按每批 200 只自动分片请求并合并返回字典。 |
| `get_market_data_ex` | 查询扩展结构 K 线与分笔行情 | ✅ 已适配 | 按每批 50 只分片，经 `XTB1` 列式二进制帧无损传输 `DataFrame` / `ndarray`（含 `NaN` / `Inf`）。 |
| `get_market_data` | 按字段返回矩阵式历史行情 | ✅ 已适配 | 按每批 50 只分片，经 `XTB1` 传输并在客户端按字段自动 `pd.concat` 合并 K 线。 |
| `get_local_data` | 仅从本地历史库读取行情 | 🟡 部分适配 | 转发大 QMT 宿主 `get_local_data` 并经 `XTB1` 返回；远程模式忽略 `data_dir` 参数，始终读取大 QMT 宿主本地目录。 |
| `get_divid_factors` | 查询除权除息日期及因子 | ✅ 已适配 | 经 `XTB1` 无损返回除权除息 `DataFrame`。 |
| `get_main_contract` | 查询主力及历史主力合约 | ✅ 已适配 | 经 `XTB1` 转发大 QMT `get_main_contract`。 |
| `get_sec_main_contract` | 查询次主力及历史次主力合约 | ✅ 已适配 | 经 `XTB1` 转发大 QMT `get_sec_main_contract`。 |
| `get_full_kline` | 获取最新交易日全推 K 线快照 | ❌ 未适配 | 远程模式暂未实现，可改用 `get_market_data_ex` 或 `subscribe_quote`。 |
| `get_tabular_data` | 按表结构查询历史行情数据 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_trading_contract_list` | 查询主力合约可交易标的列表 | ❌ 未适配 | 远程模式暂未实现。 |

### 财务数据查询

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `get_financial_data` | 按证券与财务表查询财务数据 | ✅ 已适配 | 参数签名与原版一致（`stock_list, table_list, start_time, end_time, report_type`），按每批 20 只自动分片并经 `XTB1` 无损返回嵌套 `DataFrame` 字典。 |

### 基础信息、板块与交易日历

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `get_instrument_detail` | 查询单只合约基础详情 | ✅ 已适配 | 支持 `iscomplete` 参数。 |
| `get_instrument_detail_list` | 批量查询合约基础详情 | ✅ 已适配 | 按每批 200 只自动分片请求并合并。 |
| `get_instrument_type` | 判断合约所属证券类型 | ✅ 已适配 | 兼容别名 `get_stock_type`，支持 `variety_list` 参数。 |
| `is_stock_type` | 判断证券是否匹配指定类型标签 | ✅ 已适配 | 转发大 QMT `is_stock_type`。 |
| `get_sector_list` | 获取全部板块名称列表 | ✅ 已适配 | 经 `GET /v1/data/sector/list` 返回列表。 |
| `get_stock_list_in_sector` | 查询指定板块成分股 | ✅ 已适配 | 支持 `real_timetag` 历史成分查询参数。 |
| `get_index_weight` | 查询指数成分股权重 | ✅ 已适配 | 返回成分代码到权重的映射字典。 |
| `get_trading_dates` | 查询市场交易日毫秒时间戳列表 | ✅ 已适配 | 支持 `market`、`start_time`、`end_time`、`count`。 |
| `get_trading_calendar` | 查询指定市场交易日历 | ✅ 已适配 | 支持 `market`、`start_time`、`end_time`。 |
| `get_holidays` | 读取节假日日期列表 | ✅ 已适配 | 转发大 QMT `get_holidays`。 |
| `get_market_last_trade_date` | 查询指定市场最近交易日 | ✅ 已适配 | 转发大 QMT `get_market_last_trade_date`。 |
| `get_period_list` | 查询数据服务支持的周期列表 | ✅ 已适配 | 转发大 QMT `get_period_list`。 |
| `get_markets` | 获取全部可选市场列表 | ✅ 已适配 | 转发大 QMT `get_markets`。 |
| `get_etf_info` | 查询 ETF 申购赎回清单资料 | ✅ 已适配 | 转发大 QMT `get_etf_info`。 |
| `get_cb_info` | 查询可转债基础资料 | ✅ 已适配 | 转发大 QMT `get_cb_info`。 |
| `get_ipo_info` | 查询新股发行与申购资料 | ✅ 已适配 | 转发大 QMT `get_ipo_info`。 |
| `get_his_st_data` | 查询历史 ST 状态数据 | ✅ 已适配 | 转发大 QMT `get_his_st_data`。 |
| `get_sector_info` | 获取板块详细信息 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `create_sector_folder` | 创建自定义板块目录 | ⚪ 无需适配 | 会修改宿主大 QMT 全局板块树，多客户端桥接模式仅开放只读查询（调用抛出 `NotImplementedError`）。 |
| `create_sector` | 在指定目录下创建板块 | ⚪ 无需适配 | 同上，不开放宿主本地板块写入（调用抛出 `NotImplementedError`）。 |
| `add_sector` | 添加自定义板块及成分股 | ⚪ 无需适配 | 同上，不开放宿主本地板块写入（调用抛出 `NotImplementedError`）。 |
| `remove_stock_from_sector` | 从板块中移除指定证券 | ⚪ 无需适配 | 同上，不开放宿主本地板块写入（调用抛出 `NotImplementedError`）。 |
| `remove_sector` | 删除自定义板块 | ⚪ 无需适配 | 同上，不开放宿主本地板块写入（调用抛出 `NotImplementedError`）。 |
| `reset_sector` | 重置板块成分股列表 | ⚪ 无需适配 | 同上，不开放宿主本地板块写入（调用抛出 `NotImplementedError`）。 |
| `reset_market_trading_day_list` | 写入自定义市场交易日列表 | ⚪ 无需适配 | 属于向宿主本地行情库灌入自定义数据的维护操作，非桥接读取需求。 |
| `reset_market_stock_list` | 写入自定义市场证券列表 | ⚪ 无需适配 | 同上，属于宿主端本地自定义行情库维护操作。 |
| `push_custom_data` | 推送自定义行情数据 | ⚪ 无需适配 | 同上，属于宿主端本地自定义行情库维护操作。 |
| `get_wp_market_list` | 获取所有外盘市场列表 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_authorized_market_list` | 获取当前已授权市场列表 | ❌ 未适配 | 远程模式暂未实现。 |
| `compute_coming_trading_calendar` | 推算未来交易日历 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_trading_period` | 查询指定品种真实交易时段 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_kline_trading_period` | 查询指定品种 K 线交易时段 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_all_trading_periods` | 查询全部市场真实交易时段 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_all_kline_trading_periods` | 查询全部市场 K 线分割时段 | ❌ 未适配 | 远程模式暂未实现。 |

### 期权、可转债条款与港股队列

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `get_option_detail_data` | 查询期权合约基础资料 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_option_undl_data` | 查询期权标的基础数据 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_option_list` | 查询指定日期标的期权列表 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_his_option_list` | 查询历史某日指定品种期权列表 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_his_option_list_batch` | 批量查询历史时间段期权列表 | ❌ 未适配 | 远程模式暂未实现。 |
| `bnd_get_conversion_price` | 查询可转债转股价变动记录 | ❌ 未适配 | 远程模式暂未实现。 |
| `bnd_get_call_info` | 查询可转债赎回条款信息 | ❌ 未适配 | 远程模式暂未实现。 |
| `bnd_get_put_info` | 查询可转债回售条款信息 | ❌ 未适配 | 远程模式暂未实现。 |
| `bnd_get_amount_change` | 查询可转债剩余规模变动 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_hk_broker_dict` | 获取港股经纪商编码字典 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_broker_queue_data` | 获取港股经纪商队列数据 | ❌ 未适配 | 远程模式暂未实现。 |

### 历史与基础数据下载

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `download_history_data` | 补充单只证券历史行情 | ✅ 已适配 | 兼容别名 `supply_history_data`，支持 `incrementally` 参数。 |
| `download_history_data2` | 批量补充历史行情并回调进度 | 🟡 部分适配 | 不传 `callback` 时按每批 50 只分片请求；传入 `callback` 时客户端逐只串行请求并模拟触发 `{"finished", "total", "stockcode", "message"}` 进度回调。 |
| `download_financial_data` | 批量下载财务报表数据 | ✅ 已适配 | 按每批 20 只自动分片转发下载，支持 `incrementally`。 |
| `download_financial_data2` | 批量下载财务数据并回调进度 | 🟡 部分适配 | 客户端按标的 × 财务表逐项串行下载并触发 `{"finished", "total"}` 回调；`table_list` 为空时默认 8 张主表。 |
| `download_sector_data` | 下载行业板块分类与成分数据 | ✅ 已适配 | 转发大 QMT `download_sector_data`。 |
| `download_index_weight` | 下载指数成分权重数据 | ✅ 已适配 | 转发大 QMT `download_index_weight`。 |
| `download_holiday_data` | 下载节假日数据 | ✅ 已适配 | 支持 `incrementally` 参数。 |
| `download_cb_data` | 下载可转债基础资料 | ✅ 已适配 | 转发大 QMT `download_cb_data`。 |
| `download_etf_info` | 下载 ETF 申购赎回清单资料 | ✅ 已适配 | 转发大 QMT `download_etf_info`。 |
| `download_his_st_data` | 下载历史 ST 状态数据 | ✅ 已适配 | 转发大 QMT `download_his_st_data`。 |
| `download_history_contracts` | 下载已过期或退市合约资料 | ✅ 已适配 | 支持 `incrementally` 参数。 |
| `download_tabular_data` | 下载表格式扩展数据 | ❌ 未适配 | 远程模式暂未实现。 |

### Level2 逐笔与千档盘口

高吞吐 Level2 逐笔与千档盘口建议在 Windows 直通模式或大 QMT Native 模式下使用，远程模式暂未实现：

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `get_l2_quote` | 查询 Level2 实时行情 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `get_l2_order` | 查询 Level2 逐笔委托 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `get_l2_transaction` | 查询 Level2 逐笔成交 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `subscribe_l2thousand` | 订阅千档盘口数据 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `subscribe_l2thousand_queue` | 订阅千档盘口委托队列 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `get_l2thousand_queue` | 查询千档盘口委托队列 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `get_transactioncount` | 获取大单统计数据 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_fullspeed_orderbook` | 获取全速盘口数据 | ❌ 未适配 | 远程模式暂未实现。 |
| `get_order_rank` | 查询委托在千档队列中的排名 | ❌ 未适配 | 远程模式暂未实现。 |

### 自定义公式与因子引擎

依赖大 QMT / 投研端内置公式引擎；外部 Python 策略一般直接用 `pandas` / `numpy` 计算指标，或改用 [大 QMT Native 模式](../../guides/qmt-native/)，远程模式暂未实现：

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `create_formula` | 创建自定义公式策略 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `import_formula` | 从文件导入公式策略 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `del_formula` | 删除指定公式策略 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `get_formulas` | 查询全部已注册公式策略 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `subscribe_formula` | 订阅公式模型计算结果 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `get_formula_result` | 按请求号获取公式计算结果 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `bind_formula` | 为已订阅公式绑定回调函数 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `unsubscribe_formula` | 退订指定公式计算 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `call_formula` | 同步执行指定公式模型 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `gen_factor_index` | 生成因子指数扩展数据 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `generate_index_data` | 批量计算模型因子并输出文件 | ❌ 未适配 | 远程模式暂未实现（调用抛出 `NotImplementedError`）。 |
| `get_tabular_formula` | 表结构公式因子查询 | ❌ 未适配 | 远程模式暂未实现。 |

### 本地文件与时间工具

| 原版接口 | 功能说明 | 远程状态 | 适配说明 |
| --- | --- | :---: | --- |
| `datetime_to_timetag` | 日期时间字符串转毫秒时间戳 | 🟡 部分适配 | 纯本地执行，支持 8 位日期及自定义格式；第一参数名为 `dt_str`（原版为 `datetime`，位置传参完全兼容）。 |
| `timetag_to_datetime` | 毫秒时间戳转格式化日期字符串 | ✅ 已适配 | 纯本地执行，兼容别名 `timetagToDateTime`。 |
| `get_data_dir` | 获取本地行情数据目录路径 | ⚪ 无需适配 | 远端机器并无大 QMT 本地 `datadir` 目录（调用抛出 `NotImplementedError`）。 |
| `read_feather` | 读取本地 Feather 文件 | ⚪ 无需适配 | 原版为纯本地 `pyarrow.feather` 读取工具，不经 QMT 通信，策略可直接使用 `pandas` / `pyarrow`（调用抛出 `NotImplementedError`）。 |
| `write_feather` | 将 DataFrame 写入本地 Feather 文件 | ⚪ 无需适配 | 原版为纯本地 `pyarrow.feather` 写入工具，策略可直接使用 `pandas` / `pyarrow`（调用抛出 `NotImplementedError`）。 |

## `XtQuantTrader` 交易接口

以下方法属于 `xtbridge.xttrader.XtQuantTrader`，Windows、Linux 与 macOS 行为完全一致。

### 系统设置与生命周期

| 原版接口 | 功能说明 | 适配状态 | 适配说明 |
| --- | --- | :---: | --- |
| `XtQuantTrader(path, session, callback=None)` | 构造交易 API 对象并指定会话 | 🟡 部分适配 | 兼容原版位置/关键字参数（允许省略 `path` 与 `session`），额外提供关键字扩展 `account_ids`、`sync_wait_ms`、`sse_read_timeout`、`reconnect_delays`；`path` 仅作属性保留，连接目标由 `xtbridge.connect()` 决定。 |
| `register_callback` | 注册交易回调对象 | ✅ 已适配 | 注册 `XtQuantTraderCallback` 子类实例。 |
| `start` | 启动后台回调与异步 I/O 线程 | ✅ 已适配 | 初始化主回调线程、独立响应线程与异步 I/O 线程池。 |
| `connect` | 建立交易连接并返回结果 | ✅ 已适配 | 探测 `/v1/ping`（校验版本、鉴权、`trader` 能力及过滤账号），成功启动 `/v1/events` SSE 长连并返回 `0`，失败返回 `-1`。 |
| `stop` | 停止连接与后台线程 | ✅ 已适配 | 停止 SSE 消费线程、关闭 HTTP 客户端、关闭线程池并清空未完成异步请求缓存。 |
| `run_forever` | 阻塞当前线程直到手动中断 | ✅ 已适配 | 循环阻塞直到捕获 `KeyboardInterrupt`。 |
| `sleep` | 线程休眠指定秒数 | 🟡 部分适配 | 参数名为 `seconds`（原版为 `time`），按位置传参完全兼容。 |
| `set_timeout` | 设置请求超时时间 | ✅ 已适配 | `timeout > 0` 时更新底层 HTTP 客户端查询超时。 |
| `set_relaxed_response_order_enabled` | 开关主动请求的专用响应回调线程 | ✅ 已适配 | 完整实现线程切换：开启后异步报撤单响应与异步查询回调改由专用 `relaxed_resp_executor` 派发，关闭时与 SSE 推送共享主回调单线程。 |

### 股票订阅与报撤单

| 原版接口 | 功能说明 | 适配状态 | 适配说明 |
| --- | --- | :---: | --- |
| `subscribe` | 订阅资金账号的交易事件推送 | 🟡 部分适配 | 经 `/v1/subscribe` 校验账号并返回 `0` / `-1`；实际推送由 `connect()` 建立的 SSE 长连统一承载，多账号隔离需在构造 `XtQuantTrader` 时传入 `account_ids`。 |
| `unsubscribe` | 取消资金账号的交易事件订阅 | 🟡 部分适配 | 经 `/v1/subscribe` 校验账号并返回 `0` / `-1`，不中断已建立的 SSE 推送流。 |
| `order_stock` | 同步提交证券委托并返回委托编号 | 🟡 部分适配 | 支持股票现货买卖（`STOCK_BUY` / `STOCK_SELL`）及 9 种股票报价类型，支持幂等防重发、沪/北市价保护限价自动补齐及扩展参数 `sync_wait_ms`；仅支持 `STOCK` 账号，不支持两融/期货/期权/ETF 申赎。 |
| `order_stock_async` | 异步提交证券委托并返回请求序号 | 🟡 部分适配 | 后台线程提交报单并立即返回递增 `seq`，通过 `on_order_stock_async_response` 回调 `XtOrderResponse`，并保证先于同单 SSE 回报派发；适用账号与品种范围同 `order_stock`。 |
| `cancel_order_stock` | 按本地委托编号同步撤单 | ✅ 已适配 | 支持对刚报出尚未拿到 `order_sysid` 的订单自动排队并在收到 `order_callback` 后补撤；成功返回 `0`，失败返回 `-1`。 |
| `cancel_order_stock_async` | 按本地委托编号异步撤单 | ✅ 已适配 | 返回 `seq` 并通过 `on_cancel_order_stock_async_response` 回调 `XtCancelOrderResponse`，与 `on_cancel_error` 严格保序。 |
| `cancel_order_stock_sysid` | 按市场与柜台合同号同步撤单 | 🟡 部分适配 | 透传 `market`（支持整数枚举与字符串）与 `sysid`；底层调用大 QMT `cancel(order_sysid, account_id, "STOCK", ctx)`，仅支持股票账号，市场维度不参与大 QMT 原生撤单入参。 |
| `cancel_order_stock_sysid_async` | 按市场与柜台合同号异步撤单 | 🟡 部分适配 | 返回 `seq` 并回调 `on_cancel_order_stock_async_response`；底层约束同 `cancel_order_stock_sysid`。 |

### 账号与股票查询

| 原版接口 | 功能说明 | 适配状态 | 适配说明 |
| --- | --- | :---: | --- |
| `query_account_infos` | 查询可用资金账号信息列表 | 🟡 部分适配 | 兼容别名 `query_account_info`；仅返回内核 `ACCOUNT_IDS` 中已配置的股票账号，而非大 QMT 客户端全量账号；缺失 `platform_id` / `account_classification` 时默认 `0`。 |
| `query_account_infos_async` | 异步查询资金账号信息列表 | 🟡 部分适配 | 返回 `seq` 并通过 `resp_executor` 回调 `callback(list[XtAccountInfo])`；数据范围同 `query_account_infos`。 |
| `query_account_status` | 查询资金账号登录状态列表 | ✅ 已适配 | 返回 `list[XtAccountStatus]`，自动将大 QMT 中文登录状态映射为 `ACCOUNT_STATUS_*` 常量。 |
| `query_account_status_async` | 异步查询资金账号登录状态 | ✅ 已适配 | 返回 `seq` 并回调 `callback(list[XtAccountStatus])`。 |
| `query_stock_asset` | 查询股票账号资金明细 | ✅ 已适配 | 返回 `XtAsset \| None`，自动识别并修正部分券商挂单冻结期间 `m_dAvailable` 未扣减冻结资金的口径差异。 |
| `query_stock_asset_async` | 异步查询股票账号资金明细 | ✅ 已适配 | 返回 `seq` 并回调 `callback(XtAsset \| None)`。 |
| `query_stock_order` | 按委托编号查询单笔股票委托 | ✅ 已适配 | 合并柜台当日委托与本地待报委托，返回 `XtOrder \| None`。 |
| `query_stock_orders` | 查询当日股票委托列表 | ✅ 已适配 | 支持 `cancelable_only` 过滤，合并本地待报委托并按 `(order_time, order_id)` 升序返回。 |
| `query_stock_orders_async` | 异步查询当日股票委托列表 | ✅ 已适配 | 支持 `cancelable_only`，返回 `seq` 并回调 `callback(list[XtOrder])`。 |
| `query_stock_trades` | 查询当日股票成交列表 | ✅ 已适配 | 按 `(traded_time, traded_id)` 升序返回 `list[XtTrade]`。 |
| `query_stock_trades_async` | 异步查询当日股票成交列表 | ✅ 已适配 | 返回 `seq` 并回调 `callback(list[XtTrade])`。 |
| `query_stock_position` | 查询指定证券的股票持仓 | ✅ 已适配 | 返回 `XtPosition \| None`。 |
| `query_stock_positions` | 查询股票账号全部持仓 | ✅ 已适配 | 返回 `list[XtPosition]`。 |
| `query_stock_positions_async` | 异步查询股票账号全部持仓 | ✅ 已适配 | 返回 `seq` 并回调 `callback(list[XtPosition])`。 |

### 信用（两融）查询

当前仅支持股票现货账号，以下两融查询接口均未适配：

| 原版接口 | 功能说明 | 适配状态 |
| --- | --- | :---: |
| `query_credit_detail` / `query_credit_detail_async` | 同步/异步查询信用账号资产与两融资金 | ❌ 未适配 |
| `query_stk_compacts` / `query_stk_compacts_async` | 同步/异步查询两融负债合约 | ❌ 未适配 |
| `query_credit_subjects` / `query_credit_subjects_async` | 同步/异步查询两融标的证券 | ❌ 未适配 |
| `query_credit_slo_code` / `query_credit_slo_code_async` | 同步/异步查询可融券证券及券源 | ❌ 未适配 |
| `query_credit_assure` / `query_credit_assure_async` | 同步/异步查询担保证券及折算率 | ❌ 未适配 |

### 新股、划拨、期货与其他查询

| 原版接口 | 功能说明 | 适配状态 |
| --- | --- | :---: |
| `query_new_purchase_limit` / `query_new_purchase_limit_async` | 同步/异步查询新股申购额度 | ❌ 未适配 |
| `query_ipo_data` / `query_ipo_data_async` | 同步/异步查询当日新股新债申购信息 | ❌ 未适配 |
| `fund_transfer` | 普通柜台与极速柜台资金划拨 | ❌ 未适配 |
| `secu_transfer` | 普通柜台与极速柜台股份划拨 | ❌ 未适配 |
| `query_com_fund` | 查询划拨业务普通柜台资金 | ❌ 未适配 |
| `query_com_position` | 查询划拨业务普通柜台持仓 | ❌ 未适配 |
| `query_position_statistics` | 查询期货持仓汇总统计 | ❌ 未适配 |
| `query_secu_account` | 查询账号关联股东号 | ❌ 未适配 |
| `export_data` | 导出指定业务数据文件 | ❌ 未适配 |
| `query_data` | 通过导出机制查询业务数据 | ❌ 未适配 |
| `sync_transaction_from_external` | 同步导入外部成交记录 | ❌ 未适配 |

### 约券（SMT）接口

| 原版接口 | 功能说明 | 适配状态 |
| --- | --- | :---: |
| `smt_query_quoter` | 查询约券券源与报价 | ❌ 未适配 |
| `smt_negotiate_order_async` | 异步提交库存券协商约券申请 | ❌ 未适配 |
| `smt_appointment_order_async` | 异步提交约券预约申请 | ❌ 未适配 |
| `smt_appointment_cancel_async` | 异步撤销约券预约申请 | ❌ 未适配 |
| `smt_query_order` | 查询约券委托记录 | ❌ 未适配 |
| `smt_query_compact` | 查询约券合约记录 | ❌ 未适配 |
| `smt_compact_renewal_async` | 异步申请约券合约展期 | ❌ 未适配 |
| `smt_compact_return_async` | 异步申请约券合约提前归还 | ❌ 未适配 |

### 银证转账与 CTP 内转

| 原版接口 | 功能说明 | 适配状态 |
| --- | --- | :---: |
| `bank_transfer_in` / `bank_transfer_in_async` | 同步/异步银行转证券 | ❌ 未适配 |
| `bank_transfer_out` / `bank_transfer_out_async` | 同步/异步证券转银行 | ❌ 未适配 |
| `query_bank_info` | 查询已绑定银行信息 | ❌ 未适配 |
| `query_bank_amount` | 查询银行账户余额 | ❌ 未适配 |
| `query_bank_transfer_stream` | 查询银证转账流水 | ❌ 未适配 |
| `ctp_transfer_option_to_future` / `ctp_transfer_option_to_future_async` | 同步/异步 CTP 期权转期货资金 | ❌ 未适配 |
| `ctp_transfer_future_to_option` / `ctp_transfer_future_to_option_async` | 同步/异步 CTP 期货转期权资金 | ❌ 未适配 |

### 智能算法单

| 原版接口 | 功能说明 | 适配状态 |
| --- | --- | :---: |
| `get_smart_algo_param` | 查询智能算法单参数模板 | ❌ 未适配 |
| `smart_algo_order_async` | 异步下达智能算法单 | ❌ 未适配 |
| `query_smart_algo_task` | 查询智能算法任务状态 | ❌ 未适配 |
| `cancel_smart_algo_task_async` | 异步撤销智能算法任务 | ❌ 未适配 |

## `XtQuantTraderCallback` 交易回调

`xtbridge.xttrader.XtQuantTraderCallback` 保留了原版全部 16 个回调方法签名，继承原版策略回调类时不会因缺少方法报错：

| 回调方法 | 触发说明 | 适配状态 | 适配说明 |
| --- | --- | :---: | --- |
| `on_connected` | 交易连接建立成功 | ✅ 已适配 | SSE 握手收到 `hello` 并完成初始/断线对账后触发。 |
| `on_disconnected` | 交易连接断开 | ✅ 已适配 | SSE 断连或心跳读超时（默认 `25s`）时触发；主动调用 `stop()` 退出不误触发。 |
| `on_account_status` | 资金账号状态变化 | ✅ 已适配 | 推送 `XtAccountStatus`，内核侧对连续相同状态去重。 |
| `on_stock_asset` | 股票资金变动 | ✅ 已适配 | 推送 `XtAsset`，内核侧按 5 个资金字段数值去重。 |
| `on_stock_order` | 股票委托状态更新 | ✅ 已适配 | 推送 `XtOrder`，支持断线增量回放、`gap=true` 自动对账补发与同状态防重。 |
| `on_stock_trade` | 股票新增成交回报 | ✅ 已适配 | 推送 `XtTrade`，支持断线增量回放、`gap=true` 自动对账补发与按 `traded_id` 防重。 |
| `on_stock_position` | 股票持仓变动 | ✅ 已适配 | 推送 `XtPosition`，内核侧按持仓核心字段数值去重。 |
| `on_order_error` | 报单失败或拒单 | ✅ 已适配 | 覆盖柜台拒单与大 QMT 本地拦截两种 `orderError_callback` 形态，推送 `XtOrderError`。 |
| `on_cancel_error` | 撤单失败或拒撤 | ✅ 已适配 | 覆盖撤单接口失败、订单已终态与柜台 `cancelError_callback`，推送 `XtCancelError`。 |
| `on_order_stock_async_response` | 异步报单请求反馈 | ✅ 已适配 | 推送 `XtOrderResponse`，并与同单 `on_stock_order` / `on_stock_trade` / `on_order_error` 严格保序。 |
| `on_cancel_order_stock_async_response` | 异步撤单请求反馈 | ✅ 已适配 | 推送 `XtCancelOrderResponse`，并与同单 `on_cancel_error` 严格保序。 |
| `on_smt_appointment_async_response` | 约券异步业务反馈 | ❌ 未适配 | 基类保留空方法，不会触发。 |
| `on_bank_transfer_async_response` | 银证转账异步反馈 | ❌ 未适配 | 基类保留空方法，不会触发。 |
| `on_ctp_internal_transfer_async_response` | CTP 内转异步反馈 | ❌ 未适配 | 基类保留空方法，不会触发。 |
| `on_smart_algo_order_async_response` | 智能算法单下单异步反馈 | ❌ 未适配 | 基类保留空方法，不会触发。 |
| `on_operate_smart_task_async_response` | 智能算法任务操作异步反馈 | ❌ 未适配 | 基类保留空方法，不会触发。 |

## 交易数据结构与常量

### 数据结构与账号对象（`xttype`）

下表涵盖 `xtquant.xttype` 定义的 16 个 Python 类以及 `xtpythonclient` 返回的 7 个交易结构对象（合计 23 项）：

| 对象名称 | 原版位置 | 适配状态 | 适配说明 |
| --- | --- | :---: | --- |
| `StockAccount` | `xttype` | 🟡 部分适配 | 支持 `ACCOUNT_TYPE_DICT` 全部账号类型枚举构造与哈希比较；实际交易请求内核仅受理 `STOCK` 账号。 |
| `XtAccountInfo` | `xtpythonclient` | ✅ 已适配 | 已在 `xtbridge.xttype` 提供对应对象，映射 `account_type`、`account_id`、`broker_type`、`platform_id`、`account_classification`、`login_status`。 |
| `XtAccountStatus` | `xttype` | ✅ 已适配 | 映射 `account_id`、`account_type`、`status`。 |
| `XtAsset` | `xttype` | ✅ 已适配 | 映射 `account_type`、`account_id`、`cash`、`frozen_cash`、`market_value`、`total_asset`、`fetch_balance`。 |
| `XtOrder` | `xttype` | 🟡 部分适配 | 映射 19 个核心字段，自动转换柜台报价枚举（`49 -> 5`、`50 -> 11`）并清洗 C++ 哨兵值；`secu_account` 固定为空字符串 `""`。 |
| `XtTrade` | `xttype` | 🟡 部分适配 | 映射 17 个核心字段，兼容大 QMT `m_dCommission` / `m_dComssion` 字段拼写；`secu_account` 固定为空字符串 `""`。 |
| `XtPosition` | `xttype` | ✅ 已适配 | 保留原版 15 个位置参数签名，并兼容新版附加字段 `float_profit`、`open_date`、`position_profit`。 |
| `XtOrderError` | `xttype` | ✅ 已适配 | 完整字段映射。 |
| `XtCancelError` | `xttype` | ✅ 已适配 | 完整字段映射。 |
| `XtOrderResponse` | `xttype` | ✅ 已适配 | 完整字段映射。 |
| `XtCancelOrderResponse` | `xttype` | ✅ 已适配 | 完整字段映射。 |
| `XtCreditOrder` | `xttype` | ❌ 未适配 | 两融业务对象，未提供。 |
| `XtCreditDeal` | `xttype` | ❌ 未适配 | 两融业务对象，未提供。 |
| `XtCreditDetail` | `xtpythonclient` | ❌ 未适配 | 两融业务对象，未提供。 |
| `StkCompacts` | `xtpythonclient` | ❌ 未适配 | 两融业务对象，未提供。 |
| `CreditSubjects` | `xtpythonclient` | ❌ 未适配 | 两融业务对象，未提供。 |
| `CreditSloCode` | `xtpythonclient` | ❌ 未适配 | 两融业务对象，未提供。 |
| `CreditAssure` | `xtpythonclient` | ❌ 未适配 | 两融业务对象，未提供。 |
| `PositionStatistics`（文档称 `XtPositionStatistics`） | `xtpythonclient` | ❌ 未适配 | 期货持仓统计对象，未提供。 |
| `XtSmtAppointmentResponse` | `xttype` | ❌ 未适配 | 约券业务对象，未提供。 |
| `XtBankTransferResponse` | `xttype` | ❌ 未适配 | 银证转账对象，未提供。 |
| `XtSmartAlgoOrderResponse` | `xttype` | ❌ 未适配 | 智能算法单对象，未提供。 |
| `XtOperateSmartTaskResponse` | `xttype` | ❌ 未适配 | 智能算法任务对象，未提供。 |

### 常量定义（`xtconstant`）

`xtbridge.xtconstant` 与原版 `xtquant.xtconstant` 全部 **539 个常量 1:1 完全对齐**（含账号类型、委托类型、报价类型、市场枚举与字符串、委托状态、账号状态、指令类型与状态等），策略中直接 `from xtbridge import xtconstant` 无需修改常量名。

需注意：常量全部定义并不代表交易内核受理对应业务。股票报单接口当前仅接受：

- **委托类型**：`STOCK_BUY`（`23`）、`STOCK_SELL`（`24`）。
- **报价类型**：`LATEST_PRICE`（`5`）、`FIX_PRICE`（`11`）、`MARKET_SH_CONVERT_5_CANCEL`（`42`）、`MARKET_SH_CONVERT_5_LIMIT`（`43`）、`MARKET_PEER_PRICE_FIRST`（`44`）、`MARKET_MINE_PRICE_FIRST`（`45`）、`MARKET_SZ_INSTBUSI_RESTCANCEL`（`46`）、`MARKET_SZ_CONVERT_5_CANCEL`（`47`）、`MARKET_SZ_FULL_OR_CANCEL`（`48`）。

## 行为细节与使用边界

- **沪/北市价单保护限价自动补齐**：向沪市（`.SH`）或北交所（`.BJ`）下达市价保护类报价（`42` / `43` / `44` / `45`）且 `price <= 0` 时，内核会自动读取标的最新涨停价（买）或跌停价（卖）作为保护限价，避免被柜台拒单。
- **委托编号追踪与跨日重置**：内核通过大 QMT `userOrderId`（`m_strRemark`）编码 `q{order_id}|{remark}` 关联本地单号与用户备注，并在回包及查询时自动剥离前缀还原用户原始 `order_remark`；发生换日或重启时自动刷新 `boot_id` 并清空旧日幂等缓存。
- **字段清洗与券商口径修正**：内核映射层自动将大 QMT C++ 极值哨兵（`>= 2147483647`、`> 1e100`、`NaN`、`Inf`）清洗为 `0` / `0.0`；查询资金与资金推送时通过资产恒等式自动识别部分券商挂单冻结期间 `m_dAvailable` 未扣减 `m_dFrozenCash` 的差异并修正 `cash`。
- **大 QMT 原生能力替代方案**：如果业务需要两融、期货/期权、约券、自定义公式或历史回测等桥接模式尚未覆盖的能力，可直接使用 [大 QMT Native 模式](../../guides/qmt-native/) 在外部 IDE 编写并热重载大 QMT 原生策略；如需自行扩展桥接端点，可参考 [HTTP / SSE 协议规范](../protocol/) 与 [扩展方向参考](../../development/extensions/)。

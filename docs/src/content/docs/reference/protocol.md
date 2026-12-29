---
title: HTTP / SSE 协议规范
description: xtBridge 大 QMT 内核对外暴露的 /v1/* HTTP/1.1、SSE 与 XTB1 列式二进制帧协议完整规范。
---

本文档定义 xtBridge 大 QMT 内核对外暴露的 `/v1/*` HTTP/1.1、SSE 与 `XTB1` 二进制帧协议，供跨语言客户端（Go、Rust、Java、Node.js 等）或运维脚本直接对接。

## 1. 通用约定

### 1.1 传输与请求头

- **基础协议**：`HTTP/1.1`（默认支持 `Keep-Alive`），建议客户端开启 `TCP_NODELAY`。
- **请求体与请求头限制**：常规接口请求体上限 `256 KiB`，`/v1/native/*` 路由放宽至 `4 MiB`（超限返回 `413 BODY_TOO_LARGE`）；请求头上限 `32 KiB`（超限返回 `400 INVALID_PARAM`）。
- **公共请求头**：

  | 请求头 | 是否必填 | 说明 |
  | --- | --- | --- |
  | `X-Bridge-Version` | 除 `/v1/ping` 外必填 | 客户端版本号，须与内核版本完全一致，不一致返回 `409 VERSION_MISMATCH` |
  | `X-Bridge-Token` | 内核配置 `API_TOKEN` 时必填 | 鉴权令牌，采用恒定时间比对，失败返回 `401 UNAUTHORIZED` |
  | `Content-Type` | `POST` 携带请求体时必填 | `application/json; charset=utf-8` |
  | `Accept-Encoding` | 可选 | 传入 `gzip` 时，超过 4 KiB 的远程行情 JSON 响应将自动以 `Content-Encoding: gzip` 返回 |
  | `Accept` | 远程二进制行情端点可选 | 客户端可声明 `application/x-xtbridge-frame`（服务端不校验该请求头，标注为 `XTB1` 的端点固定返回二进制帧，详见 [5.3 节](#53-xtb1-列式二进制帧格式)） |
  | `Last-Event-ID` | 交易 SSE 重连可选 | 格式 `{boot_id}-{seq}`，用于增量回放与 `gap` 判定 |

- **安全校验约束**：
  - 统一拒绝携带非空 `Origin` 头的请求（`403 FORBIDDEN_ORIGIN`），防止浏览器跨站访问。
  - 回环监听模式（默认 `ALLOWED_IPS=["127.0.0.1"]`，即仅含 `127.0.0.1`）校验 `Host` 头仅允许 `127.0.0.1`、`localhost`、`::1`（否则 `403 FORBIDDEN_HOST`）。
  - 非白名单来源 IP 在建连时直接返回 `403 FORBIDDEN_IP` 并断开连接。

### 1.2 统一响应包络

除 `XTB1` 二进制帧和 SSE 事件流外，所有 JSON 响应统一使用如下包络：

```jsonc
// 成功
{
  "ok": true,
  "data": {},
  "ts": 1735000000.123
}

// 失败
{
  "ok": false,
  "code": "READ_ONLY",
  "msg": "kernel is in read-only mode",
  "ts": 1735000000.123
}
```

### 1.3 HTTP 状态码与错误码

协议级拦截返回对应 HTTP 状态码；业务级拒绝返回 HTTP `200` 且 `ok: false`：

| 错误码 | 典型 HTTP 状态 | 含义 |
| --- | :---: | --- |
| `FORBIDDEN_IP` | 403 | 来源 IP 不在 `ALLOWED_IPS` 白名单 |
| `FORBIDDEN_ORIGIN` | 403 | 请求携带浏览器 `Origin` 头 |
| `FORBIDDEN_HOST` | 403 | `Host` 头非法或回环监听收到非本机 `Host` |
| `UNAUTHORIZED` | 401 | 缺失或错误的 `X-Bridge-Token` |
| `VERSION_MISMATCH` | 409 | `X-Bridge-Version` 与内核版本不一致 |
| `BODY_TOO_LARGE` | 413 | 请求体超过上限（常规 `256 KiB`，`/v1/native/*` 为 `4 MiB`） |
| `NOT_FOUND` | 404 | 路由不存在 |
| `DATA_BUSY` | 503 | 远程 `xtdata` 工作线程排队已满 |
| `TRADER_DISABLED` | 200 | 当前实例未配置 `ACCOUNT_IDS`（纯行情实例） |
| `INVALID_PARAM` | 200 / 400 | 参数缺失、类型错误、非法代码或委托已处于终态 |
| `ACCOUNT_MISMATCH` | 200 / 400 | `account_id` 未配置，或多账号模式下未指定 `account_id` |
| `ACCOUNT_NOT_READY` | 200 | 目标账号尚未登录成功或未完成委托映射恢复 |
| `BOOT_ID_MISMATCH` | 200 | 幂等重试时内核已重启或跨日（`expected_boot_id` 不匹配），拒绝重发 |
| `READ_ONLY` | 200 | 内核处于 `READ_ONLY=True` 只读模式，桥接模式禁止报单、撤单与全撤（Native 模式同时拦截全部写入型内置交易函数） |
| `TRADING_PAUSED` | 200 | 管理员已通过 `/v1/admin/pause` 暂停新下单 |
| `ORDER_REJECTED` | 200 | 柜台或大 QMT 本地拒单（若已分配单号，`data` 携带 `{"order_id": ...}`） |
| `QMT_API_ERROR` | 200 | 调用大 QMT 内置交易函数失败或异常 |
| `XTDATA_UNAVAILABLE` | 200 | 大 QMT 内置 `xtquant.xtdata` 加载失败 |
| `XTDATA_API_ERROR` | 200 | 调用大 QMT 内置 `xtdata` 接口异常 |
| `NATIVE_SYNTAX_ERROR` | 200 | 推送的原生策略代码存在语法错误（原子回滚，不影响旧版本运行） |
| `NATIVE_DEPLOY_ERROR` | 200 | 原生策略顶层加载/导入异常（原子回滚，不影响旧版本运行） |
| `NATIVE_INVOKE_ERROR` | 200 | 手动调用原生策略入口失败（尚未部署策略或目标函数不存在） |
| `NATIVE_DEBUG_ERROR` | 200 | 远程调试会话启动失败或尚未开启调试会话 |

## 2. 健康检查与紧急控制端点

### 2.1 `GET /v1/ping`

免鉴权与免版本校验，用于基础探活与版本协商。

- 未携带有效 `X-Bridge-Token`（且内核已配置 Token）时，仅返回 `{"version": "..."}`。
- 鉴权通过时返回完整摘要：

  ```json
  {
    "ok": true,
    "data": {
      "version": "0.2.0",
      "boot_id": "1735000000000-18766",
      "account_ids": ["8880001", "8880002"],
      "accounts_ready": {"8880001": true, "8880002": true},
      "account_statuses": {"8880001": 0, "8880002": 0},
      "capabilities": ["trader", "xtdata", "native"],
      "bind_host": "127.0.0.1",
      "insecure_open": false,
      "read_only": false,
      "native_active": false,
      "trading_paused": false,
      "trader_active": true,
      "ready": true,
      "data_ready": false,
      "uptime": 120.5,
      "poll_count": 12000,
      "sse_clients": 1,
      "data_sse_clients": 0,
      "data_subscriptions": 0,
      "last_seq": 42
    },
    "ts": 1735000120.5
  }
  ```

### 2.2 `GET /v1/health`

返回内核详细诊断快照，包含：

- 基础信息：`version`、`boot_id`、`uptime`、`capabilities`、`bind_host`、`port`、`insecure_open`、`read_only`、`trader_active`、`native_active`、`trading_paused`。
- `poll`：`count`、`last_ms`、`max_ms`。
- `trader`（纯行情实例为 `null`）：`account_ids`、`ready`、`trading_date`、`accounts`（各账号的 `status`、`ready`、`tracked_orders`、`pending_cancels`）、`sse_clients`、`sse_buffer_len`、`last_seq`、`tracked_orders`、`pending_http_acks`、`pending_cancels`、`last_callbacks`。
- `xtdata`：`ready`、`queue_depth`、`queue_max`、`active_subscriptions`、`data_sse_clients`、`grace_clients`。
- `native`：`deployed`、`generation`、`deploy_count`、`entry`、`entry_path`、`code_hash`、`files`、`callbacks`、`read_only`、`handlebar_count`、`last_deploy_ms`、`last_handlebar_ms`、`registered_run_times`、`scheduled_count`、`circuit_open`、`consecutive_errors`、`last_error`、`log_seq`、`log_sse_clients`、`debug`。

### 2.3 `POST /v1/admin/pause`

动态暂停或恢复新下单（暂停期间查询与撤单仍正常放行）。

- 请求体：`{"paused": true}`（默认 `true`）。
- 响应 `data`：`{"trading_paused": true}`。

### 2.4 `POST /v1/admin/cancel_all`

一键撤销全部或指定账号的当前可撤委托；尚未拿到 `order_sysid` 的本地待报单会自动加入提前撤单队列。

- 请求体：`{}`（撤销所有已配置账号）或 `{"account_id": "8880001"}`（仅撤销指定账号）。
- 响应 `data`：

  ```json
  {
    "total": 2,
    "cancelled": [360000001],
    "queued": [360000002],
    "failed": [],
    "by_account": {
      "8880001": {"total": 2, "cancelled": [360000001], "queued": [360000002], "failed": []}
    }
  }
  ```

## 3. 交易 HTTP 端点

以下端点仅在配置了 `ACCOUNT_IDS` 的交易实例上可用。单账号实例查询时可省略 `account_id`；**多账号实例必须显式传入 `account_id`**。

### 3.1 账户与资产查询

| 方法与路径 | 查询参数 | 响应 `data` 说明 |
| --- | --- | --- |
| `GET /v1/accounts` | 无 | 已配置全部账号的基础信息列表（`account_id`、`account_type`、`broker_type`、`platform_id`、`account_classification`、`login_status`） |
| `GET /v1/account/status` | 无 | 已配置全部账号的登录状态列表（`account_id`、`account_type`、`status`） |
| `GET /v1/asset` | `account_id` | 单个资产对象（`account_id`、`account_type`、`cash`、`frozen_cash`、`market_value`、`total_asset`、`fetch_balance`）或 `null` |
| `GET /v1/positions` | `account_id`, 可选 `stock_code` | 持仓列表（`stock_code`、`volume`、`can_use_volume`、`open_price`、`avg_price`、`market_value`、`frozen_volume`、`on_road_volume`、`yesterday_volume`、`last_price`、`profit_rate`、`float_profit`、`position_profit`、`secu_account`、`instrument_name`、`open_date`、`direction`） |
| `GET /v1/orders` | `account_id`, 可选 `order_id`, 可选 `cancelable_only=0\|1` | 合并柜台当日委托与本地待报委托的列表，按 `(order_time, order_id)` 升序 |
| `GET /v1/trades` | `account_id` | 当日成交列表，按 `(traded_time, traded_id)` 升序 |

### 3.2 `POST /v1/orders`（股票报单）

- 请求体：

  ```json
  {
    "account_id": "8880001",
    "stock_code": "600000.SH",
    "order_type": 23,
    "order_volume": 100,
    "price_type": 11,
    "price": 10.5,
    "strategy_name": "alpha_1",
    "order_remark": "entry_01",
    "client_req_id": "3f9a1c8e7d2b4f019a...",
    "expected_boot_id": "1735000000000-18766",
    "wait_ms": 0
  }
  ```

- 字段说明：
  - `stock_code`：6 位代码加 `.SH` / `.SZ` / `.BJ` 后缀。
  - `order_type`：`23`（买入 `STOCK_BUY`）、`24`（卖出 `STOCK_SELL`）。
  - `price_type`：支持 `5`（最新价）、`11`（指定限价）、`42`（上交所五档即成剩撤）、`43`（上交所五档即成剩转限）、`44`（对手方最优）、`45`（本方最优）、`46`（深交所即时成交剩余撤销）、`47`（深交所五档即成剩撤）、`48`（深交所全额成交或撤销）。
  - `client_req_id`（可选）：客户端唯一幂等键；同 `boot_id` 内重试返回相同结果且 `duplicated: true`。
  - `expected_boot_id`（可选）：网络超时重发时传入，若内核已重启或跨日则拒绝执行并返回 `BOOT_ID_MISMATCH`。
  - `wait_ms`（可选，`0..5000`）：`0` 表示即时返回；大于 `0` 时挂起 HTTP 响应等待柜台已报/废单回报，超时返回 `wait_timeout: true`。
- 成功响应 `data`：

  ```json
  {
    "order_id": 360000001,
    "order_sysid": "",
    "order_status": 49,
    "duplicated": false
  }
  ```

### 3.3 `POST /v1/orders/cancel`（撤单）

支持按本地 `order_id` 或柜台合同号 `order_sysid` 撤单；若订单刚报出尚未拿到 `order_sysid`，内核会自动写入提前撤单队列并在收到 `order_callback` 后补发撤单。

- 请求体（二选一，或同时提供）：

  ```jsonc
  {"account_id": "8880001", "order_id": 360000001, "client_req_id": "..."}
  // 或
  {"account_id": "8880001", "market": "SH", "order_sysid": "100001", "client_req_id": "..."}
  ```

- 成功响应 `data`：`{"order_id": 360000001, "order_sysid": "100001", "queued": false}`（进入提前撤单队列时 `queued: true`）。

### 3.4 `POST /v1/subscribe`

兼容 `xttrader.subscribe` / `unsubscribe` 语义：

- 请求体：`{"account_id": "8880001", "action": "subscribe"}`（`action` 为 `"subscribe"` 或 `"unsubscribe"`）。
- 响应 `data`：`{"result": 0}`。

## 4. 交易事件流（SSE）

### 4.1 `GET /v1/events`

- 响应头：`Content-Type: text/event-stream; charset=utf-8`。
- **按账号过滤（可选）**：支持通过查询参数 `account_id` 订阅指定子集，例如：
  - `GET /v1/events`：接收内核所有已配置账号的推送；
  - `GET /v1/events?account_id=8880001`：仅接收 `8880001` 的推送与增量回放；
  - `GET /v1/events?account_id=8880001,8880002`（或重复参数）：接收指定多个账号。
  - 若包含未配置账号，返回 `400 ACCOUNT_MISMATCH`。
- **心跳保活**：内核每 `10s` 发送注释帧 `: ping <unix_ts>\n\n`，建议客户端读超时设为 `25s`。

### 4.2 握手与断线对账

建连后内核立即发送首帧 `event: hello`：

```text
event: hello
data: {"version":"0.2.0","boot_id":"1735000000000-18766","last_seq":12,"gap":false,"account_ids":["8880001"],"subscribed_account_ids":["8880001"],"ready":true,"accounts_ready":{"8880001":true},"trading_date":"2026-12-24"}
```

- **增量回放**：重连时在请求头携带 `Last-Event-ID: {boot_id}-{seq}`。若 `boot_id` 一致且未超出内核环形缓冲（默认 2000 条），`gap` 为 `false`，内核在 `hello` 后自动补发缺失事件。
- **`gap=true` 对账**：若内核重启、跨日或事件溢出，内核下发 `gap: true`。客户端应先确认目标账号 `accounts_ready[aid] == true`，再调用 `GET /v1/orders` 与 `GET /v1/trades`，与本地 `(account_id, order_id)` / `(account_id, traded_id)` 状态基线比对并补发缺失回调。

### 4.3 推送事件类型

所有业务事件均带 `id: {boot_id}-{seq}`：

| 事件名 (`event`) | 说明 | 关键载荷字段 |
| --- | --- | --- |
| `account_status` | 账号登录状态变化 | `account_id`, `account_type`, `status` |
| `stock_asset` | 资金变化（数值去重） | `account_id`, `cash`, `frozen_cash`, `market_value`, `total_asset`, `fetch_balance` |
| `stock_position` | 持仓变化（数值去重） | `account_id`, `stock_code`, `volume`, `can_use_volume`, `frozen_volume`, `avg_price`, `market_value`, `last_price`, `float_profit` |
| `stock_order` | 委托状态更新 | `account_id`, `order_id`, `order_sysid`, `stock_code`, `order_type`, `order_volume`, `traded_volume`, `traded_price`, `order_status`, `status_msg`, `strategy_name`, `order_remark`, 可选 `client_req_id` |
| `stock_trade` | 成交回报 | `account_id`, `order_id`, `order_sysid`, `traded_id`, `traded_time`, `stock_code`, `order_type`, `traded_price`, `traded_volume`, `traded_amount`, `commission`, `strategy_name`, `order_remark`, 可选 `client_req_id` |
| `order_error` | 报单失败/拒单 | `account_id`, `order_id`, `error_id`, `error_msg`, `strategy_name`, `order_remark`, 可选 `client_req_id` |
| `cancel_error` | 撤单失败/超时/柜台拒撤 | `account_id`, `order_id`, `market`, `order_sysid`, `error_id`, `error_msg`, 可选 `client_req_id` |

## 5. 远程行情 `xtdata` 端点与 `XTB1` 帧格式

远程行情端点在交易实例（单内核默认模式）与纯行情实例（可选双内核模式）上均可访问。

### 5.1 行情与数据 HTTP 端点

| 方法与路径 | 返回格式 | 主要请求参数 | 对应能力 |
| --- | :---: | --- | --- |
| `POST /v1/data/full_tick` | JSON | `code_list` | 实时 Tick 快照 |
| `POST /v1/data/market_ex` | `XTB1` | `field_list`, `stock_list`, `period`, `start_time`, `end_time`, `count`, `dividend_type`, `fill_data`, `local_only` | `get_market_data_ex` / `get_local_data` |
| `POST /v1/data/market` | `XTB1` | 同上（无 `local_only`） | `get_market_data` |
| `POST /v1/data/instrument_detail` | JSON | `stock_code` 或 `stock_list`, `iscomplete` | 单个或批量合约详情 |
| `POST /v1/data/instrument_type` | JSON | `stock_code`, `variety_list` | 标的类型判断 |
| `GET /v1/data/sector/list` | JSON | 无 | 全部板块列表 |
| `POST /v1/data/sector/stocks` | JSON | `sector_name`, `real_timetag` | 板块成分股 |
| `POST /v1/data/trading_dates` | JSON | `op` (`trading_dates` / `trading_calendar` / `holidays` / `last_trade_date`), `market`, `start_time`, `end_time`, `count` | 交易日、日历与节假日 |
| `POST /v1/data/divid_factors` | `XTB1` | `stock_code`, `start_time`, `end_time` | 除权除息因子 |
| `POST /v1/data/financial` | `XTB1` | `stock_list`, `table_list`, `start_time`, `end_time`, `report_type` | 财务报表数据 |
| `POST /v1/data/index_weight` | JSON | `index_code` | 指数成分权重 |
| `POST /v1/data/meta` | JSON / `XTB1` | `op` (`etf_info`, `cb_info`, `ipo_info`, `his_st_data`, `period_list`, `markets`, `is_stock_type`, `main_contract`, `sec_main_contract`) | 元数据与主力合约（主力合约返回 `XTB1`） |
| `POST /v1/data/download` | JSON / `XTB1` | `op` (`history`, `history2`, `financial`, `sector`, `index_weight`, `holiday`, `cb`, `etf_info`, `his_st`, `history_contracts`) | 历史与基础数据下载（`history2` 返回 `XTB1`） |
| `POST /v1/data/subscribe` | JSON | `client_id`, `kind` (`quote` / `quote2` / `whole_quote`), `need_callback` 及对应标的参数 | 注册实时行情订阅，返回 `{"sub_id": ...}` |
| `POST /v1/data/unsubscribe` | JSON | `client_id`, `sub_id` | 取消实时行情订阅 |

时间参数（`start_time` / `end_time`）支持字符串或 `{"__dt__": "2026-12-24T09:30:00"}` 形式传递 `datetime`。

### 5.2 独立行情事件流

`GET /v1/data/events?client_id=<id>`

- 响应头：`Content-Type: text/event-stream; charset=utf-8`。
- `client_id` 为必填客户端唯一标识；同一 `client_id` 重连会替换旧连接。
- 建连首帧 `event: hello`，载荷：`{"version", "boot_id", "client_id", "trader_active"}`。
- 推送帧 `event: quote` 或 `event: whole_quote`，载荷：`{"sub_id": 1, "data": {...}}`（内核主线程自动合批，K 线按同 `time` 合并，全推按标的保留最新快照）。
- 若 `data_sse` 断连超过宽限期（默认 30s），内核自动退订该 `client_id` 名下的全部僵尸订阅；客户端重连收到 `hello` 后应主动重订阅。

### 5.3 `XTB1` 列式二进制帧格式

当响应头为 `Content-Type: application/x-xtbridge-frame` 时，响应体为 `XTB1` 二进制帧，用于无损高效传输 `DataFrame`、`Series`、`ndarray`、特殊浮点（`NaN`/`Inf`）及嵌套字典：

![XTB1 列式二进制帧结构](./assets/xtb1-frame.svg)

| 偏移 | 字段 | 长度 | 类型与说明 |
| --- | --- | :---: | --- |
| `0..3` | `magic` | `4 B` | 固定 ASCII 魔数 `"XTB1"` |
| `4` | `flags` | `1 B` | 压缩标志位（`bit0`: `body` 压缩，`bit1`: `header` 压缩） |
| `5..8` | `header_len` | `4 B` | 无符号 32 位大端整数（`uint32 BE`），表示 `header` 字节长度 `N` |
| `9 .. 9+N-1` | `header` | `N B` | UTF-8 JSON（`{"root": <node>}`），`flags & 0x02` 时为 `zlib` 压缩 |
| `9+N .. 末尾` | `body` | `M B` | 连续原始字节流（供 `ndarray` 按 `offset` / `nbytes` 切片），`flags & 0x01` 时为 `zlib` 压缩 |

- **标志位 (`flags`)**：
  - `0x01`：`body` 经 `zlib` 压缩（解压后按 `offset` / `nbytes` 切片读取）。
  - `0x02`：`header` 经 `zlib` 压缩（解压后为 UTF-8 JSON 对象 `{"root": <node>}`）。
- **节点编码规则（`header` 中的 JSON 树）**：
  - 原生标量（`null`、`bool`、`int`、`str`、有限 `float`）、普通 `list` 与键全为字符串且不含 `__xtb__` 的 `dict` 直接以 JSON 表示。
  - 扩展类型使用带 `"__xtb__"` 标记的 JSON 对象：

    | `"__xtb__"` 值 | 附加字段 | 说明 |
    | --- | --- | --- |
    | `"float"` | `"v": "nan" \| "inf" \| "-inf"` | 非有限浮点数 |
    | `"datetime"` / `"date"` | `"v": "<ISO-8601>"` | 日期时间或日期对象 |
    | `"bytes"` | `"v": "<latin-1>"` | 原始字节串 |
    | `"tuple"` | `"items": [...]` | 元组 |
    | `"dict"` | `"items": [[k, v], ...]` | 含非字符串键或含 `"__xtb__"` 键的字典 |
    | `"ndarray"` | `"dtype"`, `"shape"`, `"offset"`, `"nbytes"` | 连续 C 布局数值/布尔/无对象结构化数组，字节位于 `body[offset : offset+nbytes]` |
    | `"ndarray_obj"` | `"dtype"`, `"shape"`, `"items"` | 对象或字符串数组 |
    | `"dataframe"` | `"index"`, `"columns": [{"name", "data"}, ...]` | 列式表格，`index` 支持 `range` / `datetime` / `ndarray` / `values`，列 `data` 支持 `ndarray` / `datetime` / `str` / `json` |
    | `"series"` | `"name"`, `"index"`, `"data"` | 一维带索引序列 |

## 6. 大 QMT 原生代码热重载、远程调试与回测 Pull 端点

### 6.1 实盘热重载与远程调试（`/v1/native/*`）

所有统一内核实例均直接支持以下 `/v1/native/*` 端点，并与交易/行情共用同一套安全策略（`ALLOWED_IPS`、`API_TOKEN`、`Host`/`Origin` 与 `READ_ONLY`）：

| 方法与路径 | 说明 | 请求体 / 响应要点 |
| --- | --- | --- |
| `POST /v1/native/deploy` | 原子部署单文件或多文件源码包 | 请求体：`{"files": {"mod": {"path": "...", "code": "..."}}, "entry": "mod", "mode": "hot"\|"reinit", "run_init": null}`；响应返回 `generation`、`entry`、`entry_path`、`code_hash`、`files`、`mode`、`callbacks`、`hooks_called`、`hook_error`、`cancelled_schedules`、`output`、`elapsed_ms` |
| `POST /v1/native/exec` | 在当前策略与 `ContextInfo` 上下文中求值/执行片段 | 请求体：`{"code": "...", "filename": "<native-eval>"}`；响应返回 `ok`、`result`、`output`、`error`、`elapsed_ms` |
| `POST /v1/native/invoke` | 手动调用已部署策略的指定函数（如 `init` / `handlebar`） | 请求体：`{"func": "handlebar"}`；响应返回 `func`、`ok`、`result`、`error`、`elapsed_ms` |
| `GET /v1/native/status` | 查询当前已部署策略及调试状态 | 返回 `deployed`、`generation`、`deploy_count`、`entry`、`entry_path`、`code_hash`、`files`、`callbacks`、`read_only`、`handlebar_count`、`last_deploy_ms`、`last_handlebar_ms`、`registered_run_times`、`scheduled_count`、`circuit_open`、`consecutive_errors`、`last_error`、`log_seq`、`debug` |
| `POST /v1/native/reset` | 卸载当前策略并清理托管定时器 | 响应返回 `stopped`、`cancelled_schedules` |
| `GET /v1/native/logs` | 实时日志 SSE 流（支持 `Last-Event-ID: {boot_id}-n{seq}` 增量回放） | 首帧 `event: hello` 携带 `boot_id`、`gap`、`status`；日志帧 `event: log` 携带 `seq`、`level`（含 `stdout` / `snapshot` / `error` 等）、`source`、`text`、`generation`、`ts` |
| `POST /v1/native/debug/start` | 启动会话级远程调试（独立 TCP Socket） | 请求体：`{"mode": "pdb"\|"dap", "breakpoints": [{"file": "...", "line": 10}], "timeout": 60.0, "port": 0}`；返回 `session_id`、`mode`、`host`、`port`、`token`、`timeout`、`breakpoints`、`warning` |
| `POST /v1/native/debug/breakpoints` | 动态更新远程调试断点列表 | 请求体：`{"breakpoints": [{"file": "...", "line": 10, "condition": "..."}]}`；返回各断点 `verified` 状态 |
| `POST /v1/native/debug/stop` | 停止远程调试会话并恢复执行 | 清理全部断点、释放独立 Socket 并唤醒暂停中的主线程 |
| `GET /v1/native/debug/status` | 查询当前调试会话状态 | 返回 `active`、`mode`、`host`、`port`、`paused`、`client_connected`、`timeout`、`breakpoints`（调试激活时额外返回 `session_id`） |

### 6.2 历史回测 Pull 代码服务（`/v1/pull/*`）

当外部策略脚本以 `native.run(backtest=True)`（默认端口 `18766`，多内核时可指定 `port=...`）启动本地代码服务后，大 QMT 回测（`do_back_test=True` 或 `mount_pull`）反向调用外部调用侧暴露的以下 `/v1/pull/*` 端点：

| 方法与路径 | 说明 | 请求 / 响应要点 |
| --- | --- | --- |
| `GET /v1/pull/bundle` | 大 QMT `init()` 同步拉取最新源码包 | 校验可选 `X-Bridge-Token`；返回 `{"ok": true, "data": {"entry", "files", "code_hash", "ts"}}` |
| `POST /v1/pull/logs` | 大 QMT 回测批量上报日志、快照与汇总 | 请求体：`{"logs": [...], "done": false\|true, "summary": {...}}` |

## 7. 跨语言接入建议

1. **先探测再建连**：启动时先请求 `GET /v1/ping`，记录 `boot_id` 与 `account_ids`，并核对 `version` 和 `capabilities`。
2. **报单务必携带 `client_req_id`**：遇网络超时或断连重发时，携带相同的 `client_req_id` 与此前记录的 `expected_boot_id`，防止内核重启期间产生重复下单。
3. **交易状态以 SSE 为主、查询对账为辅**：保持一条长连 `GET /v1/events`（多账号场景按需带 `?account_id=...`），仅在首次建连或收到 `gap: true` 时拉取 `/v1/orders` 与 `/v1/trades` 重建基线。
4. **控制单次行情请求体量**：批量拉取多只标的 K 线或财务数据时建议按 20–50 只分片请求，避免阻塞大 QMT 后台行情工作线程。

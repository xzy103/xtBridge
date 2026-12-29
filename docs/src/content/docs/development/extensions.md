---
title: 扩展方向参考
description: 当前尚未内置的高级扩展与非股票账户能力参考，供有需要的用户或社区二次开发。
---

以下功能尚未内置于 xtBridge，若你的业务场景需要，可基于现有内核与协议自行扩展（或借助 AI 辅助实现）：

1. **Windows Named Pipe 本地传输层**
   部分券商大 QMT 沙箱若在进程内限制监听 TCP 端口，可基于 `ctypes` 调用 `kernel32.dll` 的 Windows 命名管道（`CreateNamedPipeW` / `CreateFileW`）增加可选本地 IPC 传输层，再由本机轻量转发进程对外复用现有 `/v1/*` HTTP/SSE 协议（详见 [HTTP / SSE 协议规范](../../reference/protocol/)）。
2. **两融 / 信用账户（`CREDIT`）**
   扩展信用委托 `opType` 映射，以及 `query_credit_detail`、`query_stk_compacts` 等两融查询端点。
3. **期货 / 期权账户（`FUTURE` / `STOCK_OPTION`）**
   扩展开平今昨 `opType`、`direction` / `offset_flag` 映射与期货持仓统计。
4. **其他非常用交易接口**
   银证转账（`bank_transfer_*` / `query_bank_*`）、新股申购查询（`query_new_purchase_limit` / `query_ipo_data`）、智能算法单（`*_smart_algo*`）与约券（`smt_*`）。

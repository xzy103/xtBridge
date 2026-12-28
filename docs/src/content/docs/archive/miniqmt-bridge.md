---
title: miniQMT 桥接模式（原版）
---

# miniQMT 桥接模式

**miniQMT 桥接模式**：将导包区域包名 `xtquant` 修改为 `xtbridge` 后，实现让大 QMT 执行 miniQMT 代码的模式。

基本用法：[miniQMT 桥接模式](../README.md#miniqmt-桥接模式)

## 连接参数

miniQMT 统一通过 `xtbridge.connect()` 配置与大 QMT 的连接，参数与大 QMT 内核对应，参数优先级：显式传参 > 环境变量 > 默认值。

```python
from xtbridge import xtdata, xttrader
import xtbridge

# 如果 miniQMT 代码与大 QMT 在同一台主机运行且使用默认参数，可以省略或空参
xtbridge.connect(ip="127.0.0.1", trade_port=18766, data_port=18767, token="xxx")
```

> [!NOTE]
> 代码中原有的 `XtQuantTrader()` / `xtdata.connect()` / `xtdata.reconnect()` 无需修改，不会生效。

| 参数 | 对应环境变量 | 默认值 | 含义与说明 |
| --- | --- | --- | --- |
| `ip` | `XTBRIDGE_IP` | `"127.0.0.1"` | 大 QMT 所在主机 IP |
| `trade_port` | `XTBRIDGE_TRADE_PORT` | `18766` | 大 QMT 交易内核端口 |
| `data_port` | `XTBRIDGE_DATA_PORT` | `None` | 行情端口（见下方规则） |
| `token` | `XTBRIDGE_TOKEN` | `""` | 大 QMT 中设置的鉴权令牌 |

关于 `data_port` 默认值 `None`：
- Windows 环境：自动走大 QMT 本地原生行情端口 `58610`
- Linux / macOS 默认（单内核）：自动复用 `trade_port`
- Linux / macOS 高级（双内核）：显式指定独立的数据内核端口（与 `trade_port` 不同）

## 常见运行方式

根据 `大 QMT`（简称 QMT）与 `miniQMT 代码运行环境`（简称 miniQMT）所在的位置，分为以下情况：

### 同机运行（推荐）

- 描述：QMT 和 miniQMT 都运行在同一台 Windows 主机
- [大 QMT 内核配置](../README.md#02-内核引导代码配置)：填写 `ACCOUNT_IDS`，其余保持默认或按需配置 `API_TOKEN`
- [miniQMT 配置](#连接参数)：不写或空参 `xtbridge.connect()`

### 跨机运行（Windows）

- 描述：QMT 和 miniQMT 运行在不同的 Windows 主机
- 大 QMT 内核配置：
  - `ALLOWED_IPS`：填 `["0.0.0.0"]` 或 miniQMT 所在主机 IP
  - `API_TOKEN`：推荐配置强随机令牌
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", token="<your-token>")`

### 跨机运行（非 Windows）

- 描述：QMT 运行在 Windows 主机，miniQMT 运行在 Linux / macOS，QMT 中只需启动一个内核即可同时提供交易与行情
- 大 QMT 内核配置：同 [跨机运行（Windows）](#跨机运行windows)
- miniQMT 配置：同 [跨机运行（Windows）](#跨机运行windows)

### 跨机运行（非 Windows 双内核模式）

- 描述：QMT 运行在 Windows 主机，miniQMT 运行在 Linux / macOS，将[内核引导代码](../README.md#安装)分别粘贴到两个大 QMT 策略中，分别承接交易和行情
- 交易内核配置：同 [跨机运行（Windows）](#跨机运行windows)
- 数据内核配置：同 [跨机运行（Windows）](#跨机运行windows)，但设置与交易内核不同的 `PORT`
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", data_port=<数据内核中的PORT>, token="<your-token>")`

## 关于单内核和双内核

miniQMT 的 `xtquant` 库包含两大模块：用于获取行情数据的 `xtdata` 和用于交易的 `xttrader`。

- **单内核模式（默认）**：在同一个内核中承担行情数据与交易功能。内核内部已将 `xtdata` 查询、编码与压缩放入独立后台工作线程，常规策略与一般并发下延迟与双内核基本一致，部署与维护最简单。
- **双内核模式（高级模式）**：启动两个内核分别承担交易与行情数据功能，仅在需要故障/权限/大流量隔离时按需启用。

> [!NOTE]
> 只有 miniQMT 运行在非 Windows 环境才涉及双内核问题，同一大 QMT 进程内的两个内核共享同一个 Python GIL，常规并发下无法靠双内核消除行情对交易延迟的抬升；双内核的核心价值在于故障域、权限域 与 I/O 发送缓冲隔离，适合以下场景：
> 
> 1. **多脚本共享行情与权限隔离**：多个选股、监控、因子或数据落盘脚本只连接纯数据内核> （`ACCOUNT_IDS = []`，禁用交易接口），实盘策略独立连接交易内核，避免研究脚本误操作或打满行情队列> 时影响交易入口。
> 2. **运维生命周期解耦**：需要单独重启数据内核、清理异常实时订阅或执行长耗时历史下载时，重启数据内> 核不会导致交易内核断连或触发盘中订单恢复。
> 3. **高并发连接或超大体积行情负载**：盘中存在大量并发请求、高频全推订阅或大批量长周期 K 线/财务全> 表拉取时，将大体积响应帧的发送缓冲与连接排队移出交易内核，可明显降低交易尾延迟抖动。
> 4. **交易审计日志纯净**：交易内核日志仅聚焦交易与风控记录。
> 5. **跨独立 QMT 进程或跨机部署**：将交易内核与数据内核分别部署在两个独立的 QMT 进程，可真正绕开同> 进程 Python GIL，实现计算与 I/O 的彻底隔离。
> 
> 若仅为单策略、中低频轮询、拉取常规行情后下单，多数情况直接使用单内核即可。

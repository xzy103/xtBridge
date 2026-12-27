# miniQMT 桥接模式

**miniQMT 桥接模式**：将导包区域包名 `xtquant` 修改为 `xtbridge` 后，实现让大 QMT 执行 miniQMT 代码的模式。

基本用法：[miniQMT 桥接模式](../README.md#miniqmt-桥接模式)

## 单内核与双内核

miniQMT 的 xtquant 库有两大模块：用于获取行情数据的 `xtdata` 和用于交易的 `xtquant`。

- 单内核模式：在同一个内核中承担行情数据功能与交易功能
- 双内核模式：启动两个内核分别承担行情数据功能与交易功能

> [!NOTE]
> 两个内核的引导代码完全相同，只有 [配置项](../README.md#02-内核引导代码配置) 有所差别： `HOST` 参数不能相同、数据内核的 `ACCOUNT_IDS` 可以为空。

## 连接参数

miniQMT 统一通过 `xtbridge.connect()` 配置与大 QMT 的连接，参数与大 QMT 内核对应，参数优先级：显式传参 > 环境变量 > 默认值。

```python
from xtbridge import xxx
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
- Linux / macOS 单内核：复用 `trade_port`
- Linux / macOS 双内核：需要显式配置（与 `trade_port` 不同）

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

### 跨机运行（非 Windows + 单内核）

- 描述：QMT 运行在 Windows 主机，miniQMT 运行在 Linux / macOS，QMT 中只启动一个内核
- 大 QMT 内核配置：同 [跨机运行（Windows）](#跨机运行windows)
- miniQMT 配置：同 [跨机运行（Windows）](#跨机运行windows)

### 跨机运行（非 Windows + 双内核）

如果 miniQMT 中用到了 `xtdata`，建议使用双内核：将[内核引导代码](../README.md#安装)分别粘贴到两个大 QMT 策略中，分别承接交易和行情，避免批量拉取行情影响下单延迟。

- 交易内核配置：同 [跨机运行（Windows）](#跨机运行windows)，如 `PORT = 18766`
- 数据内核配置：设置与交易内核不同的 `PORT`
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", data_port=<数据内核中的PORT>, token="<your-token>")`

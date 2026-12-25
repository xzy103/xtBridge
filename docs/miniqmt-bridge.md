### 3.2 miniQMT 适配器连接配置

miniQMT 统一通过 `xtbridge.connect()` 配置与大 QMT 的连接，参数优先级：显式传参 > 环境变量 > 默认值。

```python
from xtbridge import xxx
import xtbridge

xtbridge.connect(ip="127.0.0.1", trade_port=18766, data_port=18767, token="xxx")
```

> 如果 miniQMT 代码与大 QMT 在同一台主机运行且使用默认参数，可以省略 `xtbridge.connect()`。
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
- Linux / macOS 双内核：显式指定独立行情内核的 `PORT`（与 `trade_port` 不同）

## 04 常见运行方式

根据 `大 QMT`（简称 QMT）与 `miniQMT 代码运行环境`（简称 miniQMT）所在的位置，分为以下情况：

### 4.1 同机运行（推荐）

- 描述：QMT 和 miniQMT 都运行在同一台 Windows 主机
- [大 QMT 内核配置](#31-大-qmt-内核引导代码配置)：填写 `ACCOUNT_IDS`，其余保持默认或按需配置 `API_TOKEN`
- [miniQMT 配置](#32-miniqmt-适配器连接配置)：不写或空参 `xtbridge.connect()`

### 4.2 跨机运行（Windows）

- 描述：QMT 和 miniQMT 运行在不同的 Windows 主机
- 大 QMT 内核配置：
  - `ALLOWED_IPS`：填 `["0.0.0.0"]` 或 miniQMT 所在主机 IP
  - `API_TOKEN`：推荐配置强随机令牌
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", token="<your-token>")`

### 4.3 跨机运行（非 Windows + 双内核）

如果 miniQMT 中用到了 `xtdata`，建议使用双内核：将[内核引导代码](#01-快速开始)分别粘贴到两个大 QMT 策略中，分别承接交易和行情，避免批量拉取行情影响下单延迟。

- 交易内核配置：同 [跨机运行（Windows）](#42-跨机运行windows)，如 `PORT = 18766`
- 数据内核配置：设置与交易内核不同的 `PORT`
- miniQMT 配置：`xtbridge.connect(ip="<QMT所在的主机ip>", data_port=<数据内核中的PORT>, token="<your-token>")`

### 4.4 跨机运行（非 Windows + 单内核）

- 描述：QMT 运行在 Windows 主机，miniQMT 运行在 Linux / macOS，QMT 中只启动一个内核
- 大 QMT 内核配置：同 [跨机运行（Windows）](#42-跨机运行windows)
- miniQMT 配置：同 [跨机运行（Windows）](#42-跨机运行windows)

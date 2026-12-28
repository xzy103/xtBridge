---
title: CLI 命令参考
description: xtbridge 命令行工具子命令、参数选项、环境变量与退出码完整参考。
---

安装 `xtbridge` 后，可使用 `xtbridge` 命令行工具完成内核引导脚本生成、连通性诊断与本地离线仿真：

```bash
xtbridge <subcommand> [选项]
```

| 子命令 | 说明 |
| --- | --- |
| `xtbridge bootstrap`（或直接运行 `xtbridge`） | 打印可直接粘贴到大 QMT 的内核引导脚本 |
| `xtbridge doctor [选项]` | 检查大 QMT 内核连通性、版本一致性、安全配置与运行健康状态 |
| `xtbridge dry-run [选项]` | 启动本地离线仿真大 QMT 网关 |
| `xtbridge -h` / `--help` | 打印命令帮助信息 |

## `xtbridge bootstrap`

输出带默认配置区和自安装逻辑的 GBK 兼容大 QMT 内核引导脚本，无额外参数。

```bash
xtbridge bootstrap
```

## `xtbridge doctor`

探测交易内核与行情通道健康状态。参数优先级：**命令行传参 > 环境变量 > 内置默认值**。

```bash
xtbridge doctor [--ip IP] [--trade-port PORT] [--data-port PORT] [--token TOKEN] [--timeout SEC]
```

| 参数 | 类型 | 默认值 / 环境变量兜底 | 说明 |
| --- | --- | --- | --- |
| `--ip` | `str` | `XTBRIDGE_IP` → `127.0.0.1` | 大 QMT 主机 IP |
| `--trade-port` | `int` | `XTBRIDGE_TRADE_PORT` → `18766` | 交易内核端口 |
| `--data-port` | `int` | `XTBRIDGE_DATA_PORT` → 自动推断 | 行情端口（Windows 默认 `58610`，非 Windows 默认复用交易端口） |
| `--token` | `str` | `XTBRIDGE_TOKEN` → `""` | 鉴权令牌 |
| `--timeout` | `float` | `3.0`（下限钳制 `0.5`） | 单次探测超时秒数 |
| `-h` / `--help` | 标志 | — | 打印帮助并退出 |

### 退出码

| 退出码 | 含义 |
| :---: | --- |
| `0` | 诊断通过（失败项为 `0`，存在 `[WARN]` 仍返回 `0`），或执行 `-h` / `--help` |
| `1` | 存在至少 1 项 `[FAIL]`（内核探测失败或缺少所需 `trader` / `xtdata` 能力） |
| `2` | 命令行参数解析错误 |

## `xtbridge dry-run`

在独立进程中启动本地离线仿真大 QMT 网关，按 `Ctrl+C` 停止。

```bash
xtbridge dry-run [选项]
```

| 参数 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--port` | `int` | `18766` | 仿真网关监听端口 |
| `--account` | `str` | `8880001` | 资金账号；可重复传入或用逗号分隔支持多账号；传 `""` 启动纯行情模式 |
| `--cash` | `float` | `1000000` | 每个账号初始可用资金 |
| `--auto-fill` / `--no-auto-fill` | 标志 | 开启 | 报单后是否自动按委托价/参考价全部成交（可用 `--no-auto-fill` 关闭） |
| `--t-plus-one` / `--no-t-plus-one` | 标志 | 关闭 | 是否启用 A 股 T+1 可卖约束 |
| `--commission-rate` | `float` | `0.0003` | 仿真佣金费率 |
| `--token` | `str` | `""` | 鉴权令牌 |
| `--allowed-ip` | `str` | `127.0.0.1` | 来源 IP 白名单，可重复传入 |
| `--read-only` | 标志 | 关闭 | 开启只读模式（禁止报单与撤单） |

## 环境变量汇总

| 环境变量 | 适用范围 | 说明 |
| --- | --- | --- |
| `XTBRIDGE_IP` | 桥接模式 / Native Push / `doctor` | 大 QMT 主机 IP（注意：Native Pull 回测模式不继承此变量） |
| `XTBRIDGE_TRADE_PORT` | 桥接模式 / `doctor` | 交易内核端口，默认 `18766` |
| `XTBRIDGE_DATA_PORT` | 桥接模式 / `doctor` | 行情端口（Windows 默认 `58610`，非 Windows 默认复用交易端口） |
| `XTBRIDGE_NATIVE_PORT` | Native 模式 | Native 内核或 Pull 服务端口，默认 `18766` |
| `XTBRIDGE_TOKEN` | 全部模式与 `doctor` | 内核鉴权令牌 |

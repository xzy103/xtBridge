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
| `xtbridge bootstrap` | 打印可直接粘贴到大 QMT 的内核引导脚本，也可直接运行 `xtbridge` 命令 |
| `xtbridge doctor [选项]` | 检查大 QMT 内核连通性、版本一致性、安全配置与运行健康状态 |
| `xtbridge dry-run [选项]` | 启动本地离线仿真大 QMT 网关 |
| `xtbridge -v` / `--version` | 打印当前 `xtbridge` 版本号 |
| `xtbridge -h` / `--help` | 打印命令帮助信息 |

## `xtbridge bootstrap`

输出大 QMT 内核引导脚本，无额外参数，直接运行 `xtbridge` 命令效果相同。

```bash frame="terminal"
xtbridge bootstrap
```

## `xtbridge doctor`

探测大 QMT 交易内核与行情通道健康状态。基本参数与 `xtbridge.connect()` [连接参数](../../guides/miniqmt-bridge/#连接参数)相同，参数优先级：**命令行传参 > 环境变量 > 内置默认值**。

```bash
xtbridge doctor [--ip IP] [--trade-port PORT] [--data-port PORT] [--token TOKEN] [--timeout SEC]
```

| 参数 | 类型 | 对应环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `--ip` | `str` | `XTBRIDGE_IP` | `127.0.0.1` | 大 QMT 主机 IP |
| `--trade-port` | `int` | `XTBRIDGE_TRADE_PORT` | `18766` | 交易内核端口 |
| `--data-port` | `int` | `XTBRIDGE_DATA_PORT` | 视环境确定 | 行情数据端口，Windows 默认 `58610`，否则默认复用交易端口 |
| `--token` | `str` | `XTBRIDGE_TOKEN` | `""` | 鉴权令牌 |
| `--timeout` | `float` | — | `3.0` | 单次探测超时秒数（下限钳制 `0.5`） |
| `-h` / `--help` | 标志 | — | — | 打印帮助并退出 |

<h4>示例</h4>

```bash frame="terminal"
# 与大 QMT 同主机且使用内核默认配置
xtbridge doctor

# 检查跨机双内核并指定令牌与超时
xtbridge doctor --ip 192.168.1.10 --trade-port 18766 --data-port 18767 --token your-token --timeout 5
```

<h4>退出码</h4>

| 退出码 | 含义 |
| :---: | --- |
| `0` | 诊断通过（失败项为 `0`，存在 `[WARN]` 仍返回 `0`），或执行 `-h` / `--help` |
| `1` | 存在至少 1 项 `[FAIL]`（内核探测失败或缺少所需 `trader` / `xtdata` 能力） |
| `2` | 命令行参数解析错误 |

## `xtbridge dry-run`

在独立进程中启动本地离线仿真大 QMT 网关，按 `Ctrl+C` 停止，参考：[离线仿真](../../guides/dry-run/)。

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

<h4>示例</h4>

```bash frame="terminal"
# 多账号 + 自定义资金 + T+1 约束 + 关闭自动成交
xtbridge dry-run --port 18766 --account 8880001 --account 8880002 --cash 500000 --t-plus-one --no-auto-fill
```

## 环境变量汇总

| 环境变量 | 桥接模式 | Native Push | Native Pull | doctor | 说明 |
| --- | :---: | :---: | :---: | :---: | --- |
| `XTBRIDGE_IP` | 适用 | 适用 | 不适用 | 适用 | 大 QMT 主机 IP |
| `XTBRIDGE_TRADE_PORT` | 适用 | 不适用 | 不适用 | 适用 | 交易内核端口 |
| `XTBRIDGE_DATA_PORT` | 适用 | 不适用 | 不适用 | 适用 | 行情端口 |
| `XTBRIDGE_NATIVE_PORT` | 不适用 | 适用 | 适用 | 不适用 | Native 内核或 Pull 服务端口 |
| `XTBRIDGE_TOKEN` | 适用 | 适用 | 适用 | 适用 | 内核鉴权令牌 |

---
title: 运维诊断与排障
description: 使用 xtbridge doctor 诊断连通性与健康状态，掌握紧急风控接口、审计日志与常见问题排查方法。
---

## 诊断工具

`xtbridge doctor` 用于一键检查大 QMT 内核连通性、版本一致性、安全配置与运行指标：

```bash frame="terminal"
# 同机单内核默认端口
xtbridge doctor
# 跨机或自定义端口示例
xtbridge doctor --ip 192.168.31.100 --trade-port 18766 --data-port 18767 --token your-token
```

参数解析优先级：**命令行传参 > 环境变量 > 内置默认值**。详细参数与退出码说明见 [CLI 命令参考](../../reference/cli/)。

### 输出示例

```text
xtBridge Doctor v0.2.1 (platform=win32)
配置摘要: ip=192.168.31.100 trade_port=18766 data_port=auto token=(未设置)
  [WARN] 目标为非本机地址 (192.168.31.100) 但未配置 token，跨机实盘强烈建议开启鉴权

[1/2] 检查交易内核 (http://192.168.31.100:18766)
  [OK]   连通性与版本校验通过 (122.42ms)
  [OK]   交易内核: boot_id=1798505479242-18766 listen=0.0.0.0:18766 uptime=9443.079s capabilities=['trader', 'xtdata', 'native']
  [WARN] 交易内核 配置了 ALLOWED_IPS=['0.0.0.0'] 且未设置 API_TOKEN，任意主机均可免鉴权访问
  [INFO] 主循环: count=944207 last=0.136ms max=4.52ms
  [OK  ] 交易状态: accounts=['8880001'] ready=True sse_clients=0 orders=0 pending_cancels=0
         [OK  ] 账号 8880001: status=0 ready=True orders=0 pending_cancels=0
  [INFO] 行情服务: ready=False queue=0/64 subs=0 data_sse=0
  [INFO] 原生热重载: deployed=False entry=- gen=0 log_sse=0 circuit_open=False

[2/2] 检查行情通道
  [OK]   本地 xtquant 包已安装（Windows 原生直通模式）
  [OK]   大 QMT 原生行情端口可达 (192.168.31.100:58610, 27.63ms)

诊断完成: 失败 0 项, 警告 2 项
```

### 报告输出解读

每项检测结果以 `[OK]` / `[INFO]` / `[WARN]` / `[FAIL]` 标注：

1. **版本与配置摘要**：展示当前 `xtbridge` 版本、操作系统平台与生效的 `ip` / `trade_port` / `data_port` / `token`（脱敏）。若连接非本机地址且未配置 `token`，输出 `[WARN]`。
2. **`[1/2] 检查交易内核`**：探测 `/v1/ping` 与 `/v1/health`，输出耗时、`boot_id`、监听地址、`uptime`、`capabilities`、安全与运行告警（`insecure_open`、`read_only`、`trading_paused`）、主循环 `poll` 统计、各账号恢复状态 `ready` 与同实例行情指标。
3. **`[2/2] 检查行情通道`**：
   - **Windows**：检查本地是否已安装 `xtquant`，并对原生行情端口（`data_port` 或 `58610`）做 TCP 探测。
   - **Linux / macOS**：未指定独立 `data_port` 时确认为单内核模式；指定独立端口时探测数据内核 `/v1/ping` 与 `/v1/health`，并核验 `xtdata` 能力与 `boot_id`。
4. **汇总行**：输出 `诊断完成: 失败 <N> 项, 警告 <M> 项`（失败项为 `0` 时退出码为 `0`）。

## 紧急风控控制与审计日志

内核内置运维级紧急控制接口（需携带与常规接口一致的 `X-Bridge-Version` 与 `X-Bridge-Token` 请求头）：

- **暂停/恢复新下单**：`POST /v1/admin/pause`，请求体 `{"paused": true}`（暂停期间查询与撤单正常放行）。
- **一键全撤**：`POST /v1/admin/cancel_all`，请求体 `{}`（全账号）或 `{"account_id": "8880001"}`（指定账号），尚未回报合同号的本地待报单会自动进入提前撤单队列。
- **审计日志路径**：

  ```text
  <大QMT安装目录>\bin.x64\userdata\logs\xtbridge_YYYYMMDD.log
  ```

详细请求与响应格式见 [HTTP / SSE 协议规范](../../reference/protocol/)。

## 常见问题排查（FAQ）

| 现象 / 报错 | 常见原因 | 排查与解决方法 |
| --- | --- | --- |
| 修改引导脚本配置后不生效 | 大 QMT 进程内模块状态或监听端口未完全释放 | 重启大 QMT 客户端，再重新启动引导策略 |
| 启动引导脚本报错或语法异常 | 大 QMT 内置 Python 不是 3.12，或误勾选了“原生 Python” | 确认大 QMT 使用 Python 3.12，新建空白策略时不勾选“原生 Python”，且保留首行 `#coding:gbk` |
| 返回 `409 VERSION_MISMATCH` | 策略端与大 QMT 内核的 `xtbridge` 版本不一致 | 在策略端执行 `pip install -U xtbridge`，或将大 QMT 引导脚本中 `XTBRIDGE_VERSION` 固定为与客户端相同的版本号后重启大 QMT |
| 返回 `403 FORBIDDEN_IP` 或跨机无法连接 | 未配置 `ALLOWED_IPS` 或 Windows 防火墙拦截端口 | 在引导脚本将策略机 IP 加入 `ALLOWED_IPS`（并配 `API_TOKEN`），同时在 Windows 防火墙放行对应 `PORT` |
| 返回 `403 FORBIDDEN_ORIGIN` / `403 FORBIDDEN_HOST` | 使用浏览器直接访问，或回环监听收到非本机 `Host` 头 | 改用 Python 客户端 / `curl` / `xtbridge doctor` 探测，不要在浏览器地址栏直接请求带 `Origin` 的跨站调用 |
| 同一大 QMT 启动多个内核失败 | 多个引导策略配置了相同的 `PORT` | 为每个内核分配独立端口（如 `18766`、`18767`），策略侧分别通过 `trade_port` / `data_port` / `port` 连接 |
| 报单返回 `READ_ONLY` 或 Native 下单被拦截 | 引导脚本中 `READ_ONLY = True` | 确认联调无误后改为 `READ_ONLY = False` 并重启大 QMT |
| 交易内核 `ready = False` 或报 `ACCOUNT_NOT_READY` | 大 QMT 资金账号未登录成功，或当日委托映射尚未恢复完成 | 确认大 QMT 交易端已登录资金账号并稍等片刻，用 `xtbridge doctor` 观察各账号 `ready` 状态 |
| Native 回测模式大 QMT 拉不到代码 | 回测 Pull 服务默认仅监听 `127.0.0.1`、端口不一致，或大 QMT 引导脚本 `ALLOWED_IPS` 未唯一指定开发机 IP | 确认策略脚本以 `native.run(backtest=True)` 启动；跨机回测时显式传入 `ip="0.0.0.0"`，并在大 QMT 引导脚本 `ALLOWED_IPS` 中仅配置该开发机 IP（设为 `["0.0.0.0"]` 或多个远端 IP 时大 QMT 会回退连接 `127.0.0.1`），同时确保端口一致且防火墙放行 |

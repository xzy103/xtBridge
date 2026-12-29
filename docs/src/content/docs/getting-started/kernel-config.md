---
title: 内核配置与安全
description: 大 QMT 引导脚本参数详解、多内核端口规划与实盘安全建议。
---

通过 `xtbridge bootstrap` 输出的用于粘贴到大 QMT 的内核引导代码顶部包含以下配置项：

```python title="xtbridge_kernel.py"
ACCOUNT_IDS = ["你的资金账号"]
XTBRIDGE_VERSION = "latest"
PORT = 18766
API_TOKEN = ""
ALLOWED_IPS = ["127.0.0.1"]
READ_ONLY = False
```

:::note[配置多个内核]
支持在一个大 QMT 中启动多个内核，多个内核的 `PORT` 不能相同；跨机双内核部署时，各实例 `API_TOKEN` 应保持一致以便策略侧使用同一 `token` 连接。  
多数情况下，只需要启动一个内核就能满足需求。
:::

## 参数说明

| 参数 | 默认值 | 必填 | 说明 |
| --- | --- | :---: | --- |
| `ACCOUNT_IDS` | `["你的资金账号"]` | 交易内核必填 | 股票资金账号列表，支持多账号，如 `["8880001", "8880002"]`。纯行情内核或仅跑 Native 回测时可设为 `[]`。 |
| `XTBRIDGE_VERSION` | `"latest"` | 是 | `"latest"` 每次启动自动拉取最新版本；也可指定版本（如 `"0.2.1"`）。 |
| `PORT` | `18766` | 是 | 内核 HTTP/SSE 监听端口。运行多个内核时，各实例 `PORT` 必须不同。 |
| `API_TOKEN` | `""` | 否 | 鉴权令牌，留空表示不校验令牌；非本机访问时强烈建议设置为强随机字符串。 |
| `ALLOWED_IPS` | `["127.0.0.1"]` | 是 | 允许访问内核的来源 IP 白名单列表，默认仅本机可连；设为 `["0.0.0.0"]` 表示放开所有来源 IP。 |
| `READ_ONLY` | `False` | 否 | 只读保护开关。设为 `True` 时仅允许查询；miniQMT 桥接模式 和 Native 模式均适用。 |

:::caution[配置变更与版本对齐]
- 修改上述任意参数后，需**重启大 QMT 客户端**才能确保生效。
- 客户端与内核必须版本一致，生产环境建议将 `XTBRIDGE_VERSION` 锁定为具体版本号，避免大 QMT 重启时自动升级导致客户端不匹配。
:::

## 内核安全防护机制

除显式配置外，内核内置了多层协议级防护：

- **防浏览器跨站**：统一拒绝携带非空 `Origin` 头的请求（返回 `403 FORBIDDEN_ORIGIN`）。
- **防 DNS Rebinding**：仅监听本机回环（`ALLOWED_IPS = ["127.0.0.1"]`）时，严格校验 `Host` 头仅允许 `127.0.0.1`、`localhost`、`::1`（否则 `403 FORBIDDEN_HOST`）。
- **连接级 IP 过滤**：非白名单来源 IP 在建连时直接返回 `403 FORBIDDEN_IP` 并断开连接。
- **危险配置告警**：若配置 `ALLOWED_IPS = ["0.0.0.0"]` 且未设置 `API_TOKEN`，`/v1/health` 会标记 `insecure_open = true`，`xtbridge doctor` 会发出 `[WARN]` 提示。

## 实盘安全最佳实践

1. **先只读、后小单**：首次接入新券商或新策略时，先将引导脚本设为 `READ_ONLY = True`，确认查询、回调和日志无误后再切回 `False`。
2. **跨机必须双保险**：不要单独依赖 `ALLOWED_IPS = ["0.0.0.0"]`，跨机部署时务必配置强随机 `API_TOKEN`，并尽量把 `ALLOWED_IPS` 精确限制为策略机内网 IP（而非全放开）。
3. **版本锁定**：稳定运行的实盘环境建议固定 `XTBRIDGE_VERSION`，并在策略侧同步锁定依赖版本。
4. **关注审计日志**：内核会将启动参数、报撤单、风控拦截与关键异常追加写入大 QMT 审计日志：

   ```text
   <大QMT安装目录>\bin.x64\userdata\logs\xtbridge_YYYYMMDD.log
   ```

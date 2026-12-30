---
title: 使用示例
description: 通过完整的最小示例脚本，直观对比 miniQMT 桥接模式与大 QMT Native 模式的接入方式。
---

下面两个完整脚本实现相同的基础功能：**查询账户资金**与**获取标的最新价**。

运行前请先在大 QMT 中启动内核引导脚本（见 [快速开始](../../getting-started/quick-start/)），并将脚本中的 `ACCOUNT_ID` 替换为你的资金账号。

## miniQMT 桥接模式

将原有 miniQMT 策略导包区的 `xtquant` 替换为 `xtbridge`，按需通过 `xtbridge.connect()` 指定大 QMT 内核地址，其余交易与行情代码无需改动：

```python title="bridge_example.py" del={1-3} ins={4-10}
from xtquant import xtdata
from xtquant.xttrader import XtQuantTrader
from xtquant.xttype import StockAccount
import xtbridge
from xtbridge import xtdata
from xtbridge.xttrader import XtQuantTrader
from xtbridge.xttype import StockAccount

# 声明大 QMT 内核地址与鉴权令牌（同机使用默认端口 18766 且未设 API_TOKEN 时可省略）
xtbridge.connect(ip="127.0.0.1", trade_port=18766, token="")

ACCOUNT_ID = "8880001"
STOCK_CODE = "600000.SH"

# 1. 连接交易服务（原有 userdata_mini 路径与 session 写法可原样保留，桥接模式下不生效）
trader = XtQuantTrader(r"D:\QMT\userdata_mini", session=1)
trader.start()
trader.connect()

# 2. 查询账户信息
account = StockAccount(ACCOUNT_ID)
asset = trader.query_stock_asset(account)
print(f"可用资金: {asset.cash:.2f}，总资产: {asset.total_asset:.2f}")

# 3. 获取最新行情价格
tick = xtdata.get_full_tick([STOCK_CODE])[STOCK_CODE]
print(f"{STOCK_CODE} 最新价: {tick['lastPrice']}")

trader.stop()
```

## 大 QMT Native 模式

在 VS Code / PyCharm 中直接编写标准大 QMT（`ContextInfo`）策略时，只需在顶部引入 `xtbridge.native` 并调用 `native.run()`。直接运行该脚本即可自动推送到大 QMT 执行、保存时热重载，并将日志实时回显到本地终端：

```python title="native_example.py" ins={1-7}
from xtbridge import native

# 可选导入：提供外部 IDE 类型补全并消除红线，推送到大 QMT 后会自动绑定真实内置函数
from xtbridge.native import ContextInfo, get_trade_detail_data

# 推送策略到大 QMT 运行并监听保存热重载（同机默认配置可空参）
native.run(ip="127.0.0.1", port=18766, token="")

ACCOUNT_ID = "8880001"
STOCK_CODE = "600000.SH"


def init(ctx: ContextInfo) -> None:
    ctx.set_account(ACCOUNT_ID)

    # 1. 查询账户信息
    account = get_trade_detail_data(ACCOUNT_ID, "STOCK", "account")[0]
    print(f"可用资金: {account.m_dAvailable:.2f}，总资产: {account.m_dBalance:.2f}")

    # 2. 获取最新行情价格
    tick = ctx.get_full_tick([STOCK_CODE])[STOCK_CODE]
    print(f"{STOCK_CODE} 最新价: {tick['lastPrice']}")


def handlebar(ctx: ContextInfo) -> None:
    # 盘中每个行情周期触发，可在此编写交易信号与下单逻辑
    pass
```

在本地终端看到策略输出后，修改代码并保存即可自动触发热重载。更多关于多文件项目、历史回测与断点调试的用法见 [大 QMT Native 模式](../qmt-native/)。

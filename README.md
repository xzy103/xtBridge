<p align="center">
  <img src="docs/public/favicon.svg" width="128" height="128" alt="xtBridge 图标" />
</p>

<h1 align="center">xtBridge</h1>

<p align="center">
  <br/>
  <b>xtBridge</b> 让原有 <b>miniQMT</b>（xtquant）策略一行替换即可通过大 QMT 执行
  <br/>
  并支持在外部 IDE 直接编写、热重载、回测与断点调试 <b>大 QMT</b> 原生策略（ContextInfo）
  <br/>
</p>

<div align="center">

[![CI](https://github.com/xzy103/xtBridge/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/xzy103/xtBridge/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/xtbridge)](https://pypi.org/project/xtbridge/)
[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![License](https://img.shields.io/github/license/xzy103/xtBridge)](https://github.com/xzy103/xtBridge/blob/main/LICENSE)

</div>

<p align="center">
  <a href="https://xzy103.github.io/xtBridge/"><b>📖 项目文档</b></a> ·
  <a href="https://github.com/xzy103/xtBridge"><b>📦 项目仓库</b></a>
</p>


## 核心能力

- **miniQMT 零迁移桥接**：将 `from xtquant import ...` 改为 `from xtbridge import ...`，即可让大 QMT 执行原有 miniQMT 代码，支持 Windows 同机/跨机与 Linux/macOS 远程行情交易。
- **大 QMT 原生 IDE 开发**：在 VS Code / PyCharm 编写标准 `ContextInfo` 策略，只需在顶部调用 `native.run()`，即可享受保存热重载、多文件项目、历史回测与远程 PDB / VS Code 红点调试。
- **内置离线仿真（`dry-run`）**：无需安装或打开大 QMT 客户端，本地单行启动仿真网关，方便离线联调与自动化测试。
- **安全风控与诊断**：提供 `READ_ONLY` 只读保护、IP 白名单、令牌鉴权、审计日志与 `xtbridge doctor` 一键诊断，并开放标准 HTTP/SSE 协议供跨语言接入。

## 快速开始

```bash
# 1. 在策略环境中安装
pip install xtbridge

# 2. 获取内核引导脚本，粘贴到大 QMT 空白策略，修改参数并在实盘页启动
xtbridge bootstrap

# 3. 验证内核连通性与健康状态
xtbridge doctor
```

**miniQMT 桥接模式**

```python
from xtbridge import xtdata, xttrader, xttype, xtconstant

# 其余 miniQMT 代码保持不变
...
```

**大 QMT Native 模式**

```python
from xtbridge import native

native.run()

# 按大 QMT 原生格式编写 init / handlebar 等代码
...
```

更多配置项、多账号与双内核部署、远程调试及协议细节，请查阅 [项目文档](https://xzy103.github.io/xtBridge/getting-started/overview/)。

## 风险提示

- 项目作者未在所有券商环境与实盘情境下进行全覆盖测试，使用本项目产生的任何交易风险与损失需自行承担。
- miniQMT 桥接模式目前仅面向股票账户，暂不包括两融/信用、期货/期权、银证转账、新股申购查询、智能算法单与约券。
- 项目基于中航证券 QMT 开发，不同券商大 QMT 权限与版本行为可能存在差异，不保证项目的通用性。
- 本项目仅供学习研究，使用时须遵守相关法律法规。

## License

[MIT](LICENSE)

---
title: Native 模式（原版）
---

# Native 模式

如果你编写的是**大 QMT 原生策略**（使用 `ContextInfo`、`init`、`handlebar`、`passorder` 等），但希望在 VS Code / PyCharm 中获得现代化编辑、保存即热重载、历史回测与断点调试体验，只需在策略脚本顶部调用 `native.run(...)` 即可。

基本用法：[大 QMT Native 模式](../README.md#大-qmt-native-模式)

## 入口参数

`native.run()` 是 xtBridge Native 模式的双态启动入口：把它写在策略脚本顶部后，你可以直接用 VS Code / PyCharm 等外部 IDE 运行这份大 QMT 原生策略文件，由它负责把代码送到大 QMT 中运行、热重载、回测或远程调试，而无需手动复制代码到大 QMT 编辑器。

| 基础参数 | 默认值 | 说明 |
| --- | --- | --- |
| `ip` | `127.0.0.1` | 大 QMT 所在主机 IP，支持环境变量 `XTBRIDGE_IP` |
| `port` | `18766` | 大 QMT 交易内核端口，支持环境变量 `XTBRIDGE_NATIVE_PORT` |
| `token` | `""` | 大 QMT 中设置的鉴权令牌，支持环境变量 `XTBRIDGE_TOKEN` |
| `watch` | `True` | 是否常驻监听文件变化（保存即热重载） |
| `reinit` | `False` | 是否每次热重载都重新执行 `init()` |
| `project_dir` | `None` | 多文件项目支持，默认值 `None`表示仅推送当前脚本文件 |
| `backtest` | `False` | 是否启用回测模式 |
| `debug` | `"off"` | 远程调试模式支持：`off` / `on` / `vscode` |
| `debug_timeout` | `60` | 断点暂停无交互自动恢复超时时间（秒） |
| `reset_on_exit` | `False` | 退出监听时是否卸载大 QMT 中当前运行的策略 |

部分参数详解：

- **port**
  - 18766（默认）
  - 大 QMT 中有多个内核时，应设置该参数，以连接对应内核
- **watch**
  - True（默认）：适合日常开发，保存脚本立即热重载并实时输出日志
  - False：适合策略开发完成后，正式发布运行
- **project_dir**
  - None（默认）：仅推送当前单个 `.py` 文件
  - True：打包当前脚本所在目录
  - 相对路径：例如 `..` 表示可以引用当前脚本的上层目录的公共包
  - 绝对路径：指定公共模块所在的目录，win写法：`r"D:\workspace\repo"` 或 `"D:/workspace/repo"`
- **backtest**
  - False（默认）：实盘与模拟盘模式
  - True：回测模式，启用后大 QMT 中策略编辑面板中点击“回测”，会拉取编辑器的代码
- **debug**
  - off（默认）：关闭断点调试
  - on：开启命令行断点调试（PDB），在目标代码行加入 `breakpoint()` 即可交互排查
  - vscode：开启 VS Code 原生断点调试（DAP），可在 VS Code 中直接打红点、看调用栈和变量
- **debug_timeout**
  - 60（默认）：调试命中断点暂停后，无交互达到该秒数自动恢复大 QMT 执行，防止内核卡死，`debug=on/vscode` 时生效
- **reset_on_exit**
  - False（默认）：关闭本地脚本后策略继续留在大 QMT 中运行
  - True：做高风险实验或临时联调、希望终端退出时立刻停机并卸载策略与定时任务

## 热重载执行（Push 模式）

大 QMT 内核在实盘 / 模拟盘中启动，内核启动常规 HTTP / SSE 服务，等待外部编辑器 Push 代码。执行外部编辑器中的策略脚本后，在编辑器中更新代码，每次保存都会自动将代码推送（push）到大 QMT 中执行。

```python
# 可选导入：仅用于 IDE 类型补全与消除红线，不写并省略类型注解也能正常执行
# from xtbridge.native import ContextInfo, passorder
from xtbridge import native

native.run()

# ---------- 以下按大 QMT 格式正常编码 ----------


def init(ContextInfo: ContextInfo) -> None: ...


def on_reload(ContextInfo: ContextInfo) -> None:
    # 可选钩子：热更新代码时触发，刷新参数同时保留 ContextInfo 已有运行状态
    print("代码已热更新，当前计数:", ContextInfo.counter)
```

## 历史回测（Pull 模式）

大 QMT 内核在模型研究/编辑区域启动，内核会自动切换为 Pull 模式，点击“回测”后会主动拉取（pull）外部编辑器代码来跑回测。

```python
from xtbridge import native

native.run(backtest=True)

# ---------- 以下按大 QMT 格式正常编码 ----------


def init(ContextInfo): ...


def handlebar(ContextInfo):
    print("backtest bar:", ContextInfo.barpos)
```

## 远程调试与非阻塞探针

所有调试开关均位于调用侧（内核无需额外配置），支持三种由轻到重的手段：

1. **非阻塞变量快照**

    无需开启断点调试，实盘/模拟盘/回测模式均可使用。

    ```python
    def handlebar(ContextInfo):
        ...
        # 将局部变量快照以 check_signal 标签推到外部终端，不暂停主线程
        native.snapshot(locals(), "check_signal")
    ```

2. **零依赖远程 PDB 命令行调试**

    该模式直接在目标代码行需要的位置写 Python 标准 `breakpoint()` 即可，命中断点后直接在外部终端使用标准 `n` / `s` / `c` / `p` / `bt` / `l` 交互排查，提示符期间会自动暂停远端背景日志刷屏，继续执行后自动恢复。

    ```python
    # 开启命令行断点调试（PDB）
    native.run(debug="on")
    ```

3. **VS Code 原生红点调试**

    在编辑器侧会启动一个轻量 DAP Server，默认监听 `5678` 端口（若被占用会自动分配空闲端口），运行后终端会输出可直接粘贴进 `.vscode/launch.json` 的 Attach 配置，点击 Attach 后即可在 VS Code 源码行直接打红点、单步（F10/F11）、查看调用栈/局部变量、并在 Debug Console 调试控制台中敲表达式临时查数据，例如 `ContextInfo.barpos`。

    ```python
    # 开启 VS Code 原生红点调试（DAP）
    native.run(debug="vscode")
    ```

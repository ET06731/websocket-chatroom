# CLI 客户端 — `clients/cli_client.py`

## 模块职责

提供一个**终端交互式 WebSocket 客户端**，用于测试和演示聊天功能。支持群聊、私聊、在线用户查看等操作。

## 设计理由

### 为什么用双协程架构（sender + receiver）？

聊天客户端需要**同时**做两件事：
1. 持续接收服务端推送的新消息
2. 读取用户的键盘输入

如果串行处理，用户在输入时就收不到新消息，体验极差：

```
# ❌ 串行模式（不可用）
while True:
    line = input("> ")        # 阻塞！此时收不到任何消息
    await ws.send(line)
    msg = await ws.recv()     # 又阻塞！此时不能输入
```

双协程方案通过 `asyncio.wait(FIRST_COMPLETED)` 实现真正的并发：

```python
# ✅ 双协程并发
receiver_task = asyncio.create_task(_receiver(ws))
sender_task = asyncio.create_task(_sender(ws, username))
done, pending = await asyncio.wait(
    [receiver_task, sender_task],
    return_when=asyncio.FIRST_COMPLETED,
)
```

任意一方退出（断连或 `/quit`）时，另一方被自动取消。

### 为什么 stdin 读取要用 `run_in_executor()`？

`sys.stdin.readline()` 是**阻塞调用**，会冻结整个事件循环。使用 `run_in_executor()` 将其放到线程池中执行：

```python
line = await loop.run_in_executor(None, sys.stdin.readline)
```

- `None` 表示使用默认的 `ThreadPoolExecutor`
- 主事件循环不被阻塞，`_receiver` 协程可以继续接收消息
- 这是 asyncio 中处理阻塞 I/O 的标准模式

### 为什么不用 `aioconsole` 等第三方库？

- **零依赖**：面试项目中使用标准库更有说服力，展示对 asyncio 底层机制的理解
- **跨平台**：`run_in_executor` + `sys.stdin.readline` 在 Windows/Linux/macOS 上都能正常工作
- **够用**：CLI 客户端只是测试工具，不需要 readline 补全、历史记录等高级功能

## 实现亮点

### 1. 命令解析系统

支持斜杠命令，扩展性好：

```
直接输入文本  → 群聊广播
/msg bob hi  → 私聊给 bob
/users       → 查看在线用户
/quit        → 退出
```

解析逻辑清晰：

```python
if line.lower() == "/quit":
    break
elif line.startswith("/msg "):
    parts = line.split(maxsplit=2)  # 最多分3段，保留消息中的空格
    target, content = parts[1], parts[2]
```

`maxsplit=2` 确保 `/msg bob hello world` 中的 `hello world` 不会被拆开。

### 2. 格式化消息输出（带 emoji）

```
[16:03:52] ✅ Welcome, alice!
[16:03:52] 👥 Online: alice, bob
[16:03:55] 🔔 bob joined the chat
[16:04:01] bob: 你好！
[16:04:05] [PM from bob]: 私聊内容
[16:04:10] ❌ User 'charlie' is not online
```

不同消息类型使用不同 emoji 前缀，终端下一目了然。

### 3. 输入提示符复位

每次收到服务端消息后，会重新打印 `> ` 提示符：

```python
print(f"\r[{ts}] {sender}: {content}")  # \r 回到行首
print("> ", end="", flush=True)          # 重新显示提示符
```

`\r` 清除用户正在输入的内容可能导致的显示混乱，这是终端应用中常见的处理技巧。

## 遇到的问题与解决方案

### 问题 1：消息和输入提示符交错显示

当用户正在输入时，如果收到新消息，会导致显示混乱：

```
> 我正在输[16:03:55] bob: hello    ← 两行混在一起了
```

**解决方案**：使用 `\r`（回车不换行）将光标移到行首，覆盖当前输入行。虽然不完美（用户输入会丢失），但对于测试用的 CLI 客户端来说足够。生产环境应使用 `curses` 或 TUI 框架。

### 问题 2：`asyncio.wait()` 中的任务清理

当 receiver 或 sender 其中一个退出时，需要取消另一个，否则会造成资源泄漏：

```python
done, pending = await asyncio.wait(
    [receiver_task, sender_task],
    return_when=asyncio.FIRST_COMPLETED,
)
for task in pending:
    task.cancel()  # 必须取消未完成的任务
```

如果不 cancel，sender 中的 `run_in_executor` 线程会继续阻塞等待输入。

### 问题 3：Windows 下 `EOFError` 的处理

在 Windows 终端中按 Ctrl+Z 会触发 `EOFError`，而非正常的空字符串。

**解决方案**：在 `_sender()` 中捕获 `EOFError`，当作退出信号处理：

```python
try:
    line = await loop.run_in_executor(None, sys.stdin.readline)
except EOFError:
    break
```

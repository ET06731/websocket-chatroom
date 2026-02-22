# 分布式 WebSocket 聊天室 — 开发规划文档

## 项目简介

构建一个支持高并发、可水平扩展的分布式实时聊天系统，核心展示：
- 纯 `asyncio` + `websockets` 的异步网络编程
- Redis Pub/Sub 实现跨服务器消息路由
- LLM Bot 作为独立微服务接入

```mermaid
graph LR
    subgraph Clients
        C1["CLI Client"]
        C2["Web Client"]
    end
    subgraph Gateway Layer
        G1["Gateway :8765"]
        G2["Gateway :8766"]
    end
    subgraph Message Bus
        R["Redis Pub/Sub"]
    end
    subgraph Bot Layer
        B["LLM Bot Service"]
    end

    C1 -- WebSocket --> G1
    C2 -- WebSocket --> G2
    G1 <--> R
    G2 <--> R
    B <--> R
```

---

## Phase 1: 核心网络基建（单机版）

> **目标：** 跑通自定义 JSON 协议，实现基础长连接与消息转发

### 1.1 项目初始化

#### [NEW] [pyproject.toml](file:///h:/Project/PlayGround/websocket-chatroom/pyproject.toml)

配置项目元数据、ruff / mypy 规则：

```toml
[project]
name = "websocket-chatroom"
version = "0.1.0"
requires-python = ">=3.10"
dependencies = ["websockets>=14.0"]

[tool.ruff]
target-version = "py310"
line-length = 100

[tool.mypy]
python_version = "3.10"
strict = true
```

#### [NEW] [requirements.txt](file:///h:/Project/PlayGround/websocket-chatroom/requirements.txt)

```
websockets>=14.0
```

#### [NEW] [requirements-dev.txt](file:///h:/Project/PlayGround/websocket-chatroom/requirements-dev.txt)

```
ruff
mypy
pytest
pytest-asyncio
```

---

### 1.2 数据模型层

#### [NEW] [packets.py](file:///h:/Project/PlayGround/websocket-chatroom/src/models/packets.py)

定义 `MessageType` 枚举和 `BasePacket` dataclass，负责 JSON 序列化/反序列化。

| 消息类型 | `type` 值 | 方向 | 用途 |
|---------|----------|------|------|
| 认证 | `auth` | Client → Server | 上报身份 |
| 认证响应 | `auth_resp` | Server → Client | 返回认证结果 |
| 聊天 | `chat_msg` | 双向 | 群聊/私聊 |
| 系统通知 | `system_msg` | Server → Client | 系统广播/Bot 回复 |
| 心跳 | `heartbeat` | 双向 | 保活检测 |

```python
class MessageType(Enum):
    AUTH = "auth"
    AUTH_RESP = "auth_resp"
    CHAT_MSG = "chat_msg"
    SYSTEM_MSG = "system_msg"
    HEARTBEAT = "heartbeat"

@dataclass
class BasePacket:
    type: MessageType
    sender_id: str
    payload: dict[str, Any]
    timestamp: float = field(default_factory=time.time)

    def to_json(self) -> str: ...
    
    @classmethod
    def from_json(cls, data: str) -> "BasePacket": ...
```

---

### 1.3 协议解析器

#### [NEW] [protocol.py](file:///h:/Project/PlayGround/websocket-chatroom/src/gateway/protocol.py)

职责：
- `parse_packet(raw: str) -> BasePacket` — 验证 JSON 结构、字段完整性
- `build_error_response(msg: str) -> str` — 构建标准错误响应
- `build_system_message(content: str) -> str` — 构建系统通知

---

### 1.4 连接管理器

#### [NEW] [handler.py](file:///h:/Project/PlayGround/websocket-chatroom/src/gateway/handler.py)

核心类 `ConnectionManager`：

```python
class ConnectionManager:
    _connections: dict[str, WebSocketServerProtocol]  # user_id -> ws
    _authenticated: set[str]                          # 已认证用户集合

    async def register(self, user_id, websocket) -> None
    async def unregister(self, user_id) -> None
    async def handle_auth(self, websocket, packet) -> bool
    async def route_message(self, packet) -> None          # 私聊/群聊路由
    async def broadcast(self, message, exclude=None) -> None
```

路由逻辑：
- `target_id == "all"` 或缺省 → 群聊广播（使用 `websockets.broadcast()`）
- `target_id` 为具体用户 → 查找连接表私发
- 目标用户不在线 → 返回 `system_msg` 提示

---

### 1.5 WebSocket 网关服务

#### [NEW] [server.py](file:///h:/Project/PlayGround/websocket-chatroom/src/gateway/server.py)

```python
async def handler(websocket: ServerConnection) -> None:
    """每个连接的主处理循环"""
    # 1. 等待 auth 包（带超时）
    # 2. 认证通过后注册
    # 3. consumer loop: async for message in websocket
    # 4. finally: cleanup

async def main():
    async with serve(handler, "0.0.0.0", 8765):
        await asyncio.get_running_loop().create_future()  # run forever
```

关键特性：
- 认证超时（5s 无 auth 包则主动断开）
- 消费者模式（`async for message in websocket`）
- 优雅断开处理（`ConnectionClosed` 捕获 + `unregister`）
- 配置化端口/host

---

### 1.6 CLI 客户端

#### [NEW] [cli_client.py](file:///h:/Project/PlayGround/websocket-chatroom/clients/cli_client.py)

双协程架构：
1. **receiver** — 异步接收服务端消息并格式化输出
2. **sender** — 读取 stdin 输入，解析命令，发送 JSON 包

支持的命令：
- `/msg <user> <content>` — 私聊
- `/quit` — 退出
- 其他文本 → 群聊广播

```python
async def main(uri: str, username: str):
    async with connect(uri) as ws:
        await authenticate(ws, username)
        done, pending = await asyncio.wait(
            [asyncio.create_task(receiver(ws)),
             asyncio.create_task(sender(ws, username))],
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
```

---

## Phase 2: 分布式演进

> **目标：** 引入 Redis Pub/Sub，实现跨服务器通信

### 2.1 Redis 消息总线

#### [NEW] [redis_client.py](file:///h:/Project/PlayGround/websocket-chatroom/src/message_bus/redis_client.py)

```python
class MessageBus:
    CHANNEL_BROADCAST = "chat:broadcast"
    CHANNEL_PRIVATE   = "chat:private:{user_id}"

    async def connect(self, redis_url: str) -> None
    async def publish(self, channel: str, message: str) -> None
    async def subscribe(self, *channels: str) -> AsyncIterator[str]
    async def close(self) -> None
```

频道设计：
| 频道 | 格式 | 用途 |
|------|------|------|
| 群聊广播 | `chat:broadcast` | 所有服务器节点订阅 |
| 私聊投递 | `chat:private:{user_id}` | 目标用户所在节点订阅 |
| 用户状态 | `chat:presence` | 上/下线通知 |

### 2.2 网关改造

#### [MODIFY] [handler.py](file:///h:/Project/PlayGround/websocket-chatroom/src/gateway/handler.py)

- `route_message()` 不再直接发送给本地连接，改为 **publish 到 Redis**
- 新增 `_redis_listener()` 协程：订阅频道，收到消息后转发给本地连接
- 用户连接注册改为 **Redis Hash** 存储（`user_id → gateway_node_id`）

### 2.3 Docker 编排

#### [NEW] [docker-compose.yml](file:///h:/Project/PlayGround/websocket-chatroom/docker-compose.yml)

```yaml
services:
  redis:
    image: redis:7-alpine
    ports: ["6379:6379"]
  gateway1:
    build: .
    command: python -m src.gateway.server --port 8765
    depends_on: [redis]
  gateway2:
    build: .
    command: python -m src.gateway.server --port 8766
    depends_on: [redis]
```

---

## Phase 3: 智能化与多端接入

> **目标：** 接入 LLM，实现 Bot 微服务 + Web 前端

### 3.1 LLM Bot 微服务

#### [NEW] [llm_client.py](file:///h:/Project/PlayGround/websocket-chatroom/src/bot/llm_client.py)

```python
class LLMClient:
    async def chat(self, messages: list[dict]) -> str
    async def summarize(self, history: list[str]) -> str
```

#### [NEW] [service.py](file:///h:/Project/PlayGround/websocket-chatroom/src/bot/service.py)

Bot 作为一个 **特殊的系统级客户端**：
1. 订阅 `chat:broadcast` 频道
2. 检测 `@Bot` 或 `/summarize` 指令
3. 异步调用 LLM API
4. 将回复打包为 `system_msg` 发回 Redis

```mermaid
sequenceDiagram
    participant User
    participant Gateway
    participant Redis
    participant Bot

    User->>Gateway: "@Bot 帮我总结"
    Gateway->>Redis: publish(chat:broadcast)
    Redis->>Bot: subscribe
    Bot->>LLM API: async request
    LLM API-->>Bot: response
    Bot->>Redis: publish(chat:broadcast, system_msg)
    Redis->>Gateway: subscribe
    Gateway->>User: "【智能助手】总结如下..."
```

### 3.2 Web 前端

#### [NEW] [clients/web/](file:///h:/Project/PlayGround/websocket-chatroom/clients/web/)

- `index.html` — 聊天界面（类 Discord 风格）
- `app.js` — 原生 JavaScript WebSocket API
- `style.css` — 现代深色主题

---

## 验证计划

### Phase 1 自动化测试

```bash
# 创建虚拟环境并安装依赖
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt
pip install -r requirements-dev.txt

# 类型检查
mypy src/

# 运行单元测试
pytest tests/unit/ -v

# 集成测试：启动服务器 + CLI 客户端
pytest tests/integration/ -v
```

单元测试覆盖：
- `tests/unit/test_packets.py` — `BasePacket` 序列化/反序列化、无效输入处理
- `tests/unit/test_protocol.py` — 协议解析器各种边界情况
- `tests/unit/test_handler.py` — `ConnectionManager` 注册/路由/广播

集成测试覆盖：
- `tests/integration/test_gateway.py` — 启动真实服务器，用 `websockets.connect()` 模拟客户端

### Phase 1 手动验证

1. 启动服务器：`python -m src.gateway.server`
2. 打开两个终端分别运行：`python clients/cli_client.py --user alice` 和 `python clients/cli_client.py --user bob`
3. 在 alice 终端输入文字 → 确认 bob 终端收到群聊消息
4. 在 alice 终端输入 `/msg bob 私聊测试` → 确认仅 bob 收到
5. 关闭 bob 终端 → 确认 alice 收到离线通知

### Phase 2 手动验证

1. `docker-compose up -d` 启动 Redis + 两个 Gateway 节点
2. CLI Client A 连接 Gateway 1 (`:8765`)
3. CLI Client B 连接 Gateway 2 (`:8766`)
4. A 发送消息 → 确认 B 通过不同 Gateway 收到（验证跨服务器通信）

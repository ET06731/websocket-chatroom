# AGENTS.md - WebSocket Distributed Chatroom Project

## Project Overview

A distributed real-time chat system with LLM-powered intelligent assistant. Built with Python async networking, WebSocket protocol, and Redis pub/sub for horizontal scaling.

**Architecture Layers:**
- **Gateway Layer**: WebSocket server handling client connections
- **Message Bus**: Redis Pub/Sub for cross-server communication
- **Bot Service**: Independent microservice for LLM integration

## Build/Lint/Test Commands

```bash
# Setup
python -m venv .venv
source .venv/bin/activate  # Linux/Mac
.\.venv\Scripts\activate   # Windows
pip install -r requirements.txt

# Development
pip install -r requirements-dev.txt  # Includes linting tools

# Linting
ruff check .                    # Run linter
ruff check . --fix              # Auto-fix issues
mypy src/                       # Type checking

# Testing
pytest                          # Run all tests
pytest tests/unit/              # Run unit tests only
pytest tests/integration/       # Run integration tests only
pytest tests/test_gateway.py -k "test_auth"  # Run specific test
pytest -x                       # Stop on first failure
pytest --cov=src --cov-report=term-missing  # With coverage

# Run Services
python -m src.gateway.server              # Start WebSocket gateway
python -m src.bot.service                 # Start LLM bot service
docker-compose up -d                      # Start Redis + all services
```

## Project Structure

```
websocket-chatroom/
├── src/
│   ├── gateway/           # WebSocket server
│   │   ├── server.py      # Main async server
│   │   ├── handler.py     # Connection handlers
│   │   └── protocol.py    # JSON protocol parsing
│   ├── bot/               # LLM bot microservice
│   │   ├── service.py     # Bot main loop
│   │   └── llm_client.py  # LLM API integration
│   ├── message_bus/       # Redis integration
│   │   └── redis_client.py
│   ├── models/            # Data models
│   │   └── packets.py     # Message packet types
│   └── utils/             # Helpers
├── tests/
│   ├── unit/
│   └── integration/
├── docs/
│   └── plans/             # Development plans
├── clients/
│   ├── cli_client.py      # Terminal client
│   └── web/               # Web client (future)
├── pyproject.toml
├── requirements.txt
└── requirements-dev.txt
```

## Code Style Guidelines

### Imports

```python
# Standard library first
import asyncio
import json
from dataclasses import dataclass
from typing import Optional

# Third-party next
import redis.asyncio as redis
from websockets.server import serve

# Local imports last
from src.models.packets import BasePacket, ChatMessage
from src.utils.logging import get_logger
```

### Type Hints (MANDATORY)

All functions MUST have complete type annotations:

```python
from typing import Optional

async def handle_message(
    websocket: websockets.WebSocketServerProtocol,
    packet: dict[str, Any],
) -> Optional[str]:
    """Handle incoming message packet. Returns error message if invalid."""
    ...


class ConnectionManager:
    def __init__(self, redis_url: str = "redis://localhost:6379") -> None:
        self._connections: dict[str, websockets.WebSocketServerProtocol] = {}
        self._redis: Optional[redis.Redis] = None
```

### Naming Conventions

- **Files**: `snake_case.py`
- **Classes**: `PascalCase` (e.g., `ConnectionManager`, `ChatPacket`)
- **Functions/Methods**: `snake_case` (e.g., `handle_auth`, `broadcast_message`)
- **Constants**: `UPPER_SNAKE_CASE` (e.g., `MAX_MESSAGE_SIZE`, `HEARTBEAT_INTERVAL`)
- **Private attributes**: `_leading_underscore`
- **Async functions**: No special prefix, just `async def`

### Data Models

Use `dataclasses` for message packets:

```python
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class MessageType(Enum):
    AUTH = "auth"
    CHAT_MSG = "chat_msg"
    SYSTEM_MSG = "system_msg"
    HEARTBEAT = "heartbeat"


@dataclass
class BasePacket:
    type: MessageType
    sender_id: str
    payload: dict[str, Any]
    timestamp: float = field(default_factory=time.time)

    def to_json(self) -> str:
        return json.dumps({
            "type": self.type.value,
            "sender_id": self.sender_id,
            "payload": self.payload,
            "timestamp": self.timestamp,
        })

    @classmethod
    def from_json(cls, data: str) -> "BasePacket":
        obj = json.loads(data)
        return cls(
            type=MessageType(obj["type"]),
            sender_id=obj["sender_id"],
            payload=obj["payload"],
            timestamp=obj.get("timestamp", time.time()),
        )
```

### Error Handling

```python
# Use specific exceptions
class ProtocolError(Exception):
    """Invalid message format or type."""
    pass


class AuthenticationError(Exception):
    """Authentication failed."""
    pass


# Always handle WebSocket disconnects gracefully
async def handle_connection(websocket: websockets.WebSocketServerProtocol) -> None:
    try:
        async for message in websocket:
            try:
                packet = BasePacket.from_json(message)
            except (json.JSONDecodeError, KeyError) as e:
                await send_error(websocket, f"Invalid packet: {e}")
                continue
            # ... handle packet
    except websockets.ConnectionClosed:
        logger.info("Client disconnected")
    finally:
        await cleanup_connection(websocket)
```

### Async Patterns

```python
# Use asyncio.gather for concurrent operations
await asyncio.gather(
    listen_for_messages(websocket),
    listen_for_redis(redis_client),
    send_heartbeats(websocket),
)

# Use asyncio.create_task for fire-and-forget
asyncio.create_task(broadcast_to_all(message))

# Always use async context managers for resources
async with websockets.connect(uri) as ws:
    await ws.send(message)
```

### Logging

```python
import logging

logger = logging.getLogger(__name__)

# Use structured logging
logger.info(
    "Client connected",
    extra={"user_id": user_id, "remote_addr": websocket.remote_address}
)
logger.error("Failed to parse packet", exc_info=True)
```

## JSON Protocol Specification

All messages follow this base structure:

```json
{
    "type": "auth|chat_msg|system_msg|heartbeat",
    "sender_id": "user_identifier",
    "payload": { ... },
    "timestamp": 1708586286.123
}
```

**Message Types:**
- `auth`: Client authentication
- `chat_msg`: Chat message (private/broadcast)
- `system_msg`: System notifications or LLM replies
- `heartbeat`: Connection keepalive

## Testing Guidelines

```python
import pytest
from unittest.mock import AsyncMock, patch

@pytest.fixture
def mock_redis():
    with patch("redis.asyncio.Redis") as mock:
        yield mock

@pytest.mark.asyncio
async def test_handle_auth_success():
    """Test successful authentication flow."""
    websocket = AsyncMock()
    packet = {"type": "auth", "sender_id": "alice", "payload": {"token": "valid"}}
    
    result = await handle_auth(websocket, packet)
    
    assert result is True
    websocket.send.assert_called_once()
```

## Development Phases

1. **Phase 1**: Single-server WebSocket with JSON protocol
2. **Phase 2**: Redis Pub/Sub for distributed messaging
3. **Phase 3**: LLM bot microservice integration

## Key Constraints

- **NEVER** use `# type: ignore` or `cast(Any, ...)`
- **NEVER** suppress exceptions with empty `except:` blocks
- **ALWAYS** validate incoming JSON packets before processing
- **ALWAYS** handle `ConnectionClosed` exceptions gracefully
- **ALWAYS** use async/await for I/O operations (no blocking calls)

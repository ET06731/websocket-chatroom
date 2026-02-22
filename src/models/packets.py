"""聊天室协议的消息包定义。

所有客户端-服务端通信均以 JSON 格式的 BasePacket 进行序列化传输。
每个包包含以下字段：

- ``type``       – 消息类型路由标识（参见 ``MessageType``）
- ``sender_id``  – 发送者的用户ID 或 "system"
- ``payload``    – 与消息类型相关的业务数据
- ``timestamp``  – Unix 时间戳（浮点数，秒级精度）
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class MessageType(Enum):
    """聊天室协议支持的消息类型枚举。"""

    AUTH = "auth"            # 客户端→服务端：认证请求
    AUTH_RESP = "auth_resp"  # 服务端→客户端：认证响应
    CHAT_MSG = "chat_msg"    # 双向：聊天消息（群聊/私聊）
    SYSTEM_MSG = "system_msg"  # 服务端→客户端：系统通知
    HEARTBEAT = "heartbeat"  # 双向：心跳保活


class ProtocolError(Exception):
    """协议解析失败或违反协议规范时抛出。"""


class AuthenticationError(Exception):
    """认证失败时抛出。"""


@dataclass
class BasePacket:
    """客户端与服务端之间交换的标准消息包。

    Attributes:
        type: 消息类型路由标识。
        sender_id: 发送者的唯一标识。
        payload: 业务相关的数据字典。
        timestamp: Unix 时间戳，创建时自动填充。
    """

    type: MessageType
    sender_id: str
    payload: dict[str, Any]
    timestamp: float = field(default_factory=time.time)

    # ------------------------------------------------------------------
    # 序列化 / 反序列化
    # ------------------------------------------------------------------

    def to_json(self) -> str:
        """将消息包序列化为 JSON 字符串。"""
        return json.dumps(
            {
                "type": self.type.value,
                "sender_id": self.sender_id,
                "payload": self.payload,
                "timestamp": self.timestamp,
            },
            ensure_ascii=False,
        )

    @classmethod
    def from_json(cls, data: str) -> BasePacket:
        """从 JSON 字符串反序列化为 ``BasePacket`` 实例。

        Raises:
            ProtocolError: JSON 格式错误或缺少必填字段时抛出。
        """
        try:
            obj = json.loads(data)
        except json.JSONDecodeError as exc:
            raise ProtocolError(f"Invalid JSON: {exc}") from exc

        # 检查必填字段是否存在
        missing = [k for k in ("type", "sender_id", "payload") if k not in obj]
        if missing:
            raise ProtocolError(f"Missing required fields: {missing}")

        # 校验消息类型是否合法
        try:
            msg_type = MessageType(obj["type"])
        except ValueError as exc:
            raise ProtocolError(f"Unknown message type: {obj['type']}") from exc

        return cls(
            type=msg_type,
            sender_id=str(obj["sender_id"]),
            payload=obj["payload"] if isinstance(obj["payload"], dict) else {},
            timestamp=float(obj.get("timestamp", time.time())),
        )

    # ------------------------------------------------------------------
    # 工厂方法：快捷创建常用消息包
    # ------------------------------------------------------------------

    @staticmethod
    def auth(sender_id: str, token: str = "") -> BasePacket:
        """构建认证请求包。"""
        return BasePacket(
            type=MessageType.AUTH,
            sender_id=sender_id,
            payload={"token": token},
        )

    @staticmethod
    def auth_response(success: bool, message: str = "") -> BasePacket:
        """构建认证响应包。"""
        return BasePacket(
            type=MessageType.AUTH_RESP,
            sender_id="system",
            payload={"success": success, "message": message},
        )

    @staticmethod
    def chat(sender_id: str, content: str, target_id: str = "all") -> BasePacket:
        """构建聊天消息包（群聊或私聊）。"""
        return BasePacket(
            type=MessageType.CHAT_MSG,
            sender_id=sender_id,
            payload={"target_id": target_id, "content": content},
        )

    @staticmethod
    def system(content: str, msg_type: str = "info") -> BasePacket:
        """构建系统通知包。"""
        return BasePacket(
            type=MessageType.SYSTEM_MSG,
            sender_id="system",
            payload={"content": content, "msg_type": msg_type},
        )

    @staticmethod
    def heartbeat(sender_id: str = "system") -> BasePacket:
        """构建心跳保活包。"""
        return BasePacket(
            type=MessageType.HEARTBEAT,
            sender_id=sender_id,
            payload={},
        )

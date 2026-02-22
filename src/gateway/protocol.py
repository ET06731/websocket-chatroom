"""网关层的 JSON 协议解析器。

在 ``BasePacket`` 之上提供语义校验和响应构建功能，
确保网关 handler 层无需直接接触原始 JSON。
"""

from __future__ import annotations

from src.models.packets import BasePacket, MessageType, ProtocolError
from src.utils.logging import get_logger

logger = get_logger(__name__)


def parse_packet(raw: str) -> BasePacket:
    """将原始 WebSocket 文本帧解析为经过校验的 ``BasePacket``。

    Args:
        raw: 从客户端接收到的原始 JSON 字符串。

    Returns:
        经过语义校验的 ``BasePacket`` 实例。

    Raises:
        ProtocolError: 校验失败时抛出。
    """
    packet = BasePacket.from_json(raw)  # 底层 JSON 解析，可能抛出 ProtocolError

    # 语义校验：sender_id 不能为空
    if not packet.sender_id.strip():
        raise ProtocolError("sender_id must not be empty")

    # 语义校验：聊天消息必须包含非空 content
    if packet.type == MessageType.CHAT_MSG:
        content = packet.payload.get("content")
        if not content or not isinstance(content, str) or not content.strip():
            raise ProtocolError("chat_msg payload must include non-empty 'content'")

    # 语义校验：认证时用户名长度限制
    if packet.type == MessageType.AUTH:
        if len(packet.sender_id) > 32:
            raise ProtocolError("Username must be 32 characters or fewer")

    return packet


def build_error_response(message: str) -> str:
    """构建 JSON 格式的错误响应字符串。

    Args:
        message: 可读的错误描述。

    Returns:
        序列化后的 JSON 错误包字符串。
    """
    return BasePacket.system(content=message, msg_type="error").to_json()


def build_system_message(content: str, msg_type: str = "info") -> str:
    """构建 JSON 格式的系统通知字符串。

    Args:
        content: 通知内容。
        msg_type: 子类型，如 ``"info"``、``"join"``、``"leave"``。

    Returns:
        序列化后的 JSON 字符串。
    """
    return BasePacket.system(content=content, msg_type=msg_type).to_json()


def build_user_list(users: list[str]) -> str:
    """构建包含当前在线用户列表的 JSON 系统消息。

    Args:
        users: 在线用户 ID 列表。

    Returns:
        序列化后的 JSON 字符串。
    """
    return BasePacket(
        type=MessageType.SYSTEM_MSG,
        sender_id="system",
        payload={
            "content": f"Online users: {', '.join(users)}",
            "msg_type": "user_list",
            "users": users,
        },
    ).to_json()

"""WebSocket 网关的连接管理器。

``ConnectionManager`` 是管理所有已认证 WebSocket 连接的核心注册中心，
负责消息路由（群聊广播 / 私聊转发）。
"""

from __future__ import annotations

import asyncio

from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed

from src.gateway.protocol import (
    build_error_response,
    build_system_message,
    build_user_list,
    parse_packet,
)
from src.models.packets import BasePacket, MessageType, ProtocolError
from src.utils.logging import get_logger

logger = get_logger(__name__)

# 等待认证包的超时时间（秒），超时则主动断开连接
AUTH_TIMEOUT: float = 10.0


class ConnectionManager:
    """管理 WebSocket 连接、认证流程和消息路由。"""

    def __init__(self) -> None:
        self._connections: dict[str, ServerConnection] = {}  # user_id → ws 映射
        self._ws_to_user: dict[ServerConnection, str] = {}   # ws → user_id 反向映射
        self._lock: asyncio.Lock = asyncio.Lock()  # 保护并发注册/注销操作

    # ------------------------------------------------------------------
    # 连接生命周期管理
    # ------------------------------------------------------------------

    async def register(self, user_id: str, websocket: ServerConnection) -> None:
        """注册一个已认证的新连接。"""
        async with self._lock:
            # 如果同一用户重复登录，踢掉旧会话
            old_ws = self._connections.get(user_id)
            if old_ws is not None:
                logger.warning("Duplicate login for %s, closing old session", user_id)
                try:
                    await old_ws.send(
                        build_system_message(
                            "You have been logged in from another location",
                            "kick",
                        )
                    )
                    await old_ws.close(1000, "duplicate login")
                except ConnectionClosed:
                    pass
                self._ws_to_user.pop(old_ws, None)

            self._connections[user_id] = websocket
            self._ws_to_user[websocket] = user_id

        logger.info("User registered: %s (total: %d)", user_id, len(self._connections))

        # 广播通知：新用户加入
        join_msg = build_system_message(f"{user_id} joined the chat", "join")
        await self.broadcast(join_msg, exclude=user_id)

    async def unregister(self, websocket: ServerConnection) -> str | None:
        """注销连接，返回对应的 user_id（未找到则返回 None）。"""
        async with self._lock:
            user_id = self._ws_to_user.pop(websocket, None)
            if user_id is not None:
                self._connections.pop(user_id, None)

        if user_id is not None:
            logger.info("User unregistered: %s (total: %d)", user_id, len(self._connections))
            leave_msg = build_system_message(f"{user_id} left the chat", "leave")
            await self.broadcast(leave_msg)

        return user_id

    # ------------------------------------------------------------------
    # 认证流程
    # ------------------------------------------------------------------

    async def handle_auth(self, websocket: ServerConnection) -> str | None:
        """等待客户端发送认证包，返回认证成功的 user_id。

        认证失败或超时时返回 None。
        """
        try:
            raw = await asyncio.wait_for(websocket.recv(), timeout=AUTH_TIMEOUT)
        except TimeoutError:
            logger.warning("Auth timeout from %s", websocket.remote_address)
            await websocket.send(
                BasePacket.auth_response(False, "Authentication timed out").to_json()
            )
            return None
        except ConnectionClosed:
            return None

        try:
            packet = parse_packet(str(raw))
        except ProtocolError as exc:
            await websocket.send(
                BasePacket.auth_response(False, f"Protocol error: {exc}").to_json()
            )
            return None

        # 第一个消息必须是 AUTH 类型
        if packet.type != MessageType.AUTH:
            await websocket.send(
                BasePacket.auth_response(False, "First message must be auth").to_json()
            )
            return None

        user_id = packet.sender_id

        # 发送认证成功响应
        await websocket.send(
            BasePacket.auth_response(True, f"Welcome, {user_id}!").to_json()
        )

        # 向新连接用户推送当前在线列表
        online_users = self.get_online_users()
        await websocket.send(build_user_list(online_users))

        return user_id

    # ------------------------------------------------------------------
    # 消息路由
    # ------------------------------------------------------------------

    async def route_message(self, packet: BasePacket) -> None:
        """根据 target_id 将聊天消息路由到群聊广播或私聊转发。"""
        target_id = packet.payload.get("target_id", "all")

        if target_id == "all" or not target_id:
            # 群聊：广播给除发送者以外的所有人
            await self.broadcast(packet.to_json(), exclude=packet.sender_id)
        else:
            # 私聊：转发给指定用户
            await self._send_private(packet, target_id)

    async def _send_private(self, packet: BasePacket, target_id: str) -> None:
        """将私聊消息发送给指定用户。"""
        target_ws = self._connections.get(target_id)
        sender_ws = self._connections.get(packet.sender_id)

        if target_ws is None:
            # 目标用户不在线，通知发送者
            if sender_ws is not None:
                try:
                    await sender_ws.send(
                        build_error_response(f"User '{target_id}' is not online")
                    )
                except ConnectionClosed:
                    pass
            return

        try:
            await target_ws.send(packet.to_json())
        except ConnectionClosed:
            logger.warning(
                "Failed to deliver private message to %s (disconnected)",
                target_id,
            )

    async def broadcast(self, message: str, exclude: str | None = None) -> None:
        """将消息广播给所有已连接的客户端。

        使用逐客户端错误隔离，确保单个慢连接/断连不会阻塞其他客户端的消息投递。
        """
        targets = [
            ws for uid, ws in self._connections.items() if uid != exclude
        ]

        if not targets:
            return

        # 并发发送给所有目标客户端
        results = await asyncio.gather(
            *(self._safe_send(ws, message) for ws in targets),
            return_exceptions=True,
        )

        failed = sum(1 for r in results if isinstance(r, Exception))
        if failed:
            logger.warning("Broadcast: %d/%d sends failed", failed, len(targets))

    @staticmethod
    async def _safe_send(ws: ServerConnection, message: str) -> None:
        """安全发送消息，忽略 ConnectionClosed 异常。"""
        try:
            await ws.send(message)
        except ConnectionClosed:
            pass

    # ------------------------------------------------------------------
    # 查询方法
    # ------------------------------------------------------------------

    def get_online_users(self) -> list[str]:
        """返回当前在线的用户 ID 列表。"""
        return list(self._connections.keys())

    def is_online(self, user_id: str) -> bool:
        """检查指定用户是否在线。"""
        return user_id in self._connections

    @property
    def connection_count(self) -> int:
        """当前活跃连接数。"""
        return len(self._connections)

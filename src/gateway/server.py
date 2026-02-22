"""WebSocket 网关服务 — 主入口。

启动异步 WebSocket 服务器，处理流程：
1. 接受客户端连接
2. 执行认证（带超时机制）
3. 进入消费者循环，通过 ``ConnectionManager`` 分发消息
4. 断连时清理资源

Usage::

    python -m src.gateway.server [--host HOST] [--port PORT]
"""

from __future__ import annotations

import argparse
import asyncio
import signal
import sys

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

from src.gateway.handler import ConnectionManager
from src.gateway.protocol import build_error_response, parse_packet
from src.models.packets import MessageType, ProtocolError
from src.utils.logging import get_logger

logger = get_logger(__name__)

# 全局连接管理器（单进程模式，Phase 2 将替换为 Redis 方案）
manager = ConnectionManager()


async def handler(websocket: ServerConnection) -> None:
    """单个连接的主处理流程：认证 → 消费者循环 → 资源清理。"""
    remote = websocket.remote_address
    logger.info("New connection from %s", remote)

    # ---- 第一步：认证 ----
    user_id = await manager.handle_auth(websocket)
    if user_id is None:
        logger.info("Auth failed for %s, closing", remote)
        await websocket.close(1008, "authentication failed")
        return

    # ---- 第二步：注册连接 ----
    await manager.register(user_id, websocket)

    # ---- 第三步：消息消费循环 ----
    try:
        async for raw_message in websocket:
            await _process_message(user_id, str(raw_message))
    except ConnectionClosed:
        logger.info("Connection closed for %s", user_id)
    except Exception:
        logger.exception("Unexpected error in handler for %s", user_id)
    finally:
        # ---- 第四步：清理资源 ----
        await manager.unregister(websocket)


async def _process_message(sender_id: str, raw: str) -> None:
    """解析并分发单条消息。"""
    try:
        packet = parse_packet(raw)
    except ProtocolError as exc:
        logger.warning("Protocol error from %s: %s", sender_id, exc)
        ws = manager._connections.get(sender_id)
        if ws is not None:
            try:
                await ws.send(build_error_response(str(exc)))
            except ConnectionClosed:
                pass
        return

    # 用已认证的 sender_id 覆盖客户端传入的值（防止身份伪造）
    packet.sender_id = sender_id

    if packet.type == MessageType.CHAT_MSG:
        await manager.route_message(packet)
    elif packet.type == MessageType.HEARTBEAT:
        # 心跳静默处理（websockets 库底层已自带 ping/pong 机制）
        pass
    else:
        logger.debug("Ignoring packet type %s from %s", packet.type, sender_id)


async def main(host: str = "0.0.0.0", port: int = 8765) -> None:
    """启动 WebSocket 网关服务器。"""
    logger.info("Starting WebSocket Gateway on ws://%s:%d", host, port)

    stop = asyncio.get_running_loop().create_future()

    # 注册信号处理器实现优雅关闭（仅限 Unix）
    if sys.platform != "win32":
        for sig in (signal.SIGINT, signal.SIGTERM):
            asyncio.get_running_loop().add_signal_handler(
                sig, lambda: stop.set_result(None)
            )

    async with serve(handler, host, port):
        logger.info("Gateway is ready. Press Ctrl+C to stop.")
        try:
            if sys.platform == "win32":
                # Windows 不支持 asyncio 信号处理，
                # 直接无限等待，由 KeyboardInterrupt 触发关闭
                await asyncio.get_running_loop().create_future()
            else:
                await stop
        except KeyboardInterrupt:
            logger.info("Received KeyboardInterrupt, shutting down...")

    logger.info("Gateway stopped.")


def cli() -> None:
    """命令行入口：解析参数并启动服务器。"""
    parser = argparse.ArgumentParser(description="WebSocket Chatroom Gateway")
    parser.add_argument(
        "--host", default="0.0.0.0", help="绑定地址 (默认: 0.0.0.0)"
    )
    parser.add_argument(
        "--port", type=int, default=8765, help="监听端口 (默认: 8765)"
    )
    args = parser.parse_args()

    try:
        asyncio.run(main(host=args.host, port=args.port))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    cli()

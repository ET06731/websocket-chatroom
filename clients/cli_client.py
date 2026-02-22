"""CLI 聊天客户端 — 基于终端的 WebSocket 客户端。

支持的功能：
- 群聊（直接输入消息回车发送）
- 私聊：``/msg <用户名> <消息>``
- 查看在线用户：``/users``
- 退出：``/quit``

Usage::

    python clients/cli_client.py --user alice [--uri ws://localhost:8765]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

# ======================================================================
# 显示辅助函数
# ======================================================================

def _timestamp_str(ts: float | None = None) -> str:
    """将 Unix 时间戳格式化为 HH:MM:SS。"""
    t = time.localtime(ts or time.time())
    return time.strftime("%H:%M:%S", t)


def _display_message(data: dict[str, object]) -> None:
    """格式化并打印从服务端接收到的消息。"""
    msg_type = data.get("type", "")
    sender = data.get("sender_id", "?")
    payload = data.get("payload", {})
    ts = _timestamp_str(float(data["timestamp"])) if "timestamp" in data else _timestamp_str()

    if not isinstance(payload, dict):
        return

    if msg_type == "chat_msg":
        target = payload.get("target_id", "all")
        content = payload.get("content", "")
        if target == "all":
            print(f"\r[{ts}] {sender}: {content}")
        else:
            print(f"\r[{ts}] [PM from {sender}]: {content}")
    elif msg_type == "system_msg":
        content = payload.get("content", "")
        sub_type = payload.get("msg_type", "info")
        if sub_type == "error":
            print(f"\r[{ts}] ❌ {content}")
        elif sub_type in ("join", "leave"):
            print(f"\r[{ts}] 🔔 {content}")
        elif sub_type == "user_list":
            users = payload.get("users", [])
            print(f"\r[{ts}] 👥 Online: {', '.join(str(u) for u in users) if users else 'none'}")
        elif sub_type == "kick":
            print(f"\r[{ts}] ⚠️  {content}")
        else:
            print(f"\r[{ts}] 📢 {content}")
    elif msg_type == "auth_resp":
        success = payload.get("success", False)
        message = payload.get("message", "")
        if success:
            print(f"\r[{ts}] ✅ {message}")
        else:
            print(f"\r[{ts}] ❌ Auth failed: {message}")
    elif msg_type == "heartbeat":
        pass  # 心跳静默处理
    else:
        print(f"\r[{ts}] [unknown:{msg_type}] {payload}")

    # 重新打印输入提示符
    print("> ", end="", flush=True)


# ======================================================================
# 网络任务协程
# ======================================================================

async def _authenticate(
    ws: object,
    username: str,
) -> bool:
    """发送认证包并等待服务端响应。"""
    auth_packet = json.dumps({
        "type": "auth",
        "sender_id": username,
        "payload": {"token": ""},
        "timestamp": time.time(),
    })
    await ws.send(auth_packet)  # type: ignore[union-attr]

    try:
        raw = await asyncio.wait_for(ws.recv(), timeout=10.0)  # type: ignore[union-attr]
        data = json.loads(str(raw))
        _display_message(data)
        return bool(data.get("payload", {}).get("success", False))
    except (TimeoutError, json.JSONDecodeError, ConnectionClosed):
        print("认证失败（超时或响应格式异常）")
        return False


async def _receiver(ws: object) -> None:
    """接收协程：持续接收并显示服务端推送的消息。"""
    try:
        async for raw in ws:  # type: ignore[union-attr]
            try:
                data = json.loads(str(raw))
                _display_message(data)
            except json.JSONDecodeError:
                print(f"\r[???] Invalid JSON: {raw}")
                print("> ", end="", flush=True)
    except ConnectionClosed:
        print("\r\n🔌 已断开服务器连接。")


async def _sender(ws: object, username: str) -> None:
    """发送协程：读取用户输入，解析命令，发送消息包。"""
    loop = asyncio.get_running_loop()

    while True:
        try:
            # 使用 run_in_executor 实现非阻塞的 stdin 读取
            line = await loop.run_in_executor(None, sys.stdin.readline)
        except EOFError:
            break

        line = line.strip()
        if not line:
            print("> ", end="", flush=True)
            continue

        # ---- 命令解析 ----
        if line.lower() == "/quit":
            print("👋 再见！")
            break

        if line.lower() == "/users":
            # 在线用户列表在加入时已推送，此处提示用户
            print("（用户列表在加入时已显示，重连可刷新）")
            print("> ", end="", flush=True)
            continue

        if line.startswith("/msg "):
            parts = line.split(maxsplit=2)
            if len(parts) < 3:
                print("用法：/msg <用户名> <消息>")
                print("> ", end="", flush=True)
                continue
            target, content = parts[1], parts[2]
            packet = json.dumps({
                "type": "chat_msg",
                "sender_id": username,
                "payload": {"target_id": target, "content": content},
                "timestamp": time.time(),
            })
        else:
            # 群聊广播消息
            packet = json.dumps({
                "type": "chat_msg",
                "sender_id": username,
                "payload": {"target_id": "all", "content": line},
                "timestamp": time.time(),
            })

        try:
            await ws.send(packet)  # type: ignore[union-attr]
        except ConnectionClosed:
            print("\r\n🔌 连接已断开。")
            break

        print("> ", end="", flush=True)


# ======================================================================
# 主入口
# ======================================================================

async def main(uri: str, username: str) -> None:
    """连接服务器，完成认证后并发运行收发协程。"""
    print(f"正在连接 {uri}，用户名：'{username}'...")

    try:
        async with connect(uri) as ws:
            # 执行认证
            if not await _authenticate(ws, username):
                return

            # 并发运行接收和发送协程
            receiver_task = asyncio.create_task(_receiver(ws))
            sender_task = asyncio.create_task(_sender(ws, username))

            print("> ", end="", flush=True)

            done, pending = await asyncio.wait(
                [receiver_task, sender_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
    except OSError as exc:
        print(f"❌ 连接失败：{exc}")
    except KeyboardInterrupt:
        print("\n👋 再见！")


def cli() -> None:
    """命令行入口：解析参数并启动客户端。"""
    parser = argparse.ArgumentParser(description="WebSocket 聊天室 CLI 客户端")
    parser.add_argument("--user", required=True, help="你的用户名")
    parser.add_argument(
        "--uri", default="ws://localhost:8765",
        help="服务器地址 (默认: ws://localhost:8765)",
    )
    args = parser.parse_args()

    try:
        asyncio.run(main(uri=args.uri, username=args.user))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    cli()

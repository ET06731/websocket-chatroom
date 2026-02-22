"""Unit tests for ``src.gateway.handler.ConnectionManager``."""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock, PropertyMock, patch

import pytest

from src.gateway.handler import ConnectionManager
from src.models.packets import BasePacket


def _make_mock_ws(address: str = "127.0.0.1") -> AsyncMock:
    """Create a mock WebSocket with ``remote_address`` and ``send``."""
    ws = AsyncMock()
    type(ws).remote_address = PropertyMock(return_value=(address, 12345))
    ws.send = AsyncMock()
    ws.close = AsyncMock()
    return ws


class TestRegistration:
    """Test connection registration and unregistration."""

    @pytest.mark.asyncio
    async def test_register_and_query(self) -> None:
        mgr = ConnectionManager()
        ws = _make_mock_ws()
        await mgr.register("alice", ws)

        assert mgr.is_online("alice")
        assert mgr.connection_count == 1
        assert "alice" in mgr.get_online_users()

    @pytest.mark.asyncio
    async def test_unregister(self) -> None:
        mgr = ConnectionManager()
        ws = _make_mock_ws()
        await mgr.register("alice", ws)
        uid = await mgr.unregister(ws)

        assert uid == "alice"
        assert not mgr.is_online("alice")
        assert mgr.connection_count == 0

    @pytest.mark.asyncio
    async def test_unregister_unknown_ws(self) -> None:
        mgr = ConnectionManager()
        ws = _make_mock_ws()
        uid = await mgr.unregister(ws)
        assert uid is None

    @pytest.mark.asyncio
    async def test_duplicate_login_kicks_old_session(self) -> None:
        mgr = ConnectionManager()
        ws1 = _make_mock_ws()
        ws2 = _make_mock_ws()

        await mgr.register("alice", ws1)
        await mgr.register("alice", ws2)  # should kick ws1

        ws1.close.assert_called_once()
        assert mgr.connection_count == 1


class TestBroadcast:
    """Test broadcast message delivery."""

    @pytest.mark.asyncio
    async def test_broadcast_to_all(self) -> None:
        mgr = ConnectionManager()
        ws1 = _make_mock_ws()
        ws2 = _make_mock_ws()
        ws3 = _make_mock_ws()

        await mgr.register("alice", ws1)
        await mgr.register("bob", ws2)
        await mgr.register("charlie", ws3)

        await mgr.broadcast("hello everyone")

        ws1.send.assert_called()
        ws2.send.assert_called()
        ws3.send.assert_called()

    @pytest.mark.asyncio
    async def test_broadcast_with_exclude(self) -> None:
        mgr = ConnectionManager()
        ws1 = _make_mock_ws()
        ws2 = _make_mock_ws()

        await mgr.register("alice", ws1)
        await mgr.register("bob", ws2)

        # Reset mocks to clear registration-related sends
        ws1.send.reset_mock()
        ws2.send.reset_mock()

        await mgr.broadcast("from alice", exclude="alice")

        ws1.send.assert_not_called()
        ws2.send.assert_called_once_with("from alice")


class TestMessageRouting:
    """Test private and broadcast message routing."""

    @pytest.mark.asyncio
    async def test_route_broadcast(self) -> None:
        mgr = ConnectionManager()
        ws1 = _make_mock_ws()
        ws2 = _make_mock_ws()

        await mgr.register("alice", ws1)
        await mgr.register("bob", ws2)

        ws1.send.reset_mock()
        ws2.send.reset_mock()

        pkt = BasePacket.chat("alice", "hi all", "all")
        await mgr.route_message(pkt)

        # alice excluded, bob should receive
        ws1.send.assert_not_called()
        ws2.send.assert_called_once()

    @pytest.mark.asyncio
    async def test_route_private(self) -> None:
        mgr = ConnectionManager()
        ws1 = _make_mock_ws()
        ws2 = _make_mock_ws()
        ws3 = _make_mock_ws()

        await mgr.register("alice", ws1)
        await mgr.register("bob", ws2)
        await mgr.register("charlie", ws3)

        ws1.send.reset_mock()
        ws2.send.reset_mock()
        ws3.send.reset_mock()

        pkt = BasePacket.chat("alice", "secret", "bob")
        await mgr.route_message(pkt)

        ws2.send.assert_called_once()
        ws3.send.assert_not_called()

    @pytest.mark.asyncio
    async def test_route_private_to_offline_user(self) -> None:
        mgr = ConnectionManager()
        ws1 = _make_mock_ws()
        await mgr.register("alice", ws1)

        ws1.send.reset_mock()

        pkt = BasePacket.chat("alice", "hello?", "nobody")
        await mgr.route_message(pkt)

        # Alice should receive an error about "nobody" being offline
        ws1.send.assert_called_once()
        sent = ws1.send.call_args[0][0]
        data = json.loads(sent)
        assert data["payload"]["msg_type"] == "error"
        assert "nobody" in data["payload"]["content"]


class TestAuth:
    """Test the handle_auth flow."""

    @pytest.mark.asyncio
    async def test_auth_success(self) -> None:
        mgr = ConnectionManager()
        ws = _make_mock_ws()

        auth_pkt = BasePacket.auth("alice", "my-token").to_json()
        ws.recv = AsyncMock(return_value=auth_pkt)

        user_id = await mgr.handle_auth(ws)
        assert user_id == "alice"

    @pytest.mark.asyncio
    async def test_auth_timeout(self) -> None:
        mgr = ConnectionManager()
        ws = _make_mock_ws()

        # Simulate timeout by raising TimeoutError
        ws.recv = AsyncMock(side_effect=TimeoutError)

        with patch("src.gateway.handler.AUTH_TIMEOUT", 0.01):
            user_id = await mgr.handle_auth(ws)

        assert user_id is None

    @pytest.mark.asyncio
    async def test_auth_wrong_first_packet(self) -> None:
        mgr = ConnectionManager()
        ws = _make_mock_ws()

        # Send a chat message instead of auth
        chat_pkt = BasePacket.chat("alice", "hi").to_json()
        ws.recv = AsyncMock(return_value=chat_pkt)

        user_id = await mgr.handle_auth(ws)
        assert user_id is None

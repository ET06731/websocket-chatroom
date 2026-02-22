"""Unit tests for ``src.gateway.protocol``."""

from __future__ import annotations

import json

import pytest

from src.gateway.protocol import (
    build_error_response,
    build_system_message,
    build_user_list,
    parse_packet,
)
from src.models.packets import MessageType, ProtocolError


class TestParsePacket:
    """Test protocol-level validation beyond basic JSON parsing."""

    def test_valid_chat_message(self) -> None:
        raw = json.dumps({
            "type": "chat_msg",
            "sender_id": "alice",
            "payload": {"target_id": "all", "content": "hello"},
        })
        pkt = parse_packet(raw)
        assert pkt.type == MessageType.CHAT_MSG
        assert pkt.sender_id == "alice"

    def test_empty_sender_id_rejected(self) -> None:
        raw = json.dumps({
            "type": "auth",
            "sender_id": "   ",
            "payload": {"token": ""},
        })
        with pytest.raises(ProtocolError, match="sender_id must not be empty"):
            parse_packet(raw)

    def test_chat_msg_without_content_rejected(self) -> None:
        raw = json.dumps({
            "type": "chat_msg",
            "sender_id": "alice",
            "payload": {"target_id": "all"},
        })
        with pytest.raises(ProtocolError, match="non-empty 'content'"):
            parse_packet(raw)

    def test_chat_msg_with_empty_content_rejected(self) -> None:
        raw = json.dumps({
            "type": "chat_msg",
            "sender_id": "alice",
            "payload": {"target_id": "all", "content": "   "},
        })
        with pytest.raises(ProtocolError, match="non-empty 'content'"):
            parse_packet(raw)

    def test_auth_username_too_long(self) -> None:
        raw = json.dumps({
            "type": "auth",
            "sender_id": "a" * 33,
            "payload": {"token": ""},
        })
        with pytest.raises(ProtocolError, match="32 characters"):
            parse_packet(raw)

    def test_auth_valid(self) -> None:
        raw = json.dumps({
            "type": "auth",
            "sender_id": "bob",
            "payload": {"token": "secret"},
        })
        pkt = parse_packet(raw)
        assert pkt.type == MessageType.AUTH
        assert pkt.sender_id == "bob"

    def test_heartbeat_valid(self) -> None:
        raw = json.dumps({
            "type": "heartbeat",
            "sender_id": "client1",
            "payload": {},
        })
        pkt = parse_packet(raw)
        assert pkt.type == MessageType.HEARTBEAT


class TestBuilders:
    """Test response builder functions."""

    def test_build_error_response(self) -> None:
        raw = build_error_response("something broke")
        data = json.loads(raw)
        assert data["type"] == "system_msg"
        assert data["payload"]["msg_type"] == "error"
        assert "something broke" in data["payload"]["content"]

    def test_build_system_message(self) -> None:
        raw = build_system_message("alice joined", "join")
        data = json.loads(raw)
        assert data["type"] == "system_msg"
        assert data["payload"]["msg_type"] == "join"

    def test_build_user_list(self) -> None:
        raw = build_user_list(["alice", "bob"])
        data = json.loads(raw)
        assert data["payload"]["msg_type"] == "user_list"
        assert "alice" in data["payload"]["users"]
        assert "bob" in data["payload"]["users"]

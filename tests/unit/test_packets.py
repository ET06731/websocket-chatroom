"""Unit tests for ``src.models.packets``."""

from __future__ import annotations

import json
import time

import pytest

from src.models.packets import BasePacket, MessageType, ProtocolError


class TestMessageType:
    """Ensure enum values match the protocol spec."""

    def test_values(self) -> None:
        assert MessageType.AUTH.value == "auth"
        assert MessageType.AUTH_RESP.value == "auth_resp"
        assert MessageType.CHAT_MSG.value == "chat_msg"
        assert MessageType.SYSTEM_MSG.value == "system_msg"
        assert MessageType.HEARTBEAT.value == "heartbeat"


class TestBasePacketSerialization:
    """Test JSON round-trip serialization."""

    def test_round_trip(self) -> None:
        pkt = BasePacket.chat("alice", "hello world", "bob")
        restored = BasePacket.from_json(pkt.to_json())

        assert restored.type == MessageType.CHAT_MSG
        assert restored.sender_id == "alice"
        assert restored.payload["content"] == "hello world"
        assert restored.payload["target_id"] == "bob"

    def test_timestamp_auto_filled(self) -> None:
        before = time.time()
        pkt = BasePacket.heartbeat()
        after = time.time()
        assert before <= pkt.timestamp <= after

    def test_to_json_is_valid_json(self) -> None:
        pkt = BasePacket.system("test message")
        data = json.loads(pkt.to_json())
        assert data["type"] == "system_msg"
        assert data["sender_id"] == "system"

    def test_unicode_content(self) -> None:
        pkt = BasePacket.chat("alice", "你好世界 🌍")
        restored = BasePacket.from_json(pkt.to_json())
        assert restored.payload["content"] == "你好世界 🌍"


class TestBasePacketFromJson:
    """Test deserialization edge cases and error handling."""

    def test_invalid_json(self) -> None:
        with pytest.raises(ProtocolError, match="Invalid JSON"):
            BasePacket.from_json("not json")

    def test_missing_type(self) -> None:
        raw = json.dumps({"sender_id": "a", "payload": {}})
        with pytest.raises(ProtocolError, match="Missing required fields"):
            BasePacket.from_json(raw)

    def test_missing_sender_id(self) -> None:
        raw = json.dumps({"type": "auth", "payload": {}})
        with pytest.raises(ProtocolError, match="Missing required fields"):
            BasePacket.from_json(raw)

    def test_missing_payload(self) -> None:
        raw = json.dumps({"type": "auth", "sender_id": "a"})
        with pytest.raises(ProtocolError, match="Missing required fields"):
            BasePacket.from_json(raw)

    def test_unknown_type(self) -> None:
        raw = json.dumps({"type": "delete_user", "sender_id": "a", "payload": {}})
        with pytest.raises(ProtocolError, match="Unknown message type"):
            BasePacket.from_json(raw)

    def test_non_dict_payload_coerced_to_empty(self) -> None:
        raw = json.dumps({"type": "heartbeat", "sender_id": "a", "payload": "string"})
        pkt = BasePacket.from_json(raw)
        assert pkt.payload == {}


class TestFactoryMethods:
    """Test convenience factory methods."""

    def test_auth(self) -> None:
        pkt = BasePacket.auth("bob", "my-token")
        assert pkt.type == MessageType.AUTH
        assert pkt.sender_id == "bob"
        assert pkt.payload["token"] == "my-token"

    def test_auth_response_success(self) -> None:
        pkt = BasePacket.auth_response(True, "Welcome!")
        assert pkt.type == MessageType.AUTH_RESP
        assert pkt.payload["success"] is True

    def test_auth_response_failure(self) -> None:
        pkt = BasePacket.auth_response(False, "Bad token")
        assert pkt.payload["success"] is False

    def test_chat_broadcast(self) -> None:
        pkt = BasePacket.chat("alice", "hi everyone")
        assert pkt.payload["target_id"] == "all"

    def test_chat_private(self) -> None:
        pkt = BasePacket.chat("alice", "secret", "bob")
        assert pkt.payload["target_id"] == "bob"

    def test_system(self) -> None:
        pkt = BasePacket.system("Server restarting", "warning")
        assert pkt.payload["msg_type"] == "warning"

    def test_heartbeat(self) -> None:
        pkt = BasePacket.heartbeat()
        assert pkt.type == MessageType.HEARTBEAT
        assert pkt.payload == {}

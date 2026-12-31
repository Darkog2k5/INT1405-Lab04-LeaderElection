"""Wire protocol and TCP socket framing for Bully Algorithm messages.

Uses length-prefixed UTF-8 JSON framing over TCP sockets so message boundaries
are preserved cleanly regardless of OS packet segmentation.
"""

from dataclasses import dataclass, field
from enum import Enum
import json
import socket
import struct
import time
from typing import Any, Dict, Optional

HEADER_FORMAT = "!I"  # 4-byte unsigned big-endian payload length
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
MAX_MESSAGE_BYTES = 64 * 1024  # 64 KiB safety limit


class MessageType(str, Enum):
    """Message types exchanged between Bully nodes."""

    ELECTION = "ELECTION"
    OK = "OK"
    COORDINATOR = "COORDINATOR"
    HEARTBEAT = "HEARTBEAT"
    HEARTBEAT_ACK = "HEARTBEAT_ACK"


@dataclass
class Message:
    """Structured protocol message."""

    msg_type: MessageType
    sender_id: int
    timestamp: float = field(default_factory=time.time)
    payload: Dict[str, Any] = field(default_factory=dict)

    def encode(self) -> bytes:
        """Serialize the message into a length-prefixed JSON byte frame."""
        body = json.dumps(
            {
                "type": self.msg_type.value,
                "sender_id": self.sender_id,
                "timestamp": self.timestamp,
                "payload": self.payload,
            },
            separators=(",", ":"),
        ).encode("utf-8")
        if len(body) > MAX_MESSAGE_BYTES:
            raise ValueError(f"Message too large: {len(body)} bytes")
        return struct.pack(HEADER_FORMAT, len(body)) + body

    @classmethod
    def decode(cls, raw_body: bytes) -> "Message":
        """Deserialize a UTF-8 JSON body into a Message object."""
        data = json.loads(raw_body.decode("utf-8"))
        return cls(
            msg_type=MessageType(data["type"]),
            sender_id=int(data["sender_id"]),
            timestamp=float(data.get("timestamp", time.time())),
            payload=dict(data.get("payload", {})),
        )


def _recv_exact(sock: socket.socket, num_bytes: int) -> Optional[bytes]:
    """Read exactly `num_bytes` from a TCP socket, or return None on EOF."""
    chunks = []
    remaining = num_bytes
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_message(sock: socket.socket) -> Optional[Message]:
    """Receive one length-prefixed Message from an open TCP socket."""
    header = _recv_exact(sock, HEADER_SIZE)
    if header is None:
        return None
    (length,) = struct.unpack(HEADER_FORMAT, header)
    if length == 0 or length > MAX_MESSAGE_BYTES:
        raise ValueError(f"Invalid message length: {length}")
    body = _recv_exact(sock, length)
    if body is None:
        return None
    return Message.decode(body)


def send_message(sock: socket.socket, message: Message) -> None:
    """Send one length-prefixed Message over an open TCP socket."""
    sock.sendall(message.encode())


def send_tcp_message(
    host: str,
    port: int,
    message: Message,
    timeout: float = 0.4,
    expect_reply: bool = False,
) -> Optional[Message]:
    """Open a TCP connection, send a message, and optionally read one reply.

    Raises OSError / socket.timeout if the peer is unreachable or does not reply.
    """
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        send_message(sock, message)
        if expect_reply:
            return recv_message(sock)
        return None

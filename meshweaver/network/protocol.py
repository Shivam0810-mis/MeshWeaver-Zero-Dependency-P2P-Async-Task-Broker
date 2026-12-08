from meshweaver.models.message import Message as BrokerMessage
from .ndjson import decode_message

CONTROL_MESSAGE_TYPES = {
    "HELLO",
    "HELLO_ACK",
    "PEER_REGISTER",
    "PEER_REGISTERED",
    "HEARTBEAT",
    "ERROR",
    "HEARTBEAT_ACK",
}

class Message:
    def __init__(self, msg_type: str, payload: dict):
        self.type = msg_type
        self.payload = payload


def parse_message(raw: bytes):
    """Parse either a control message or a shared broker message."""
    data = decode_message(raw)

    if not isinstance(data, dict):
        raise ValueError("Message must be a JSON object")

    # Shared broker protocol message
    if "message_type" in data:
        return BrokerMessage.from_dict(data)

    # Existing network control protocol
    msg_type = data.get("type")
    if not msg_type or msg_type not in CONTROL_MESSAGE_TYPES:
        raise ValueError(f"Invalid or missing message type: {msg_type}")

    payload = data.get("payload", {})
    if not isinstance(payload, dict):
        raise ValueError("Payload must be a dict")

    return Message(msg_type, payload)

# Backward compatibility for existing network tests
MESSAGE_TYPES = CONTROL_MESSAGE_TYPES

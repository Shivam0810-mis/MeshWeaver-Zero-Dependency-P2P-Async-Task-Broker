from .ndjson import decode_message

MESSAGE_TYPES = {"HELLO", "HELLO_ACK", "PEER_REGISTER","PEER_REGISTERED", "HEARTBEAT","ERROR","HEARTBEAT_ACK"}


class Message:
    def __init__(self, msg_type: str, payload: dict):
        self.type = msg_type
        self.payload = payload


def parse_message(raw: bytes) -> Message:
    """Parse raw NDJSON bytes into a Message. Raises ValueError on invalid."""
    data = decode_message(raw)
    if not isinstance(data, dict):
        raise ValueError("Message must be a JSON object")
    msg_type = data.get("type")
    if not msg_type or msg_type not in MESSAGE_TYPES:
        raise ValueError(f"Invalid or missing message type: {msg_type}")
    payload = data.get("payload", {})
    if not isinstance(payload, dict):
        raise ValueError("Payload must be a dict")
    return Message(msg_type, payload)
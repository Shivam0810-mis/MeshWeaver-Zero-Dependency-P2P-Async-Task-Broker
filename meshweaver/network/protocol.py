
"""TCP wire protocol definitions and backward-compatible message validation."""

from .ndjson import decode_message


MESSAGE_TYPES = {
    # Peer connection and registration
    "HELLO",
    "HELLO_ACK",
    "PEER_REGISTER",
    "PEER_REGISTERED",

    # Peer health
    "HEARTBEAT",
    "HEARTBEAT_ACK",
    "PEER_LIST",

    # General errors
    "ERROR",

    # Task lifecycle
    "TASK_SUBMIT",
    "TASK_ACK",
    "TASK_REJECT",
    "TASK_STARTED",
    "TASK_RESULT",
    "TASK_FAILED",
    "STATUS_REQUEST",
}


class Message:
    """Validated TCP message with optional shared-message metadata."""

    def __init__(
        self,
        msg_type: str,
        payload: dict,
        sender_id=None,
        message_id=None,
        timestamp=None,
        version=None,
    ):
        self.type = msg_type
        self.payload = payload
        self.sender_id = sender_id
        self.message_id = message_id
        self.timestamp = timestamp
        self.version = version

    def to_dict(self):
        """Convert to the TCP wire format."""
        result = {
            "type": self.type,
            "payload": self.payload,
        }

        if self.sender_id is not None:
            result["sender_id"] = self.sender_id
        if self.message_id is not None:
            result["message_id"] = self.message_id
        if self.timestamp is not None:
            result["timestamp"] = self.timestamp
        if self.version is not None:
            result["version"] = self.version

        return result

    def to_shared_dict(self):
        """Convert to the shared MeshWeaver Message dictionary."""
        result = {
            "message_type": self.type,
            "payload": self.payload,
        }

        if self.sender_id is not None:
            result["sender_id"] = self.sender_id
        if self.message_id is not None:
            result["message_id"] = self.message_id
        if self.timestamp is not None:
            result["timestamp"] = self.timestamp
        if self.version is not None:
            result["version"] = self.version

        return result


def parse_message(raw: bytes) -> Message:
    """Parse legacy TCP or shared MeshWeaver NDJSON messages."""

    data = decode_message(raw)

    if not isinstance(data, dict):
        raise ValueError("Message must be a JSON object")

    legacy_type = data.get("type")
    shared_type = data.get("message_type")

    if legacy_type is not None and shared_type is not None:
        if legacy_type != shared_type:
            raise ValueError("Conflicting type and message_type fields")

    msg_type = legacy_type if legacy_type is not None else shared_type

    if not isinstance(msg_type, str) or not msg_type:
        raise ValueError("Invalid or missing message type")

    if msg_type not in MESSAGE_TYPES:
        raise ValueError(f"Invalid or unsupported message type: {msg_type}")

    payload = data.get("payload", {})

    if not isinstance(payload, dict):
        raise ValueError("Payload must be a dict")

    sender_id = data.get("sender_id")
    message_id = data.get("message_id")
    timestamp = data.get("timestamp")
    version = data.get("version")

    if sender_id is not None:
        if not isinstance(sender_id, str) or not sender_id:
            raise ValueError("Invalid sender_id")

    if message_id is not None:
        if not isinstance(message_id, str) or not message_id:
            raise ValueError("Invalid message_id")

    if timestamp is not None and not isinstance(timestamp, str):
        raise ValueError("Invalid timestamp")

    if version is not None:
        if not isinstance(version, int) or isinstance(version, bool) or version != 1:
            raise ValueError("Unsupported message version")

    return Message(
        msg_type=msg_type,
        payload=payload,
        sender_id=sender_id,
        message_id=message_id,
        timestamp=timestamp,
        version=version,
    )

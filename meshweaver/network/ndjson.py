import json

MAX_MESSAGE_SIZE = 1024 * 1024


def encode_message(message: dict) -> bytes:
    data = (json.dumps(message) + "\n").encode("utf-8")
    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError(f"Message too large: {len(data)} bytes")
    return data


def decode_message(data: bytes) -> dict:
    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError(F"Message too large: {len(data)} bytes")
    text = data.decode("utf-8").strip()
    if not text:
        raise ValueError("Empty message")
    return json.loads(text)

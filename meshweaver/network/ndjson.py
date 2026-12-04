import json


def encode_message(message: dict) -> bytes:
    return (json.dumps(message) + "\n").encode("utf-8")


def decode_message(data: bytes) -> dict:
    text = data.decode("utf-8").strip()
    if not text:
        raise ValueError("Empty message")
    return json.loads(text)

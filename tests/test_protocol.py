import unittest
from meshweaver.network.ndjson import encode_message
from meshweaver.network.protocol import parse_message, Message

class TestProtocol(unittest.TestCase):
    def test_parse_valid_message(self):
        raw = encode_message({"type": "HELLO", "payload": {"peer_id": "p1"}})
        msg = parse_message(raw)
        self.assertEqual(msg.type, "HELLO")
        self.assertEqual(msg.payload, {"peer_id": "p1"})

    def test_parse_invalid_type_raises(self):
        raw = encode_message({"type": "UNKNOWN", "payload": {}})
        with self.assertRaises(ValueError):
            parse_message(raw)

    def test_parse_missing_type_raises(self):
        raw = encode_message({"payload": {}})
        with self.assertRaises(ValueError):
            parse_message(raw)

    def test_parse_invalid_payload_raises(self):
        raw = encode_message({"type": "HELLO", "payload": "not a dict"})
        with self.assertRaises(ValueError):
            parse_message(raw)

if __name__ == "__main__":
    unittest.main()
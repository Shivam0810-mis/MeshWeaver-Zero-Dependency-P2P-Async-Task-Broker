import unittest
from meshweaver.network.ndjson import encode_message, decode_message
from meshweaver.network.protocol import parse_message, MESSAGE_TYPES

class TestProtocolCompatibility(unittest.TestCase):
    def test_all_message_types_parse(self):
        for msg_type in MESSAGE_TYPES:
            if msg_type == "ERROR":
                continue
            raw = encode_message({"type": msg_type, "payload": {"peer_id": "p1"}})
            msg = parse_message(raw)
            self.assertEqual(msg.type, msg_type)

    def test_error_message_parses(self):
         raw = encode_message({"type": "ERROR", "payload": {"reason": "test"}})
         msg = parse_message(raw)
         self.assertEqual(msg.type, "ERROR")

if __name__ == "__main__":
    unittest.main()

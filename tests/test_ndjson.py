import unittest
from meshweaver.network.ndjson import encode_message, decode_message

class TestNDJSON(unittest.TestCase):
    def test_encode_decode_roundtrip(self):
        msg = {"type": "HELLO", "payload": {"peer_id": "p1"}}
        encoded = encode_message(msg)
        decoded = decode_message(encoded)
        self.assertEqual(decoded, msg)

    def test_decode_invalid_json_raises(self):
        with self.assertRaises(ValueError):
            decode_message(b"not json\n")

    def test_decode_empty_raises(self):
        with self.assertRaises(ValueError):
            decode_message(b"")

if __name__ == "__main__":
    unittest.main()            

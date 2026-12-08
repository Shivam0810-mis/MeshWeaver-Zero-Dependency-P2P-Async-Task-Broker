import unittest
from meshweaver.network.ndjson import encode_message, decode_message, MAX_MESSAGE_SIZE

class TestNDJSONLARGE(unittest.TestCase):
    def test_large_message_within_limit(self):
        msg = {"Type": "HELLO", "payload": {"data": "x" * 100000}}
        encoded = encode_message(msg)
        decoded = decode_message(encoded)
        self.assertEqual(decoded, msg)

    def test_message_too_large_raises(self):
        msg = {"type": "HELLO", "payload": {"data": "x" * (MAX_MESSAGE_SIZE + 1)}}
        with self.assertRaises(ValueError):
            encode_message(msg)


if __name__ == "__main__":
    unittest.main()            


import unittest
from meshweaver.network.config import NetworkConfig

class TestNetworkConfig(unittest.TestCase):
    def test_valid_config(self):
        config = NetworkConfig(host="127.0.0.1", port=8888)
        self.assertEqual(config.host, "127.0.0.1")
        self.assertEqual(config.port, 8888)

    def test_invalid_port_raises(self):
        with self.assertRaises(ValueError):
            NetworkConfig(port=0)

    def test_invalid_host_raises(self):
        with self.assertRaises(ValueError):
            NetworkConfig(host="invalid_host_123")

    def test_invalid_heartbeat_raises(self):
        with self.assertRaises(ValueError):
            NetworkConfig(heartbeat_interval=-1)

    def test_invalid_connection_limit_raises(self):
        with self.assertRaises(ValueError):
            NetworkConfig(max_connections_per_peer=0)

if __name__ == "__main__":
    unittest.main()
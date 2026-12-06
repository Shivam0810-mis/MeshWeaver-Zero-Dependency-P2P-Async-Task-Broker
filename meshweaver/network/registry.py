import time


class Peer:
    def __init__(self, peer_id: str, host: str, port: int):
        self.peer_id = peer_id
        self.host = host
        self.port = port
        self.last_seen = time.time()
        self.health = "ONLINE"
        self.connection_count = 0


class PeerRegistry:
    def __init__(self, max_connections_per_peer: int = 5, dead_peer_threshold: float = 60.0):
        self._peers = {}
        self.max_connections_per_peer = max_connections_per_peer
        self.dead_peer_threshold = dead_peer_threshold

    def add_peer(self, peer_id: str, host: str, port: int) -> Peer:
        peer = Peer(peer_id, host, port)
        self._peers[peer_id] = peer
        return peer

    def remove_peer(self, peer_id: str):
        self._peers.pop(peer_id, None)

    def get_peer(self, peer_id: str):
        return self._peers.get(peer_id)

    def list_peers(self):
        return list(self._peers.values())

    def update_last_seen(self, peer_id: str):
        if peer_id in self._peers:
            self._peers[peer_id].last_seen = time.time()

    def can_accept_connection(self, peer_id: str) -> bool:
        peer = self._peers.get(peer_id)
        if not peer:
            return True
        return peer.connection_count < self.max_connections_per_peer

    def increment_connection(self, peer_id: str):
        if peer_id in self._peers:
            self._peers[peer_id].connection_count += 1

    def decrement_connection(self, peer_id: str):
        if peer_id in self._peers:
            self._peers[peer_id].connection_count = max(0, self._peers[peer_id].connection_count - 1)

    def cleanup_dead_peers(self, health_tracker):
        now = time.time()
        dead_ids = [
            peer.peer_id for peer in self.list_peers()
            if peer.health == "UNHEALTHY" and (now - peer.last_seen) > self.dead_peer_threshold
        ]
        for peer_id in dead_ids:
            self.remove_peer(peer_id)
        return dead_ids     
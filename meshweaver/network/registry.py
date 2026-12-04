import time


class Peer:
    def __init__(self, peer_id: str, host: str, port: int):
        self.peer_id = peer_id
        self.host = host
        self.port = port
        self.last_seen = time.time()
        self.health = "ONLINE"
class PeerRegistry:
    def __init__(self):
        self._peers = {}

    def add_peer(self, peer_id:str, host: str, port: int)->Peer:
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
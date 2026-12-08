import ipaddress


class NetworkConfig:
    def __init__(self, host="127.0.0.1", port=8888, heartbeat_interval=5.0,
                 stale_threshold=10.0, max_connections_per_peer=5,
                 dead_peer_threshold=60.0, max_message_size=1024*1024):
        self.host = host
        self.port = port
        self.heartbeat_interval = heartbeat_interval
        self.stale_threshold = stale_threshold
        self.max_connections_per_peer = max_connections_per_peer
        self.dead_peer_threshold = dead_peer_threshold
        self.max_message_size = max_message_size
        self.validate()

    def validate(self):
        errors = []
        
        try:
            ipaddress.ip_address(self.host)
        except ValueError:
            if self.host != "localhost":
                errors.append(f"Invalid host: {self.host}")
        
        if not (1 <= self.port <= 65535):
            errors.append(f"Invalid port: {self.port} (must be 1-65535)")
      
        if self.heartbeat_interval <= 0:
            errors.append(f"Invalid heartbeat_interval: {self.heartbeat_interval}")
        
        if self.stale_threshold <= 0:
            errors.append(f"Invalid stale_threshold: {self.stale_threshold}")
       
        if self.max_connections_per_peer < 1:
            errors.append(f"Invalid max_connections_per_peer: {self.max_connections_per_peer}")
        
        if self.dead_peer_threshold <= 0:
            errors.append(f"Invalid dead_peer_threshold: {self.dead_peer_threshold}")
       
        if self.max_message_size < 1024:
            errors.append(f"Invalid max_message_size: {self.max_message_size}")
        
        if errors:
            raise ValueError("; ".join(errors))
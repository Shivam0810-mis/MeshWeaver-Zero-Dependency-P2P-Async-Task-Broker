import time

HEALTH_ONLINE = "ONLINE"
HEALTH_STALE ="STALE"
HEALTH_UNHEALTHY ="UNHEALTHY"


class HealthTracker:
    def __init__(self, stale_threshold: float = 10.0):
        self.stale_threshold = stale_threshold

    def is_stale(self, last_seen: float) -> bool:
        return (time.time() - last_seen) > self.stale_threshold

    def get_health(self, last_seen: float) -> str:
        if self.is_stale(last_seen):
            return HEALTH_UNHEALTHY
        return HEALTH_ONLINE   

    def mark_stale_peers(self, registry):
        now = time.time()
        for peer in registry.list_peers():
            if (now - peer.last_seen) > self.stale_threshold:
                peer.health = HEALTH_UNHEALTHY
            else:
                peer.health = HEALTH_ONLINE

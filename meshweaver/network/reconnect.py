import asyncio


class ReconnectPolicy:
    def __init__(self, base_delay: float = 1.0, max_delay: float = 30.0, max_attempts: int = 5):
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.max_attempts = max_attempts
        self.attempt = 0

    def next_delay(self) -> float:
        delay = self.base_delay * (2 ** self.attempt)
        self.attempt += 1
        return min(delay, self.max_delay)

    def can_retry(self) -> bool:
        return self.attempt < self.max_attempts

    def reset(self):
        self.attempt = 0


async def reconnect_with_backoff(client, policy: ReconnectPolicy):
    while policy.can_retry():
        try:
            await client.connect()
            policy.reset()
            return True
        except (ConnectionError, OSError):
            delay = policy.next_delay()
            await asyncio.sleep(delay)
    return False
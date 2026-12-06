import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

MAX_ATTEMPTS_LIMIT = 10
MAX_ACK_TIMEOUT = 300.0
MAX_DEADLINE_SECONDS = 7 * 24 * 3600.0


class BrokerConfigError(ValueError):
    """Raised when broker configuration values are invalid."""


def _is_number(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(value)
    )


@dataclass(frozen=True)
class BrokerConfig:
    max_attempts: int = 3
    ack_timeout: float = 5.0
    default_deadline_seconds: Optional[float] = None

    def __post_init__(self) -> None:
        errors = []
        if (
            isinstance(self.max_attempts, bool)
            or not isinstance(self.max_attempts, int)
            or not 1 <= self.max_attempts <= MAX_ATTEMPTS_LIMIT
        ):
            errors.append(
                f"max_attempts must be an integer 1-{MAX_ATTEMPTS_LIMIT}, "
                f"got {self.max_attempts!r}"
            )
        if not _is_number(self.ack_timeout) or not (
            0 < self.ack_timeout <= MAX_ACK_TIMEOUT
        ):
            errors.append(
                f"ack_timeout must be a number in (0, {MAX_ACK_TIMEOUT}], "
                f"got {self.ack_timeout!r}"
            )
        if self.default_deadline_seconds is not None and (
            not _is_number(self.default_deadline_seconds)
            or not 0 < self.default_deadline_seconds <= MAX_DEADLINE_SECONDS
        ):
            errors.append(
                "default_deadline_seconds must be None or a number in "
                f"(0, {MAX_DEADLINE_SECONDS}], "
                f"got {self.default_deadline_seconds!r}"
            )
        if errors:
            raise BrokerConfigError("; ".join(errors))

    def deadline_from(
        self, now: Optional[datetime] = None
    ) -> Optional[datetime]:
        if self.default_deadline_seconds is None:
            return None
        base = now if now is not None else datetime.now(timezone.utc)
        if base.tzinfo is None or base.utcoffset() is None:
            raise BrokerConfigError("now must be timezone-aware.")
        return base.astimezone(timezone.utc) + timedelta(
            seconds=self.default_deadline_seconds
        )

    def task_options(self, now: Optional[datetime] = None) -> Dict[str, Any]:
        return {
            "max_attempts": self.max_attempts,
            "deadline_at": self.deadline_from(now),
        }

    def dispatch_options(self) -> Dict[str, Any]:
        return {"ack_timeout": float(self.ack_timeout)}



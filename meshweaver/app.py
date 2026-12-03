"""Application bootstrap and lifecycle management for MeshWeaver."""

from typing import Any, Dict, Optional

from .broker import Broker
from .config.loader import load_config
from .core.errors import ConfigurationError
from .core.logging_config import configure_logging, get_logger
from .storage.database import Database


class MeshWeaverApp:
    """Coordinate configuration, logging, storage, and broker startup."""

    def __init__(self, config_path: Optional[str] = None) -> None:
        self.config_path = config_path
        self.config: Optional[Dict[str, Any]] = None
        self.database: Optional[Database] = None
        self.broker: Optional[Broker] = None
        self._started = False
        self.logger = get_logger("app")

    @property
    def is_running(self) -> bool:
        """Return whether the application has completed startup."""
        return self._started

    def start(self) -> "MeshWeaverApp":
        """Initialize application dependencies and restore broker state."""
        if self._started:
            return self

        try:
            self.config = load_config(self.config_path)
            configure_logging()
            self.logger = get_logger("app")

            database_path = self.config.get("database_path")
            if not isinstance(database_path, str) or not database_path.strip():
                raise ConfigurationError(
                    "Configuration must contain a non-empty database_path."
                )

            self.database = Database(database_path)
            self.database.initialize()

            self.broker = Broker(database=self.database)
            self._started = True

            self.logger.info("MeshWeaver application started.")
            return self

        except Exception:
            self.broker = None
            self.database = None
            self.config = None
            self._started = False
            raise

    def stop(self) -> None:
        """Release application references and mark the application stopped."""
        if not self._started:
            return

        self.logger.info("MeshWeaver application stopped.")
        self.broker = None
        self.database = None
        self.config = None
        self._started = False

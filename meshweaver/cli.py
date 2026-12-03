"""Command-line interface for MeshWeaver."""

import argparse
import asyncio
import logging
from typing import Optional, Sequence

from .app import MeshWeaverApp


async def _run_application(app: MeshWeaverApp) -> None:
    """Keep the initialized application running until interrupted."""
    app.start()
    try:
        await asyncio.Event().wait()
    finally:
        app.stop()


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run MeshWeaver from the command line."""
    parser = argparse.ArgumentParser(
        description="Start the MeshWeaver task broker application."
    )
    parser.add_argument(
        "--config",
        dest="config_path",
        help="Path to the JSON configuration file.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Initialize configuration and storage, then exit.",
    )
    args = parser.parse_args(argv)

    app = MeshWeaverApp(config_path=args.config_path)

    try:
        if args.check:
            app.start()
            app.stop()
            print("MeshWeaver configuration and storage check passed.")
            return 0

        asyncio.run(_run_application(app))
        return 0

    except KeyboardInterrupt:
        print("\nMeshWeaver shutdown requested.")
        return 0
    except Exception as exc:
        logging.getLogger("meshweaver.cli").error(
            "MeshWeaver could not start: %s", exc
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

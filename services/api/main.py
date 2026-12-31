"""Entrypoint for the FastAPI read API."""

from __future__ import annotations

import uvicorn

from services.common.config import Settings
from services.common.logging import configure_logging


def main() -> None:
    settings = Settings.from_env()
    configure_logging("api", settings.log_level)
    uvicorn.run(
        "services.api.app:app",
        host="0.0.0.0",
        port=settings.api_port,
        workers=2,
        access_log=False,
        log_level=settings.log_level.lower(),
    )


if __name__ == "__main__":
    main()

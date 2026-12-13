import logging
from logging.handlers import RotatingFileHandler
from threading import Lock

from config import ScraperConfig, config


LOGGER_NAME = "web_scraping_etl"
_setup_lock = Lock()


def setup_logger(settings: ScraperConfig = config) -> logging.Logger:
    """Configure the application logger once at startup."""

    logger = logging.getLogger(LOGGER_NAME)

    with _setup_lock:

        # Prevent duplicate log handlers
        if logger.handlers:
            return logger

        settings.log_dir.mkdir(parents=True, exist_ok=True)

        logger.setLevel(logging.DEBUG)
        logger.propagate = False

        # Standard log format
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(threadName)s | "
            "%(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        # Rotating file handler
        file_handler = RotatingFileHandler(
            settings.log_dir / "pipeline.log",
            maxBytes=2 * 1024 * 1024,
            backupCount=3,
            encoding="utf-8",
        )

        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(formatter)

        # Console handler
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        console_handler.setFormatter(formatter)

        # Register handlers
        logger.addHandler(file_handler)
        logger.addHandler(console_handler)

    return logger

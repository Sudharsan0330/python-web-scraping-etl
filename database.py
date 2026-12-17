"""MySQL 8.0.19+ loader for validated and image-enriched book inventory.

DatabaseLoader.load() accepts DataProcessor.process().processed or
ImageProcessor.process().processed. Configure MYSQL_* environment variables
before running. No credentials belong in this repository.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from numbers import Integral
import os
import re
from typing import Callable

import pandas as pd
from pandas.api.types import is_bool

from cancellation import PipelineStopped, StopToken
from config import ScraperConfig, config
from logging_utils import setup_logger
from data_processor import PROCESSED_COLUMNS
from image_processor import IMAGE_COLUMNS


TABLE_NAME = "books"
MAX_INT64 = 2**63 - 1
COLUMNS = (*PROCESSED_COLUMNS, *IMAGE_COLUMNS)
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS books (
    upc VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    title TEXT NOT NULL,
    category TEXT NOT NULL,
    price_gbp DECIMAL(19,2) NOT NULL,
    price_pence BIGINT UNSIGNED NOT NULL,
    stock_quantity BIGINT UNSIGNED NOT NULL,
    in_stock BOOLEAN NOT NULL,
    rating TINYINT UNSIGNED NOT NULL,
    review_count BIGINT UNSIGNED NOT NULL,
    image_url TEXT NULL,
    product_url TEXT NOT NULL,
    scraped_at_utc DATETIME(6) NOT NULL,
    image_status VARCHAR(20) NOT NULL,
    image_local_path TEXT NULL,
    image_width INT UNSIGNED NULL,
    image_height INT UNSIGNED NULL,
    image_size_bytes BIGINT UNSIGNED NULL,
    image_error TEXT NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),
    INDEX idx_books_scraped_at (scraped_at_utc)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""


class DatabaseLoadError(RuntimeError):
    """Database setup or loading did not complete successfully."""


@dataclass(frozen=True)
class DatabaseConfig:
    user: str
    password: str = field(repr=False)
    host: str = "127.0.0.1"
    port: int = 3306
    database: str = "books_etl"
    batch_size: int = 100
    connection_timeout: int = 10

    def __post_init__(self):
        if not self.user.strip() or not self.host.strip():
            raise ValueError("MySQL user and host must not be empty")
        if not re.fullmatch(r"[A-Za-z0-9_]{1,64}", self.database):
            raise ValueError("Invalid MySQL database name")
        if not 1 <= self.port <= 65535:
            raise ValueError("Invalid MySQL port")
        if not 1 <= self.batch_size <= 500:
            raise ValueError("Batch size must be between 1 and 500")
        if self.connection_timeout <= 0:
            raise ValueError("Connection timeout must be positive")

    @classmethod
    def from_env(cls):
        if "MYSQL_USER" not in os.environ or "MYSQL_PASSWORD" not in os.environ:
            raise ValueError("Set MYSQL_USER and MYSQL_PASSWORD before loading")
        return cls(
            user=os.environ["MYSQL_USER"],
            password=os.environ["MYSQL_PASSWORD"],
            host=os.getenv("MYSQL_HOST", "127.0.0.1"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE", "books_etl"),
            batch_size=int(os.getenv("MYSQL_BATCH_SIZE", "100")),
        )


@dataclass(frozen=True)
class DatabaseLoadResult:
    submitted_count: int
    affected_rows: int
    batch_count: int


def _connect(**kwargs):
    # Import only when a real connection is needed, allowing isolated unit tests.
    import mysql.connector
    return mysql.connector.connect(**kwargs)


def _text(value, name: str, optional: bool = False):
    if pd.isna(value):
        if optional:
            return None
        raise ValueError(f"{name} is missing")
    result = str(value).strip()
    if not result:
        if optional:
            return None
        raise ValueError(f"{name} is empty")
    return result


def _integer(value, name: str, maximum: int = MAX_INT64, optional=False):
    if pd.isna(value) and optional:
        return None
    if not isinstance(value, Integral) or isinstance(value, bool):
        raise ValueError(f"{name} must be an integer")
    result = int(value)
    if not 0 <= result <= maximum:
        raise ValueError(f"{name} is out of range")
    return result


def _utc_datetime(value):
    timestamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("scraped_at_utc must include a time zone")
    # MySQL DATETIME stores the UTC wall-clock value without a timezone offset.
    result = timestamp.astimezone(timezone.utc).replace(tzinfo=None)
    if result.year < 1000:
        raise ValueError("Timestamp is outside MySQL DATETIME range")
    return result


def _row_values(row: dict) -> tuple:
    upc = _text(row["upc"], "upc").lower()
    if not re.fullmatch(r"[a-z0-9]{1,128}", upc):
        raise ValueError("Invalid UPC")
    pence = _integer(row["price_pence"], "price_pence")
    price = Decimal(str(row["price_gbp"]))
    if not price.is_finite() or price != Decimal(pence).scaleb(-2):
        raise ValueError("Price GBP and integer pence disagree")
    stock = _integer(row["stock_quantity"], "stock_quantity")
    rating = _integer(row["rating"], "rating", 5)
    if rating == 0:
        raise ValueError("Rating must be between 1 and 5")
    in_stock = row["in_stock"]
    if pd.isna(in_stock) or not is_bool(in_stock):
        raise ValueError("in_stock must be a boolean")
    if bool(in_stock) != (stock > 0):
        raise ValueError("Stock status disagrees with quantity")

    status = _text(row.get("image_status", "not_processed"), "image_status")
    if status not in {"downloaded", "missing", "failed", "not_processed"}:
        raise ValueError("Unknown image status")
    path = _text(row.get("image_local_path"), "image_local_path", optional=True)
    width = _integer(row.get("image_width"), "image_width", 2**32-1, optional=True)
    height = _integer(row.get("image_height"), "image_height", 2**32-1, optional=True)
    size = _integer(row.get("image_size_bytes"), "image_size_bytes", optional=True)
    if status == "downloaded" and (not path or not width or not height or not size):
        raise ValueError("Downloaded image is missing its file metadata")
    if status != "downloaded" and any(v is not None for v in (path, width, height, size)):
        raise ValueError("Non-downloaded image must not contain file metadata")
    return (
        upc, _text(row["title"], "title"), _text(row["category"], "category"),
        price, pence, stock, bool(in_stock), rating,
        _integer(row["review_count"], "review_count"),
        _text(row["image_url"], "image_url", optional=True),
        _text(row["product_url"], "product_url"), _utc_datetime(row["scraped_at_utc"]),
        status, path, width, height, size,
        _text(row.get("image_error"), "image_error", optional=True),
    )


def prepare_rows(processed: pd.DataFrame) -> list[tuple]:
    """Convert Pandas scalars to MySQL-compatible Python values before SQL."""
    if not isinstance(processed, pd.DataFrame):
        raise TypeError("Expected a Pandas DataFrame")
    if not processed.columns.is_unique:
        raise ValueError("Duplicate DataFrame column names")
    missing = set(PROCESSED_COLUMNS).difference(processed.columns)
    if missing:
        raise ValueError(f"Missing required columns: {', '.join(sorted(missing))}")
    present_images = set(IMAGE_COLUMNS).intersection(processed.columns)
    if present_images and present_images != set(IMAGE_COLUMNS):
        raise ValueError("Image metadata columns must be supplied together")
    rows, seen = [], set()
    for index, row in enumerate(processed.to_dict(orient="records"), start=1):
        try:
            values = _row_values(row)
        except (ValueError, TypeError, ArithmeticError) as exc:
            raise ValueError(f"Invalid processed row {index}: {exc}") from exc
        if values[0] in seen:
            raise ValueError(f"Duplicate UPC at row {index}; run DataProcessor first")
        seen.add(values[0])
        rows.append(values)
    # Consistent key order reduces lock-order contention between concurrent loads.
    return sorted(rows, key=lambda row: row[0])


def build_upsert_sql(count: int) -> str:
    """Use bound values and a row alias (MySQL 8.0.19+), never user SQL."""
    if not 1 <= count <= 500:
        raise ValueError("Invalid SQL batch size")
    columns = ", ".join(f"`{name}`" for name in COLUMNS)
    row_placeholders = "(" + ", ".join(["%s"] * len(COLUMNS)) + ")"
    placeholders = ", ".join([row_placeholders] * count)
    # Assign the source timestamp LAST: every earlier comparison must use
    # the original stored timestamp, not the newly assigned one.
    changes = [
        f"`{name}` = IF(incoming.`scraped_at_utc` >= books.`scraped_at_utc`, "
        f"incoming.`{name}`, books.`{name}`)"
        for name in COLUMNS if name not in {"upc", "scraped_at_utc"}
    ]
    changes.append("`scraped_at_utc` = GREATEST(books.`scraped_at_utc`, incoming.`scraped_at_utc`)")
    return (f"INSERT INTO books ({columns}) VALUES {placeholders} AS incoming "
            "ON DUPLICATE KEY UPDATE " + ", ".join(changes))


class DatabaseLoader:
    """Initialise a table and atomically load batches keyed by unique UPC."""

    def __init__(self, settings: ScraperConfig = config,
                 db_config: DatabaseConfig | None = None,
                 connect: Callable | None = None):
        self.settings = settings
        self.db = db_config if db_config is not None else DatabaseConfig.from_env()
        self.logger = setup_logger(settings)
        self._connect = connect if connect is not None else _connect
        self.stop_token = StopToken()

    def set_stop_token(self, token):
        self.stop_token = token

    def load(self, processed: pd.DataFrame) -> DatabaseLoadResult:
        self.stop_token.check()
        rows = prepare_rows(processed)
        if not rows:
            self.logger.info("MySQL load skipped: no validated records")
            return DatabaseLoadResult(0, 0, 0)
        connection = cursor = None
        affected = batches = 0
        try:
            connection = self._connect(
                host=self.db.host, port=self.db.port, user=self.db.user,
                password=self.db.password, database=self.db.database,
                connection_timeout=self.db.connection_timeout,
                charset="utf8mb4", autocommit=False,
            )
            self.stop_token.check()
            cursor = connection.cursor()
            cursor.execute("SET SESSION time_zone = '+00:00'")
            # DDL commits separately in MySQL; only the DML batches are atomic.
            cursor.execute(CREATE_TABLE_SQL)
            connection.commit()
            connection.start_transaction()
            for offset in range(0, len(rows), self.db.batch_size):
                self.stop_token.check()
                batch = rows[offset:offset+self.db.batch_size]
                params = tuple(value for row in batch for value in row)
                cursor.execute(build_upsert_sql(len(batch)), params)
                affected += cursor.rowcount
                batches += 1
                self.logger.info("MySQL batch %d | Submitted: %d | Affected: %d",
                                 batches, len(batch), cursor.rowcount)
            self.stop_token.check()
            connection.commit()
        except PipelineStopped:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception as exc:
                    raise DatabaseLoadError("MySQL rollback could not be confirmed.") from exc
            self.logger.info("MySQL load cancelled before data commit")
            raise
        except Exception as exc:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    self.logger.error("MySQL rollback failed; verify server state")
            # Do not log connection arguments or passwords. Error messages
            # from external drivers may contain sensitive connection details.
            self.logger.error("MySQL load failed | %s", type(exc).__name__)
            raise DatabaseLoadError(
                "MySQL load failed. Check the database, credentials and server state."
            ) from exc
        finally:
            for resource in (cursor, connection):
                if resource is not None:
                    try:
                        resource.close()
                    except Exception:
                        self.logger.warning("Could not close a MySQL resource")

        # MySQL affected rows can be 0, 1 or 2 per upsert; this is not a
        # count of inserted records. submitted_count is the input row count.
        result = DatabaseLoadResult(len(rows), affected, batches)
        self.logger.info("MySQL load completed | Submitted: %d | Affected: %d | Batches: %d",
                         result.submitted_count, result.affected_rows, result.batch_count)
        return result

"""Transform raw BookScraper records into validated, deduplicated datasets."""

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from urllib.parse import urlsplit, urlunsplit

import pandas as pd

from config import ScraperConfig, config
from logging_utils import setup_logger

RAW_COLUMNS = (
    "upc", "title", "category", "price_raw", "availability_raw",
    "rating_raw", "review_count_raw", "image_url", "product_url",
    "scraped_at_utc",
)
PROCESSED_COLUMNS = (
    "upc", "title", "category", "price_gbp", "price_pence",
    "stock_quantity", "in_stock", "rating", "review_count", "image_url",
    "product_url", "scraped_at_utc",
)
REJECTED_COLUMNS = ("source_row", *RAW_COLUMNS, "rejection_type", "error_reason")
RATINGS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5}
MAX_INT64 = 2**63 - 1


@dataclass
class ProcessingResult:
    processed: pd.DataFrame
    rejected: pd.DataFrame
    input_count: int
    duplicate_count: int

    @property
    def accepted_count(self) -> int:
        return len(self.processed)

    @property
    def rejected_count(self) -> int:
        """Includes duplicate records for complete audit reconciliation."""
        return len(self.rejected)

    @property
    def invalid_count(self) -> int:
        return self.rejected_count - self.duplicate_count


class DataProcessor:
    """Apply source-specific validation and ETL transformation rules."""

    def __init__(self, settings: ScraperConfig = config):
        self.settings = settings
        self.logger = setup_logger(settings)
        self.source = urlsplit(settings.base_url)

    @staticmethod
    def _required(value: str) -> str:
        if not value:
            raise ValueError("required field is empty")
        return value

    @staticmethod
    def _upc(value: str) -> str:
        if not re.fullmatch(r"[A-Za-z0-9]+", value):
            raise ValueError("expected a non-empty alphanumeric UPC")
        return value.lower()

    @staticmethod
    def _integer(value: str) -> int:
        if not re.fullmatch(r"[0-9]+", value):
            raise ValueError("expected a non-negative integer")
        # Prevent overflow when converting to a Pandas nullable integer.
        digits = value.lstrip("0") or "0"
        if len(digits) > 19 or int(digits) > MAX_INT64:
            raise ValueError("integer exceeds supported range")
        return int(digits)

    @classmethod
    def _price(cls, value: str) -> int:
        """Return exact integer pence, without binary floating-point rounding."""
        match = re.fullmatch(r"\u00a3\s*([0-9]+)\.([0-9]{2})", value)
        if not match:
            raise ValueError("expected a GBP price such as GBP 12.34 (pound sign)")
        return cls._integer("".join(match.groups()))

    @classmethod
    def _stock(cls, value: str) -> int:
        if value.lower() == "out of stock":
            return 0
        match = re.fullmatch(r"In stock\s*\(([0-9]+)\s+available\)",
                             value, flags=re.IGNORECASE)
        if not match:
            raise ValueError("unrecognised stock availability")
        quantity = cls._integer(match.group(1))
        if quantity == 0:
            raise ValueError("in-stock status contradicts zero quantity")
        return quantity

    @staticmethod
    def _rating(value: str) -> int:
        match = re.fullmatch(r"(?:star-rating\s+)?(one|two|three|four|five)",
                             value, flags=re.IGNORECASE)
        if not match:
            raise ValueError("expected a rating between one and five")
        return RATINGS[match.group(1).lower()]

    def _url(self, value: str, optional: bool = False) -> str:
        if not value and optional:
            return ""
        if not value or re.search(r"\s", value):
            raise ValueError("missing or malformed URL")
        parts = urlsplit(value)
        if (parts.scheme not in {"http", "https"}
                or parts.scheme.lower() != self.source.scheme.lower()
                or parts.netloc.lower() != self.source.netloc.lower()
                or not parts.path or parts.path == "/"):
            raise ValueError("URL must point to a resource on the configured source")
        return urlunsplit((parts.scheme.lower(), parts.netloc.lower(),
                           parts.path, parts.query, ""))

    @staticmethod
    def _timestamp(value: str) -> str:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None or dt.utcoffset() is None:
            raise ValueError("timestamp must include a timezone")
        # A fixed-width UTC format also permits reliable chronological sorting.
        return dt.astimezone(timezone.utc).isoformat(timespec="microseconds")

    def _transform(self, row: dict) -> tuple[dict, list[str]]:
        output, errors = {}, []

        def apply(source, target, parser):
            try:
                output[target] = parser(row[source])
            except (ValueError, OverflowError) as exc:
                errors.append(f"{source}: {exc}")

        apply("upc", "upc", self._upc)
        apply("title", "title", self._required)
        apply("category", "category", self._required)
        apply("price_raw", "price_pence", self._price)
        apply("availability_raw", "stock_quantity", self._stock)
        apply("rating_raw", "rating", self._rating)
        apply("review_count_raw", "review_count", self._integer)
        apply("image_url", "image_url", lambda value: self._url(value, optional=True))
        apply("product_url", "product_url", self._url)
        apply("scraped_at_utc", "scraped_at_utc", self._timestamp)

        if not errors:
            output["price_gbp"] = Decimal(output["price_pence"]).scaleb(-2)
            output["in_stock"] = output["stock_quantity"] > 0
        return output, errors

    def process(self, records: Iterable[Mapping[str, object]] | pd.DataFrame) -> ProcessingResult:
        """Process BookScraper.scrape().records, preserving rejected raw rows."""
        if isinstance(records, pd.DataFrame):
            raw = records.copy()
        else:
            raw = pd.DataFrame.from_records(list(records))

        raw = raw.reindex(columns=RAW_COLUMNS).reset_index(drop=True)
        clean = raw.copy()
        for field in RAW_COLUMNS:
            clean[field] = (clean[field].astype("string")
                            .str.replace(r"\s+", " ", regex=True)
                            .str.strip().fillna(""))

        raw_rows = raw.to_dict(orient="records")
        candidates, rejected = [], []

        def reject(index: int, kind: str, reason: str):
            rejected.append({"source_row": index + 1, **raw_rows[index],
                             "rejection_type": kind, "error_reason": reason})

        for index, row in enumerate(clean.to_dict(orient="records")):
            transformed, errors = self._transform(row)
            if errors:
                reject(index, "validation", "; ".join(errors))
            else:
                candidates.append((index, transformed))

        # Retain the newest VALID snapshot per UPC and product URL.
        # Stable sorting preserves input order when timestamps are identical.
        candidates.sort(key=lambda item: item[1]["scraped_at_utc"], reverse=True)
        seen_upc, seen_urls = set(), set()
        accepted, duplicate_count = [], 0
        for index, row in candidates:
            duplicate_keys = []
            if row["upc"] in seen_upc:
                duplicate_keys.append("UPC")
            if row["product_url"] in seen_urls:
                duplicate_keys.append("product URL")
            if duplicate_keys:
                reject(index, "duplicate", "Duplicate " + " and ".join(duplicate_keys))
                duplicate_count += 1
                continue
            seen_upc.add(row["upc"])
            seen_urls.add(row["product_url"])
            accepted.append(row)

        accepted.sort(key=lambda row: row["product_url"])
        rejected.sort(key=lambda row: row["source_row"])
        processed_df = pd.DataFrame.from_records(accepted, columns=PROCESSED_COLUMNS)
        for field in ("price_pence", "stock_quantity", "rating", "review_count"):
            processed_df[field] = processed_df[field].astype("Int64")
        processed_df["in_stock"] = processed_df["in_stock"].astype("boolean")
        rejected_df = pd.DataFrame.from_records(rejected, columns=REJECTED_COLUMNS)
        rejected_df["source_row"] = rejected_df["source_row"].astype("Int64")

        result = ProcessingResult(processed_df, rejected_df, len(raw), duplicate_count)
        if result.input_count != result.accepted_count + result.rejected_count:
            raise RuntimeError("Data reconciliation failed")
        self.logger.info(
            "Transformation finished | Input: %d | Accepted: %d | Invalid: %d | Duplicates: %d",
            result.input_count, result.accepted_count, result.invalid_count,
            result.duplicate_count,
        )
        return result

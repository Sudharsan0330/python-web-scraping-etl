"""Orchestrate the Books to Scrape ETL pipeline and persist run audit files.

Use ETLPipeline(settings).run(download_images=True, load_to_mysql=False).
Database writes are opt-in; configure MYSQL_* before enabling them.
The returned PipelineResult contains a summary even for a failed run.
"""
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
from threading import Lock
from time import monotonic
from typing import Callable
from uuid import uuid4

import pandas as pd

from cancellation import PipelineStopped, StopToken
from config import ScraperConfig, config
from logging_utils import setup_logger
from data_processor import DataProcessor, RAW_COLUMNS
from image_processor import ImageProcessor, IMAGE_COLUMNS
from database import DatabaseLoader, DatabaseConfig


# One run at a time per process: image files are shared between runs.
_RUN_LOCK = Lock()
ProgressCallback = Callable[[str, int, str], None]


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _make_scraper(settings):
    # Selenium is imported only when a live scraper is requested.
    from scraper import BookScraper
    return BookScraper(settings)


def _atomic_write(path: Path, write: Callable) -> None:
    """Publish a complete file or leave the original file untouched."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="", dir=path.parent,
            prefix=f".{path.name}.", suffix=".tmp", delete=False,
        ) as stream:
            temporary = Path(stream.name)
            write(stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


@dataclass
class PipelineSummary:
    run_id: str
    started_at_utc: str
    finished_at_utc: str = ""
    duration_seconds: float = 0.0
    status: str = "running"
    stage: str = "initialising"
    pages_scraped: int = 0
    discovered_count: int = 0
    extracted_count: int = 0
    scrape_failed_count: int = 0
    scrape_unattempted_count: int = 0
    accepted_count: int = 0
    rejected_count: int = 0
    invalid_count: int = 0
    duplicate_count: int = 0
    images_requested: bool = True
    images_downloaded: int = 0
    images_missing: int = 0
    images_failed: int = 0
    images_skipped: int = 0
    images_stopped: int = 0
    database_status: str = "not_requested"
    database_submitted_count: int = 0
    database_affected_rows: int = 0
    database_batch_count: int = 0
    warnings: list[str] = field(default_factory=list)
    error: str = ""
    files: dict[str, str] = field(default_factory=dict)


@dataclass
class PipelineResult:
    summary: PipelineSummary
    processed: pd.DataFrame | None = None

    @property
    def successful(self) -> bool:
        return self.summary.status in {"completed", "completed_with_warnings"}


class ETLPipeline:
    """Connect the scraper, transformer, image processor and MySQL loader.

    Factories are injectable for offline tests. A progress callback receives
    (stage, percentage, message). It runs on the calling thread; a Tkinter
    client must marshal these events onto its UI thread via a queue.
    """

    def __init__(self, settings: ScraperConfig = config,
                 db_config: DatabaseConfig | None = None,
                 progress_callback: ProgressCallback | None = None,
                 scraper_factory: Callable = _make_scraper,
                 processor_factory: Callable = DataProcessor,
                 image_factory: Callable = ImageProcessor,
                 database_factory: Callable = DatabaseLoader,
                 stop_token: StopToken | None = None):
        self.settings = settings
        self.db_config = db_config
        self.logger = setup_logger(settings)
        self.progress_callback = progress_callback
        self.scraper_factory = scraper_factory
        self.processor_factory = processor_factory
        self.image_factory = image_factory
        self.database_factory = database_factory
        self.stop_token = stop_token or StopToken()

    def _cancellable(self, component):
        setter = getattr(component, "set_stop_token", None)
        if setter is not None:
            setter(self.stop_token)
        return component

    def _progress(self, summary: PipelineSummary, stage: str,
                  percentage: int, message: str) -> None:
        summary.stage = stage
        self.logger.info("Run %s | %s | %s%% | %s",
                         summary.run_id, stage, percentage, message)
        if self.progress_callback is not None:
            try:
                self.progress_callback(stage, percentage, message)
            except Exception as exc:
                # A UI observer failure must not interrupt the data pipeline.
                self.logger.warning("Progress callback failed | %s", type(exc).__name__)

    @staticmethod
    def _export(summary: PipelineSummary, label: str,
                path: Path, frame: pd.DataFrame) -> None:
        _atomic_write(path, lambda stream: frame.to_csv(stream, index=False))
        summary.files[label] = str(path.resolve())

    def run(self, *, download_images: bool = True,
            load_to_mysql: bool = False) -> PipelineResult:
        if not _RUN_LOCK.acquire(blocking=False):
            raise RuntimeError("Another ETL run is already active in this process")
        try:
            return self._run(download_images, load_to_mysql)
        finally:
            _RUN_LOCK.release()

    def _run(self, download_images: bool, load_to_mysql: bool) -> PipelineResult:
        started = monotonic()
        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "_" + uuid4().hex[:12]
        summary = PipelineSummary(
            run_id=run_id, started_at_utc=_utc_now(),
            images_requested=download_images,
            database_status="pending" if load_to_mysql else "not_requested",
        )
        raw_dir = self.settings.raw_data_dir / run_id
        processed_dir = self.settings.processed_data_dir / run_id
        rejected_dir = self.settings.rejected_data_dir / run_id
        report_path = processed_dir / "summary.json"
        final_data = None
        try:
            self.settings.create_directories()
            self.stop_token.check()
            self._progress(summary, "extract", 5, "Discovering and scraping product pages")
            scraped = self._cancellable(self.scraper_factory(self.settings)).scrape()
            summary.pages_scraped = scraped.pages_scraped
            summary.discovered_count = scraped.discovered_count
            summary.extracted_count = len(scraped.records)
            summary.scrape_failed_count = len(scraped.failures)
            self._export(summary, "raw_csv", raw_dir / "raw_books.csv",
                         pd.DataFrame.from_records(scraped.records, columns=RAW_COLUMNS))
            self._export(summary, "scrape_failures_csv", rejected_dir / "scrape_failures.csv",
                         pd.DataFrame.from_records(scraped.failures, columns=["product_url", "error"]))
            if self.stop_token.requested:
                summary.scrape_unattempted_count = max(0, summary.discovered_count - summary.extracted_count - summary.scrape_failed_count)
                self.stop_token.check()
            if summary.discovered_count != summary.extracted_count + summary.scrape_failed_count:
                raise RuntimeError("Scraping reconciliation failed")
            if summary.scrape_failed_count:
                summary.warnings.append(f"{summary.scrape_failed_count} product pages failed to scrape")

            self._progress(summary, "transform", 35, "Cleaning and validating raw records")
            self.stop_token.check()
            transformed = self.processor_factory(self.settings).process(scraped.records)
            summary.accepted_count = transformed.accepted_count
            summary.rejected_count = transformed.rejected_count
            summary.invalid_count = transformed.invalid_count
            summary.duplicate_count = transformed.duplicate_count
            final_data = transformed.processed
            self._export(summary, "rejected_csv", rejected_dir / "rejected_books.csv", transformed.rejected)
            self._export(summary, "validated_csv", processed_dir / "validated_books.csv", final_data)
            if (transformed.input_count != summary.extracted_count or
                    summary.extracted_count != summary.accepted_count + summary.rejected_count or
                    summary.rejected_count != summary.invalid_count + summary.duplicate_count or
                    len(final_data) != summary.accepted_count):
                raise RuntimeError("Transformation reconciliation failed")
            if summary.rejected_count:
                summary.warnings.append(f"{summary.rejected_count} records rejected (including duplicates)")
            self.stop_token.check()
            if not summary.accepted_count:
                raise RuntimeError("No valid records available; no database load attempted")

            self._progress(summary, "images", 60, "Processing product images" if download_images
                           else "Image downloading disabled")
            if download_images:
                images = self._cancellable(self.image_factory(self.settings)).process(final_data)
                enriched = images.processed
                summary.images_downloaded = images.downloaded_count
                summary.images_missing = images.missing_count
                summary.images_failed = images.failed_count
                summary.images_stopped = getattr(images, "stopped_count", 0)
                if (len(enriched) != summary.accepted_count or
                        summary.images_downloaded + summary.images_missing + summary.images_failed + summary.images_stopped
                        != summary.accepted_count):
                    raise RuntimeError("Image processing reconciliation failed")
                final_data = enriched
                failures = images.failures
                if summary.images_failed or summary.images_missing:
                    summary.warnings.append(f"Image issues: {summary.images_failed} failed, "
                                            f"{summary.images_missing} missing; inventory retained")
            else:
                final_data = final_data.assign(image_status="not_processed", image_local_path="",
                                               image_width=pd.NA, image_height=pd.NA,
                                               image_size_bytes=pd.NA, image_error="")
                summary.images_skipped = len(final_data)
                failures = pd.DataFrame(columns=["upc", "image_url", "image_error"])
            self._export(summary, "image_failures_csv", rejected_dir / "image_failures.csv", failures)

            # CSV is always saved before a database connection is attempted.
            self._progress(summary, "export", 80, "Exporting the processed dataset")
            final_data = final_data.reindex(columns=[*transformed.processed.columns, *IMAGE_COLUMNS])
            self._export(summary, "processed_csv", processed_dir / "processed_books.csv", final_data)

            self.stop_token.check()
            self._progress(summary, "load", 90, "Loading MySQL" if load_to_mysql else "MySQL loading disabled")
            if load_to_mysql:
                self.stop_token.check()
                summary.database_status = "running"
                db = self._cancellable(self.database_factory(self.settings, db_config=self.db_config))
                result = db.load(final_data)
                summary.database_submitted_count = result.submitted_count
                summary.database_affected_rows = result.affected_rows
                summary.database_batch_count = result.batch_count
                # The loader has already returned after committing; do not
                # report a rollback or imply the DB is unchanged if auditing fails.
                summary.database_status = "completed"
                if summary.database_submitted_count != summary.accepted_count:
                    raise RuntimeError("Database submitted count does not match accepted records")
            if not load_to_mysql:
                self.stop_token.check()
            summary.status = "completed_with_warnings" if summary.warnings else "completed"
            self._progress(summary, "complete", 100, "Pipeline finished")
        except PipelineStopped:
            summary.status = "stopped"
            if summary.database_status == "pending":
                summary.database_status = "not_attempted"
            elif summary.database_status == "running":
                summary.database_status = "stopped_before_commit"
            summary.warnings.append("Stopped by user; any saved files have been retained.")
            self.logger.info("Run %s stopped by user at %s", run_id, summary.stage)
        except Exception as exc:
            failed_stage = summary.stage
            summary.status = "failed"
            if summary.database_status == "running":
                summary.database_status = "failed_or_unconfirmed"
            elif summary.database_status == "pending":
                summary.database_status = "not_attempted"
            # Never place connection strings, credentials or arbitrary external
            # exception text into audit reports. Safe fixed context is provided.
            summary.error = f"{failed_stage}: {type(exc).__name__}"
            if failed_stage == "transform" and summary.accepted_count == 0:
                summary.error += "; no valid records available"
            self.logger.error("Run %s failed | %s", run_id, summary.error)
            self._progress(summary, "failed", 100, summary.error)
            summary.stage = failed_stage
        finally:
            summary.finished_at_utc = _utc_now()
            summary.duration_seconds = round(monotonic() - started, 3)
            summary.files["summary_json"] = str(report_path.resolve())
            try:
                _atomic_write(report_path, lambda stream: json.dump(
                    asdict(summary), stream, indent=2, ensure_ascii=False, allow_nan=False))
            except Exception as exc:
                # If disk access fails, return an explicit failure; never claim
                # that a summary exists or that committed database writes rolled back.
                summary.files.pop("summary_json", None)
                summary.status = "failed"
                summary.warnings.append(f"Audit summary could not be written: {type(exc).__name__}")
                if not summary.error:
                    summary.error = "audit: could not write summary.json"
                summary.stage = "audit"
                self.logger.error("Run %s could not write audit summary", run_id)
                self._progress(summary, "failed", 100, summary.error)
                summary.stage = "audit"
        return PipelineResult(summary, final_data)

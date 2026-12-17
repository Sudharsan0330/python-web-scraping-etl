"""Offline regression tests for the Books to Scrape ETL application.

Run from the repository root: python -m pytest tests -q
No live website, Chrome session, MySQL server, or real credentials are required.
Optional Selenium and Qt tests are skipped if their packages are missing.
"""
import io
import json
import logging
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pandas as pd
import pytest
import requests
from PIL import Image

from config import config
from logging_utils import LOGGER_NAME, setup_logger
from data_processor import DataProcessor, PROCESSED_COLUMNS
from image_processor import ImageProcessor, ImageProcessingError
from database import (
    COLUMNS, DatabaseConfig, DatabaseLoader, DatabaseLoadError,
    build_upsert_sql, prepare_rows,
)
from etl_pipeline import ETLPipeline


@pytest.fixture
def settings(tmp_path):
    """Isolate all generated files from real project output."""
    logger = logging.getLogger(LOGGER_NAME)
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()
    isolated = replace(
        config, raw_data_dir=tmp_path / "raw",
        processed_data_dir=tmp_path / "processed",
        rejected_data_dir=tmp_path / "rejected",
        image_dir=tmp_path / "images", log_dir=tmp_path / "logs",
        max_workers=2, retry_delay=0,
    )
    yield isolated
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()


def book(upc="abc123", **overrides):
    record = {
        "upc": upc, "title": " Sample  Book ", "category": "Travel",
        "price_raw": "\u00a312.34", "availability_raw": "In stock (22 available)",
        "rating_raw": "star-rating Three", "review_count_raw": "0",
        "image_url": f"https://books.toscrape.com/media/{upc.strip()}.jpg",
        "product_url": f"https://books.toscrape.com/catalogue/{upc.strip()}/index.html",
        "scraped_at_utc": "2026-01-01T10:00:00+05:30",
    }
    record.update(overrides)
    return record


def fake_scraper(records, failures=None):
    failures = failures or []
    return lambda _: SimpleNamespace(scrape=lambda: SimpleNamespace(
        records=records, failures=failures, pages_scraped=1,
        discovered_count=len(records) + len(failures),
    ))


def mock_database(fail=False):
    connection = Mock()
    cursor = connection.cursor.return_value
    cursor.rowcount = 1
    if fail:
        def execute(sql, params=None):
            if sql.startswith("INSERT"):
                raise RuntimeError("simulated database failure")
        cursor.execute.side_effect = execute
    return connection, cursor


@pytest.fixture
def db_config():
    return DatabaseConfig(user="test_user", password="test_only", batch_size=1)


@pytest.mark.parametrize("change", [
    {"max_pages": 0}, {"max_workers": 4}, {"max_retries": 0},
    {"explicit_wait": 0}, {"request_delay": 0},
])
def test_invalid_configuration(change):
    with pytest.raises(ValueError):
        replace(config, **change)


def test_logging_initialised_once(settings):
    logger = setup_logger(settings)
    count = len(logger.handlers)
    assert setup_logger(settings) is logger
    assert count == len(logger.handlers) == 2
    logger.info("test audit event")
    assert "test audit event" in (settings.log_dir / "pipeline.log").read_text(encoding="utf-8")


def test_data_transformation(settings):
    result = DataProcessor(settings).process([book("ABC123")])
    row = result.processed.iloc[0]
    assert result.accepted_count == 1 and result.rejected_count == 0
    assert row["upc"] == "abc123"
    assert row["title"] == "Sample Book"
    assert row["price_gbp"] == Decimal("12.34")
    assert row["price_pence"] == 1234
    assert row["stock_quantity"] == 22 and bool(row["in_stock"])
    assert row["rating"] == 3
    assert row["scraped_at_utc"] == "2026-01-01T04:30:00.000000+00:00"


@pytest.mark.parametrize("overrides", [
    {"price_raw": "invalid"}, {"title": "  "},
    {"availability_raw": "In stock (0 available)"}, {"rating_raw": "Six"},
    {"product_url": "https://example.com/foreign"},
    {"scraped_at_utc": "2026-01-01T10:00:00"},
])
def test_invalid_data_rejected(settings, overrides):
    result = DataProcessor(settings).process([book(**overrides)])
    assert result.accepted_count == 0 and result.invalid_count == 1
    assert result.rejected.iloc[0]["rejection_type"] == "validation"
    assert result.rejected.iloc[0]["error_reason"]


def test_latest_valid_duplicate_retained(settings):
    older = book()
    newer = book(title="Newest valid", scraped_at_utc="2026-01-02T00:00:00Z")
    invalid = book(price_raw="bad", scraped_at_utc="2026-01-03T00:00:00Z")
    result = DataProcessor(settings).process([older, newer, invalid])
    assert (result.input_count, result.accepted_count, result.invalid_count, result.duplicate_count) == (3, 1, 1, 1)
    assert result.processed.iloc[0]["title"] == "Newest valid"


def test_empty_data_preserves_schema(settings):
    result = DataProcessor(settings).process([])
    assert result.processed.empty and result.rejected.empty
    assert tuple(result.processed.columns) == PROCESSED_COLUMNS


def test_image_retry_resize_and_missing(settings, monkeypatch):
    stream = io.BytesIO()
    Image.new("RGBA", (1600, 800), (100, 150, 200, 128)).save(stream, format="PNG")
    processor = ImageProcessor(settings)
    response = MagicMock()
    response.__enter__.return_value = response
    response.status_code = 200
    response.headers = {"Content-Type": "image/png"}
    response.iter_content.return_value = [stream.getvalue()]
    request = Mock(side_effect=[requests.Timeout("temporary"), response])
    monkeypatch.setattr("image_processor.requests.get", request)
    monkeypatch.setattr(processor.limiter, "wait", lambda: None)
    frame = DataProcessor(settings).process([book(), book("def456", image_url="")]).processed
    result = processor.process(frame)
    assert (result.downloaded_count, result.missing_count, result.failed_count) == (1, 1, 0)
    assert request.call_count == 2
    with Image.open(settings.image_dir / "abc123.jpg") as image:
        assert image.size == (1200, 600) and image.mode == "RGB"
    assert len(result.processed) == len(frame)


def test_invalid_image_does_not_delete_product(settings, monkeypatch):
    processor = ImageProcessor(settings)
    monkeypatch.setattr(processor, "_download", lambda _: b"not an image")
    frame = DataProcessor(settings).process([book()]).processed
    result = processor.process(frame)
    assert result.failed_count == 1 and len(result.processed) == 1
    assert not (settings.image_dir / "abc123.jpg").exists()
    assert len(result.failures) == 1


def test_external_image_url_rejected(settings):
    with pytest.raises(ImageProcessingError):
        ImageProcessor(settings)._validate_url("https://example.com/image.jpg")


def test_database_parameterisation(settings):
    frame = DataProcessor(settings).process([book(title="A book's title")]).processed
    rows = prepare_rows(frame)
    sql = build_upsert_sql(1)
    assert sql.count("%s") == len(COLUMNS) == len(rows[0])
    assert "ON DUPLICATE KEY UPDATE" in sql
    assert "A book's title" not in sql
    assert rows[0][1] == "A book's title"


def test_database_batch_commit(settings, db_config):
    connection, cursor = mock_database()
    loader = DatabaseLoader(settings, db_config, connect=Mock(return_value=connection))
    frame = DataProcessor(settings).process([book(), book("def456")]).processed
    result = loader.load(frame)
    assert result.submitted_count == 2 and result.batch_count == 2
    assert connection.commit.call_count == 2  # schema, then data
    connection.start_transaction.assert_called_once()
    connection.rollback.assert_not_called()
    connection.close.assert_called_once()
    cursor.close.assert_called_once()
    inserts = [call for call in cursor.execute.call_args_list if call.args[0].startswith("INSERT")]
    assert len(inserts) == 2
    assert all(len(call.args[1]) == len(COLUMNS) for call in inserts)


def test_database_rollback_on_failure(settings, db_config):
    connection, cursor = mock_database(fail=True)
    loader = DatabaseLoader(settings, db_config, connect=Mock(return_value=connection))
    frame = DataProcessor(settings).process([book()]).processed
    with pytest.raises(DatabaseLoadError):
        loader.load(frame)
    connection.rollback.assert_called_once()
    assert connection.commit.call_count == 1  # schema only
    connection.close.assert_called_once()
    cursor.close.assert_called_once()


def test_pipeline_exports_and_reconciles(settings):
    events = []
    pipeline = ETLPipeline(settings, scraper_factory=fake_scraper([
        book(), book("invalid", price_raw="bad"), book(),
    ], [{"product_url": "https://books.toscrape.com/failed", "error": "timeout"}]),
        progress_callback=lambda *event: events.append(event))
    result = pipeline.run(download_images=False)
    summary = result.summary
    assert result.successful and summary.status == "completed_with_warnings"
    assert summary.discovered_count == 4
    assert (summary.extracted_count, summary.accepted_count, summary.rejected_count) == (3, 1, 2)
    assert (summary.invalid_count, summary.duplicate_count, summary.scrape_failed_count) == (1, 1, 1)
    assert summary.images_skipped == 1 and summary.database_status == "not_requested"
    assert len(pd.read_csv(summary.files["raw_csv"])) == 3
    assert len(pd.read_csv(summary.files["processed_csv"])) == 1
    assert len(pd.read_csv(summary.files["rejected_csv"])) == 2
    audit = json.loads(Path(summary.files["summary_json"]).read_text(encoding="utf-8"))
    assert audit["run_id"] == summary.run_id and events[-1][1] == 100
    second = pipeline.run(download_images=False)
    assert second.summary.run_id != summary.run_id
    assert Path(summary.files["processed_csv"]).exists()


def test_pipeline_preserves_csv_when_database_fails(settings, db_config):
    connection, _ = mock_database(fail=True)
    def loader_factory(settings, db_config):
        return DatabaseLoader(settings, db_config, connect=Mock(return_value=connection))
    pipeline = ETLPipeline(settings, db_config=db_config,
                           scraper_factory=fake_scraper([book()]), database_factory=loader_factory)
    result = pipeline.run(download_images=False, load_to_mysql=True)
    assert not result.successful
    assert result.summary.database_status == "failed_or_unconfirmed"
    assert Path(result.summary.files["processed_csv"]).is_file()
    assert Path(result.summary.files["summary_json"]).is_file()
    connection.rollback.assert_called_once()


def test_pipeline_stops_on_empty_dataset(settings):
    database_factory = Mock()
    result = ETLPipeline(settings, scraper_factory=fake_scraper([]),
                         database_factory=database_factory).run(download_images=False, load_to_mysql=True)
    assert not result.successful and result.summary.accepted_count == 0
    assert result.summary.database_status == "not_attempted"
    database_factory.assert_not_called()


def test_scraper_retry_without_browser(settings):
    pytest.importorskip("selenium")
    from scraper import BookScraper, ScrapeError
    scraper = BookScraper(settings)
    session = Mock()
    operation = Mock(side_effect=[ScrapeError("temporary"), {"title": "Recovered"}])
    assert scraper._retry(session, operation, settings.base_url)["title"] == "Recovered"
    assert operation.call_count == 2
    session.close.assert_called_once()
    with pytest.raises(ScrapeError):
        scraper._source_url(settings.base_url, "https://example.com/product")


def test_qt_records_model_without_window(settings):
    pytest.importorskip("PySide6")
    from PySide6.QtCore import QCoreApplication
    from gui import RecordsModel
    app = QCoreApplication.instance() or QCoreApplication([])
    model = RecordsModel()
    frame = DataProcessor(settings).process([book()]).processed
    model.set_frame(frame)
    assert model.rowCount() == 1 and model.columnCount() == 7
    assert model.data(model.index(0, 1)) == "Sample Book"
    model.set_frame(None)
    assert model.rowCount() == 0
    assert app is not None


def test_stopped_before_start_saves_audit(settings):
    from cancellation import StopToken
    token = StopToken()
    token.request()
    scraper_factory = Mock()
    result = ETLPipeline(settings, stop_token=token, scraper_factory=scraper_factory).run(
        download_images=False, load_to_mysql=True)
    assert result.summary.status == "stopped"
    assert result.summary.database_status == "not_attempted"
    assert Path(result.summary.files["summary_json"]).is_file()
    scraper_factory.assert_not_called()


def test_stop_during_extraction_preserves_partial_raw_csv(settings):
    from cancellation import StopToken
    token = StopToken()
    def factory(_):
        def scrape():
            token.request()
            return SimpleNamespace(records=[book()], failures=[], pages_scraped=1, discovered_count=4)
        return SimpleNamespace(scrape=scrape)
    processor = Mock()
    result = ETLPipeline(settings, stop_token=token, scraper_factory=factory,
                         processor_factory=processor).run(download_images=False)
    assert result.summary.status == "stopped"
    assert result.summary.scrape_unattempted_count == 3
    assert len(pd.read_csv(result.summary.files["raw_csv"])) == 1
    processor.assert_not_called()


def test_stop_during_image_work_keeps_inventory(settings):
    from cancellation import StopToken
    token = StopToken()
    def factory(settings):
        processor = ImageProcessor(settings)
        token.request()
        return processor
    result = ETLPipeline(settings, stop_token=token, scraper_factory=fake_scraper([book()]),
                         image_factory=factory).run(download_images=True)
    assert result.summary.status == "stopped"
    assert result.summary.images_stopped == 1
    assert result.processed.iloc[0]["image_status"] == "stopped"
    assert Path(result.summary.files["processed_csv"]).exists()


def test_database_stop_rolls_back_uncommitted_batches(settings, db_config):
    from cancellation import StopToken, PipelineStopped
    token = StopToken()
    connection, cursor = mock_database()
    def execute(sql, params=None):
        if sql.startswith("INSERT"):
            token.request()
    cursor.execute.side_effect = execute
    loader = DatabaseLoader(settings, db_config, connect=Mock(return_value=connection))
    loader.set_stop_token(token)
    frame = DataProcessor(settings).process([book(), book("def456")]).processed
    with pytest.raises(PipelineStopped):
        loader.load(frame)
    connection.rollback.assert_called_once()
    assert connection.commit.call_count == 1
    connection.close.assert_called_once()


def test_stop_token_interrupts_retry_wait():
    from cancellation import StopToken, PipelineStopped
    token = StopToken()
    token.request()
    with pytest.raises(PipelineStopped):
        token.wait(30)

"""Qt 6 desktop interface for the Books to Scrape ETL pipeline.

Run from the repository root: python gui.py
MySQL loading is opt-in and uses MYSQL_* environment variables.
"""
from __future__ import annotations

import logging
import sys
from dataclasses import replace
from pathlib import Path

import pandas as pd
from PySide6.QtCore import QAbstractTableModel, QModelIndex, QObject, QThread, Qt, QUrl, Signal, Slot
from PySide6.QtGui import QDesktopServices
from PySide6.QtWidgets import (
    QAbstractItemView, QApplication, QCheckBox, QFormLayout, QFrame,
    QGridLayout, QGroupBox, QHBoxLayout, QHeaderView, QLabel, QLineEdit,
    QListWidget, QListWidgetItem, QMainWindow, QMessageBox, QPlainTextEdit,
    QProgressBar, QPushButton, QSpinBox, QTabWidget, QTableView, QVBoxLayout,
    QWidget,
)

from cancellation import StopToken
from config import ScraperConfig, config
from database import DatabaseConfig
from etl_pipeline import ETLPipeline, PipelineResult
from logging_utils import setup_logger


STYLE = """
QWidget { background: #101827; color: #e6edf7; font-size: 13px; }
QMainWindow { background: #101827; }
QLabel#heading { font-size: 25px; font-weight: 700; }
QLabel#muted { color: #a6b4ca; }
QLabel#metric { color: #f1f6ff; font-size: 27px; font-weight: 700; }
QFrame#metricCard { background: #1b283c; border: 1px solid #2d3d54; border-radius: 10px; }
QFrame#metricCard QLabel { background: transparent; }
QGroupBox { border: 1px solid #34445b; border-radius: 9px; margin-top: 13px; padding: 14px 10px 10px; font-weight: 600; }
QGroupBox::title { subcontrol-origin: margin; left: 12px; padding: 0 5px; }
QLineEdit, QSpinBox, QPlainTextEdit, QListWidget, QTableView { background: #0c1422; border: 1px solid #34445b; border-radius: 5px; padding: 6px; selection-background-color: #245499; }
QPushButton { background: #263b55; border: 1px solid #3f5470; border-radius: 6px; padding: 8px 14px; font-weight: 600; }
QPushButton:hover { background: #345271; }
QPushButton#primary { background: #2563eb; border-color: #3b82f6; color: white; }
QPushButton#primary:hover { background: #3475f2; }
QPushButton#stop { background: #a52d3b; border-color: #d54855; color: white; }
QPushButton#stop:hover { background: #c33a47; }
QPushButton#stop:disabled { background: #1e293b; color: #78879b; border-color: #29384d; }
QPushButton:disabled, QLineEdit:disabled, QSpinBox:disabled, QCheckBox:disabled { color: #78879b; }
QPushButton:disabled { background: #1e293b; border-color: #29384d; }
QProgressBar { background: #0c1422; border: 1px solid #34445b; border-radius: 6px; text-align: center; min-height: 23px; }
QProgressBar::chunk { background: #2563eb; border-radius: 5px; }
QTabWidget::pane { border: 1px solid #34445b; border-radius: 5px; }
QTabBar::tab { background: #1b283c; padding: 10px 18px; border: 1px solid #34445b; }
QTabBar::tab:selected { background: #27466d; color: white; }
QHeaderView::section { background: #223249; color: #e6edf7; padding: 8px; border: 0; border-right: 1px solid #34445b; }
QTableView { gridline-color: #26364b; alternate-background-color: #172235; }
"""


class QtLogHandler(logging.Handler):
    """Bridge Python logging (including scraper threads) to a Qt signal."""

    def __init__(self, emit_message):
        super().__init__(logging.INFO)
        self.emit_message = emit_message
        self.setFormatter(logging.Formatter(
            "%(asctime)s | %(levelname)s | %(threadName)s | %(message)s",
            datefmt="%H:%M:%S",
        ))

    def emit(self, record):
        try:
            self.emit_message(self.format(record))
        except Exception:
            self.handleError(record)


class PipelineWorker(QObject):
    """Run the blocking ETL pipeline on a dedicated QThread."""

    progress = Signal(str, int, str)
    log_message = Signal(str)
    result_ready = Signal(object)
    failed = Signal(str)
    finished = Signal()

    def __init__(self, settings: ScraperConfig, download_images: bool,
                 load_mysql: bool, db_config: DatabaseConfig | None = None,
                 pipeline_factory=ETLPipeline):
        super().__init__()
        self.settings = settings
        self.download_images = download_images
        self.load_mysql = load_mysql
        self.db_config = db_config
        self.pipeline_factory = pipeline_factory
        self.stop_token = StopToken()

    @Slot()
    def run(self):
        logger = handler = None
        try:
            logger = setup_logger(self.settings)
            handler = QtLogHandler(self.log_message.emit)
            logger.addHandler(handler)
            pipeline = self.pipeline_factory(
                self.settings, db_config=self.db_config,
                progress_callback=self.progress.emit,
                stop_token=self.stop_token,
            )
            result = pipeline.run(download_images=self.download_images,
                                  load_to_mysql=self.load_mysql)
            self.result_ready.emit(result)
        except Exception as exc:
            # Do not expose connection arguments or arbitrary exception text.
            self.failed.emit(f"Could not complete the pipeline: {type(exc).__name__}. "
                             "Check the configuration and application logs.")
        finally:
            if logger is not None and handler is not None:
                logger.removeHandler(handler)
                handler.close()
            self.finished.emit()


class RecordsModel(QAbstractTableModel):
    """Read-only preview; all records remain available in the exported CSV."""

    COLUMNS = ("upc", "title", "category", "price_gbp", "stock_quantity",
               "rating", "image_status")
    HEADERS = ("UPC", "Title", "Category", "Price (GBP)", "Stock", "Rating", "Image")
    LIMIT = 500

    def __init__(self, parent=None):
        super().__init__(parent)
        self._rows = []

    def set_frame(self, frame: pd.DataFrame | None):
        rows = [] if frame is None else list(
            frame.reindex(columns=self.COLUMNS).head(self.LIMIT).itertuples(index=False, name=None)
        )
        self.beginResetModel()
        self._rows = rows
        self.endResetModel()

    def rowCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(self._rows)

    def columnCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(self.COLUMNS)

    def data(self, index, role=Qt.ItemDataRole.DisplayRole):
        if not index.isValid() or not (0 <= index.row() < len(self._rows)):
            return None
        if not 0 <= index.column() < len(self.COLUMNS):
            return None
        if role in (Qt.ItemDataRole.DisplayRole, Qt.ItemDataRole.ToolTipRole):
            value = self._rows[index.row()][index.column()]
            return "" if pd.isna(value) else str(value)
        if role == Qt.ItemDataRole.TextAlignmentRole and index.column() in (3, 4, 5):
            return Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter
        return None

    def headerData(self, section, orientation, role=Qt.ItemDataRole.DisplayRole):
        if role != Qt.ItemDataRole.DisplayRole:
            return None
        if orientation == Qt.Orientation.Horizontal:
            return self.HEADERS[section] if 0 <= section < len(self.HEADERS) else None
        return str(section + 1)


class MainWindow(QMainWindow):
    METRICS = (("discovered_count", "Discovered"), ("extracted_count", "Extracted"),
               ("accepted_count", "Validated"), ("rejected_count", "Rejected"),
               ("images_downloaded", "Images saved"))

    def __init__(self, settings: ScraperConfig = config, pipeline_factory=ETLPipeline):
        super().__init__()
        self.settings = settings
        self.pipeline_factory = pipeline_factory
        self._thread: QThread | None = None
        self._worker: PipelineWorker | None = None
        self._last_result: PipelineResult | None = None
        self._stop_requested = False
        self._run_token: StopToken | None = None
        self.setWindowTitle("Web Scraping & ETL Studio")
        self.resize(1180, 820)
        self.setMinimumSize(800, 660)
        self._build_ui()

    @staticmethod
    def _muted(text):
        label = QLabel(text)
        label.setObjectName("muted")
        label.setWordWrap(True)
        return label

    def _build_ui(self):
        root = QWidget()
        self.setCentralWidget(root)
        layout = QVBoxLayout(root)
        layout.setContentsMargins(22, 18, 22, 18)
        layout.setSpacing(13)

        header = QHBoxLayout()
        heading = QLabel("Web Scraping & ETL Studio")
        heading.setObjectName("heading")
        header.addWidget(heading)
        header.addStretch()
        header.addWidget(self._muted("BOOKS CATALOGUE  /  ETL"))
        layout.addLayout(header)
        layout.addWidget(self._muted("Extract, validate, enrich and export catalogue data from Books to Scrape."))

        self._metric_labels = {}
        metrics = QHBoxLayout()
        for key, title in self.METRICS:
            card = QFrame()
            card.setObjectName("metricCard")
            card_layout = QVBoxLayout(card)
            card_layout.addWidget(self._muted(title))
            value = QLabel("--")
            value.setObjectName("metric")
            card_layout.addWidget(value)
            self._metric_labels[key] = value
            metrics.addWidget(card, 1)
        layout.addLayout(metrics)

        self.config_group = QGroupBox("Pipeline configuration")
        config_layout = QGridLayout(self.config_group)
        form = QFormLayout()
        self.source = QLineEdit(self.settings.base_url)
        self.source.setReadOnly(True)  # Scraper selectors target this demo catalogue.
        self.pages = QSpinBox()
        self.pages.setRange(1, max(50, self.settings.max_pages))
        self.pages.setValue(self.settings.max_pages)
        self.workers = QSpinBox()
        self.workers.setRange(1, 3)
        self.workers.setValue(self.settings.max_workers)
        form.addRow("Source website", self.source)
        form.addRow("Max listing pages", self.pages)
        form.addRow("Concurrent workers", self.workers)
        config_layout.addLayout(form, 0, 0)
        flags = QVBoxLayout()
        self.headless = QCheckBox("Headless browser")
        self.headless.setChecked(self.settings.headless)
        self.images = QCheckBox("Download and process images")
        self.images.setChecked(True)
        self.mysql = QCheckBox("Load validated data to MySQL")
        self.mysql.setChecked(False)
        for widget in (self.headless, self.images, self.mysql):
            flags.addWidget(widget)
        flags.addWidget(self._muted("CSV output is always enabled. MySQL requires MYSQL_* environment variables."))
        config_layout.addLayout(flags, 0, 1)
        config_layout.setColumnStretch(0, 3)
        config_layout.setColumnStretch(1, 2)
        layout.addWidget(self.config_group)

        actions = QHBoxLayout()
        self.start_button = QPushButton("Start New")
        self.start_button.setObjectName("primary")
        self.start_button.clicked.connect(self.start_run)
        self.start_button.setToolTip("Start a fresh run with the current settings")
        self.stop_button = QPushButton("Stop Pipeline")
        self.stop_button.setObjectName("stop")
        self.stop_button.setEnabled(False)
        self.stop_button.clicked.connect(self.stop_run)
        self.reset_button = QPushButton("Reset")
        self.reset_button.setToolTip("Reset dashboard and settings; existing files are retained")
        self.reset_button.clicked.connect(self.reset_dashboard)
        self.open_output_button = QPushButton("Open output folder")
        self.open_output_button.setEnabled(False)
        self.open_output_button.clicked.connect(self.open_output_folder)
        actions.addWidget(self.start_button)
        actions.addWidget(self.stop_button)
        actions.addWidget(self.reset_button)
        actions.addWidget(self.open_output_button)
        actions.addStretch()
        self.status = QLabel("Ready")
        actions.addWidget(self.status)
        layout.addLayout(actions)
        self.progress_bar = QProgressBar()
        self.progress_bar.setRange(0, 100)
        self.progress_bar.setValue(0)
        layout.addWidget(self.progress_bar)
        self.stage_label = self._muted("Stage progress, not per-record completion. Metrics update when the run returns.")
        layout.addWidget(self.stage_label)

        self.tabs = QTabWidget()
        layout.addWidget(self.tabs, 1)
        records_page = QWidget()
        records_layout = QVBoxLayout(records_page)
        self.preview_note = self._muted("No records yet. Run the pipeline to preview validated data.")
        records_layout.addWidget(self.preview_note)
        self.model = RecordsModel(self)
        self.records_table = QTableView()
        self.records_table.setModel(self.model)
        self.records_table.setAlternatingRowColors(True)
        self.records_table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        header = self.records_table.horizontalHeader()
        header.setSectionResizeMode(QHeaderView.ResizeMode.Interactive)
        header.setSectionResizeMode(1, QHeaderView.ResizeMode.Stretch)
        self.records_table.setColumnWidth(0, 145)
        self.records_table.setColumnWidth(2, 130)
        records_layout.addWidget(self.records_table)
        self.tabs.addTab(records_page, "Records")

        files_page = QWidget()
        files_layout = QVBoxLayout(files_page)
        files_layout.addWidget(self._muted("Run-specific exports and audit reports. Double-click a file to open it."))
        self.files_list = QListWidget()
        self.files_list.itemDoubleClicked.connect(self.open_file)
        files_layout.addWidget(self.files_list, 1)
        self.run_details = QPlainTextEdit()
        self.run_details.setReadOnly(True)
        self.run_details.setMaximumBlockCount(200)
        self.run_details.setMaximumHeight(170)
        files_layout.addWidget(self.run_details)
        self.tabs.addTab(files_page, "Run files & summary")

        logs_page = QWidget()
        logs_layout = QVBoxLayout(logs_page)
        logs_layout.addWidget(self._muted("Live INFO, WARNING and ERROR messages. Full DEBUG logs are saved to logs/pipeline.log."))
        self.logs = QPlainTextEdit()
        self.logs.setReadOnly(True)
        self.logs.setMaximumBlockCount(2000)
        self.logs.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        logs_layout.addWidget(self.logs, 1)
        self.tabs.addTab(logs_page, "Execution logs")

    def _clear_dashboard(self):
        self._last_result = None
        self._stop_requested = False
        for label in self._metric_labels.values():
            label.setText("--")
        self.model.set_frame(None)
        self.preview_note.setText("No records yet. Run the pipeline to preview validated data.")
        self.files_list.clear()
        self.run_details.clear()
        self.logs.clear()
        self.progress_bar.setValue(0)
        self.status.setText("Ready")
        self.stage_label.setText("Stage progress, not per-record completion. Metrics update when the run returns.")
        self.open_output_button.setEnabled(False)
        self.tabs.setCurrentIndex(0)

    @Slot()
    def reset_dashboard(self):
        if self._thread is not None:
            return
        self._clear_dashboard()
        self.pages.setValue(self.settings.max_pages)
        self.workers.setValue(self.settings.max_workers)
        self.headless.setChecked(self.settings.headless)
        self.images.setChecked(True)
        self.mysql.setChecked(False)

    @Slot()
    def stop_run(self):
        # Do not queue a slot on the busy worker thread: Event is thread-safe.
        if self._thread is None or self._run_token is None or self._stop_requested:
            return
        self._stop_requested = True
        self._run_token.request()
        self.stop_button.setEnabled(False)
        self.status.setText("Stopping...")
        self.stage_label.setText("Stop requested. Waiting for active operations to finish or time out.")
        self.logs.appendPlainText("Stop requested by user. Saved output files will be retained.")

    @Slot()
    def start_run(self):
        if self._thread is not None:
            return
        try:
            settings = replace(self.settings, max_pages=self.pages.value(),
                               max_workers=self.workers.value(), headless=self.headless.isChecked())
            db_config = DatabaseConfig.from_env() if self.mysql.isChecked() else None
        except (ValueError, TypeError):
            QMessageBox.warning(self, "Configuration required",
                                "Check the pipeline settings. For MySQL, set valid MYSQL_* environment variables before launching the application.")
            return
        self._clear_dashboard()
        self.preview_note.setText("Run in progress...")
        self.status.setText("Running")
        self.stage_label.setText("Initialising pipeline...")
        self.config_group.setEnabled(False)
        self.start_button.setEnabled(False)
        self.stop_button.setEnabled(True)
        self.reset_button.setEnabled(False)
        self.open_output_button.setEnabled(False)
        self.tabs.setCurrentIndex(2)

        thread = QThread(self)
        worker = PipelineWorker(settings, self.images.isChecked(),
                                self.mysql.isChecked(), db_config, self.pipeline_factory)
        worker.moveToThread(thread)
        thread.started.connect(worker.run)
        worker.progress.connect(self.on_progress)
        worker.log_message.connect(self.logs.appendPlainText)
        worker.result_ready.connect(self.on_result)
        worker.failed.connect(self.on_failure)
        worker.finished.connect(thread.quit)
        worker.finished.connect(worker.deleteLater)
        thread.finished.connect(self.on_thread_finished)
        thread.finished.connect(thread.deleteLater)
        self._thread, self._worker = thread, worker
        self._run_token = worker.stop_token
        thread.start()

    @Slot(str, int, str)
    def on_progress(self, stage, percentage, message):
        if self._stop_requested:
            return
        self.progress_bar.setValue(max(0, min(100, percentage)))
        self.stage_label.setText(f"{stage.replace('_', ' ').title()} | {message}")

    @Slot(object)
    def on_result(self, result: PipelineResult):
        self._last_result = result
        summary = result.summary
        for key, label in self._metric_labels.items():
            label.setText(f"{getattr(summary, key):,}")
        self.model.set_frame(result.processed)
        total = 0 if result.processed is None else len(result.processed)
        self.preview_note.setText(f"Showing {min(total, self.model.LIMIT):,} of {total:,} available records. "
                                  "See exported CSV files for the full dataset.")
        for label, path in summary.files.items():
            item = QListWidgetItem(f"{label.replace('_', ' ').title()} | {Path(path).name}")
            item.setData(Qt.ItemDataRole.UserRole, str(path))
            item.setToolTip(str(path))
            self.files_list.addItem(item)
        details = [f"Run ID: {summary.run_id}", f"Status: {summary.status}",
                   f"Duration: {summary.duration_seconds:.2f} seconds",
                   f"Pages scraped: {summary.pages_scraped}",
                   f"Scrape failures: {summary.scrape_failed_count}",
                   f"Not attempted (stop): {summary.scrape_unattempted_count}",
                   f"Invalid / duplicate records: {summary.invalid_count} / {summary.duplicate_count}",
                   f"Images missing / failed / skipped / stopped: {summary.images_missing} / {summary.images_failed} / {summary.images_skipped} / {summary.images_stopped}",
                   f"MySQL: {summary.database_status} | Submitted: {summary.database_submitted_count}"]
        details.extend(f"Warning: {warning}" for warning in summary.warnings)
        if summary.error:
            details.append(f"Error: {summary.error}")
        self.run_details.setPlainText("\n".join(details))
        stopped = summary.status == "stopped"
        self.status.setText("Stopped by user" if stopped else summary.status.replace("_", " ").title())
        if stopped:
            self.stage_label.setText(f"Stopped safely after {summary.duration_seconds:.2f} seconds. Saved files retained.")
        else:
            if result.successful:
                self.progress_bar.setValue(100)
            self.stage_label.setText(summary.error or f"Run finished in {summary.duration_seconds:.2f} seconds.")
        self.tabs.setCurrentIndex(1 if summary.status != "completed" else 0)

    @Slot(str)
    def on_failure(self, message):
        self.status.setText("Failed")
        self.stage_label.setText(message)
        self.preview_note.setText("No records returned.")
        self.logs.appendPlainText(message)
        self.tabs.setCurrentIndex(2)

    @Slot()
    def on_thread_finished(self):
        self._worker = None
        self._thread = None
        self._run_token = None
        self._stop_requested = False
        self.config_group.setEnabled(True)
        self.start_button.setEnabled(True)
        self.stop_button.setEnabled(False)
        self.reset_button.setEnabled(True)
        self.open_output_button.setEnabled(bool(self._last_result and self._last_result.summary.files))

    def _open_path(self, path: Path):
        if not path.exists() or not QDesktopServices.openUrl(QUrl.fromLocalFile(str(path.resolve()))):
            QMessageBox.warning(self, "Cannot open path", "The selected output is unavailable or could not be opened.")

    @Slot(QListWidgetItem)
    def open_file(self, item):
        path = item.data(Qt.ItemDataRole.UserRole)
        if path:
            self._open_path(Path(path))

    @Slot()
    def open_output_folder(self):
        if self._last_result is None:
            return
        files = self._last_result.summary.files
        preferred = files.get("processed_csv") or files.get("summary_json") or next(iter(files.values()), None)
        if preferred:
            self._open_path(Path(preferred).parent)

    def closeEvent(self, event):
        # Never destroy a QThread while its browser/database work is running.
        if self._thread is not None:
            QMessageBox.information(self, "Pipeline running", "Use Stop Pipeline, then wait for the run to finish stopping before closing.")
            event.ignore()
            return
        event.accept()


def main() -> int:
    app = QApplication(sys.argv)
    app.setApplicationName("Web Scraping & ETL Studio")
    app.setStyle("Fusion")
    app.setStyleSheet(STYLE)
    window = MainWindow()
    window.show()
    return app.exec()


if __name__ == "__main__":
    sys.exit(main())

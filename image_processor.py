"""Download and validate book covers for the Pandas ETL pipeline.

ImageProcessor.process() accepts ProcessingResult.processed from data_processor.py.
Image errors are recorded independently; a valid inventory row is never discarded
because its cover is missing or unavailable.
"""

import io
import os
import re
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from time import monotonic
from urllib.parse import urlsplit

import pandas as pd
import requests
from PIL import Image, ImageOps, UnidentifiedImageError

from cancellation import PipelineStopped, StopToken
from config import BASE_DIR, ScraperConfig, config
from logging_utils import setup_logger

MAX_DOWNLOAD_BYTES = 10 * 1024 * 1024
MAX_SOURCE_PIXELS = 25_000_000
MAX_IMAGE_SIZE = (1200, 1200)
JPEG_QUALITY = 88
SUPPORTED_FORMATS = {"JPEG", "PNG", "WEBP"}
IMAGE_COLUMNS = (
    "image_status", "image_local_path", "image_width", "image_height",
    "image_size_bytes", "image_error",
)


class ImageProcessingError(RuntimeError):
    """Permanent image validation or storage error."""


class RetryableDownloadError(RuntimeError):
    """Temporary HTTP failure that may succeed on a later attempt."""


@dataclass(frozen=True)
class ImageOutcome:
    image_status: str
    image_local_path: str = ""
    image_width: int | None = None
    image_height: int | None = None
    image_size_bytes: int | None = None
    image_error: str = ""


@dataclass
class ImageProcessingResult:
    processed: pd.DataFrame

    @property
    def downloaded_count(self) -> int:
        return int(self.processed["image_status"].eq("downloaded").sum())

    @property
    def missing_count(self) -> int:
        return int(self.processed["image_status"].eq("missing").sum())

    @property
    def failed_count(self) -> int:
        return int(self.processed["image_status"].eq("failed").sum())

    @property
    def stopped_count(self) -> int:
        return int(self.processed["image_status"].eq("stopped").sum())

    @property
    def failures(self) -> pd.DataFrame:
        columns = ["upc", "image_url", "image_error"]
        return self.processed.loc[
            self.processed["image_status"].eq("failed"), columns
        ].copy()


class DownloadLimiter:
    """Space request starts across all image download workers."""

    def __init__(self, interval: float, stop_token=None):
        self.interval = interval
        self.stop_token = stop_token or StopToken()
        self._next = 0.0
        self._lock = Lock()

    def wait(self) -> None:
        with self._lock:
            self.stop_token.wait(self._next - monotonic())
            self._next = monotonic() + self.interval


class ImageProcessor:
    """Fetch, verify and store covers as aspect-ratio-preserving JPEGs."""

    def __init__(self, settings: ScraperConfig = config):
        self.settings = settings
        self.logger = setup_logger(settings)
        self.source = urlsplit(settings.base_url)
        self.stop_token = StopToken()
        self.limiter = DownloadLimiter(settings.request_delay, self.stop_token)

    def set_stop_token(self, token):
        self.stop_token = token
        self.limiter.stop_token = token

    @staticmethod
    def _text(value) -> str:
        return "" if pd.isna(value) else str(value).strip()

    def _validate_url(self, url: str) -> None:
        try:
            target = urlsplit(url)
            if (target.scheme not in {"http", "https"}
                    or target.scheme != self.source.scheme
                    or target.netloc.lower() != self.source.netloc.lower()
                    or not target.path or target.path == "/"
                    or target.username is not None
                    or target.password is not None
                    or re.search(r"\s", url)):
                raise ImageProcessingError("Image URL is outside the configured source")
        except ValueError as exc:
            raise ImageProcessingError("Malformed image URL") from exc

    @staticmethod
    def _safe_upc(upc: str) -> str:
        # Restrict the identifier before constructing a filesystem path.
        if not re.fullmatch(r"[A-Za-z0-9]{1,100}", upc):
            raise ImageProcessingError("Invalid UPC for image filename")
        name = upc.lower()
        # Reserved Windows device names are not safe filenames.
        if name in {"con", "prn", "aux", "nul", *(
                f"{prefix}{n}" for prefix in ("com", "lpt") for n in range(1, 10))}:
            raise ImageProcessingError("Reserved UPC filename")
        return name

    def _download(self, url: str) -> bytes:
        self._validate_url(url)
        self.limiter.wait()
        self.stop_token.check()
        # Each request owns its own response; no Session shared between threads.
        # Redirects are deliberately disallowed to avoid external destinations.
        with requests.get(
            url,
            stream=True,
            timeout=(5, self.settings.page_load_timeout),
            allow_redirects=False,
            headers={"User-Agent": "BookETL-Portfolio/1.0"},
        ) as response:
            if response.status_code in {408, 429} or 500 <= response.status_code <= 599:
                raise RetryableDownloadError(f"HTTP {response.status_code}")
            if response.status_code != 200:
                raise ImageProcessingError(f"Unexpected HTTP {response.status_code}")

            content_type = response.headers.get("Content-Type", "")
            if content_type and not content_type.lower().startswith("image/"):
                raise ImageProcessingError("Response is not an image")
            content_length = response.headers.get("Content-Length", "")
            if content_length.isdigit() and int(content_length) > MAX_DOWNLOAD_BYTES:
                raise ImageProcessingError("Image exceeds download size limit")

            content = bytearray()
            for chunk in response.iter_content(chunk_size=64 * 1024):
                self.stop_token.check()
                if len(content) + len(chunk) > MAX_DOWNLOAD_BYTES:
                    raise ImageProcessingError("Image exceeds download size limit")
                content.extend(chunk)
            if not content:
                raise ImageProcessingError("Empty image response")
            return bytes(content)

    @staticmethod
    def _prepare_image(content: bytes) -> Image.Image:
        try:
            with Image.open(io.BytesIO(content)) as source:
                if source.format not in SUPPORTED_FORMATS:
                    raise ImageProcessingError(f"Unsupported image format: {source.format}")
                if source.width * source.height > MAX_SOURCE_PIXELS:
                    raise ImageProcessingError("Image exceeds decoded pixel limit")
                source.verify()

            # Pillow requires reopening an image after verify().
            with Image.open(io.BytesIO(content)) as source:
                source.load()
                oriented = ImageOps.exif_transpose(source)
                # Composite transparent pixels on white before JPEG conversion.
                if "A" in oriented.getbands() or "transparency" in oriented.info:
                    rgba = oriented.convert("RGBA")
                    rgb = Image.new("RGB", rgba.size, "white")
                    rgb.paste(rgba, mask=rgba.getchannel("A"))
                else:
                    rgb = oriented.convert("RGB")
                rgb.thumbnail(MAX_IMAGE_SIZE, Image.Resampling.LANCZOS)
                return rgb
        except (UnidentifiedImageError, OSError, ValueError, SyntaxError,
                Image.DecompressionBombError) as exc:
            raise ImageProcessingError(f"Invalid or unreadable image: {exc}") from exc

    @staticmethod
    def _save(image: Image.Image, destination: Path) -> int:
        """Write atomically: an interrupted save cannot replace a valid cover."""
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=destination.parent, suffix=".tmp", delete=False
            ) as file:
                temporary = Path(file.name)
                image.save(file, format="JPEG", quality=JPEG_QUALITY, optimize=True)
            size = temporary.stat().st_size
            os.replace(temporary, destination)
            return size
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    @staticmethod
    def _relative_path(destination: Path) -> str:
        try:
            return destination.resolve().relative_to(BASE_DIR.resolve()).as_posix()
        except ValueError:
            return destination.resolve().as_posix()

    def _process_one(self, upc: str, url: str) -> ImageOutcome:
        if self.stop_token.requested:
            return ImageOutcome("stopped", image_error="Stopped by user")
        if not url:
            return ImageOutcome("missing", image_error="No source image URL")
        try:
            destination = self.settings.image_dir / f"{self._safe_upc(upc)}.jpg"
            self._validate_url(url)
            for attempt in range(1, self.settings.max_retries + 1):
                self.stop_token.check()
                try:
                    content = self._download(url)
                    break
                except (requests.RequestException, RetryableDownloadError) as exc:
                    self.logger.warning("Image %s | Attempt %d/%d | %s",
                                        upc, attempt, self.settings.max_retries, exc)
                    if attempt == self.settings.max_retries:
                        raise ImageProcessingError(f"Download retries exhausted: {exc}") from exc
                    self.stop_token.wait(self.settings.retry_delay * attempt)

            self.stop_token.check()
            with self._prepare_image(content) as image:
                self.stop_token.check()
                width, height = image.size
                size = self._save(image, destination)
            self.logger.info("Image saved | UPC: %s | %dx%d | %d bytes",
                             upc, width, height, size)
            return ImageOutcome("downloaded", self._relative_path(destination),
                                width, height, size)
        except PipelineStopped:
            return ImageOutcome("stopped", image_error="Stopped by user")
        except (ImageProcessingError, OSError) as exc:
            self.logger.error("Image failed | UPC: %s | %s", upc, exc)
            return ImageOutcome("failed", image_error=str(exc))

    def process(self, processed: pd.DataFrame) -> ImageProcessingResult:
        """Enrich validated rows with cover status, path and image metadata."""
        required = {"upc", "image_url"}
        missing = required.difference(processed.columns)
        if missing:
            raise ValueError(f"Missing required columns: {', '.join(sorted(missing))}")

        result = processed.copy()
        jobs = [(self._text(upc), self._text(url)) for upc, url in
                result[["upc", "image_url"]].itertuples(index=False, name=None)]
        # DataProcessor guarantees unique UPCs. Enforce this boundary as well
        # so that concurrent jobs never write the same destination file.
        identifiers = [upc.lower() for upc, _ in jobs]
        if len(identifiers) != len(set(identifiers)):
            raise ValueError("Duplicate UPCs: run DataProcessor before ImageProcessor")

        self.settings.image_dir.mkdir(parents=True, exist_ok=True)
        outcomes = {}
        if jobs:
            workers = min(self.settings.max_workers, len(jobs))
            with ThreadPoolExecutor(max_workers=workers,
                                    thread_name_prefix="image") as pool:
                futures = {pool.submit(self._process_one, *job): index
                           for index, job in enumerate(jobs)}
                for future in as_completed(futures):
                    outcomes[futures[future]] = future.result()

        ordered = [outcomes[index] for index in range(len(jobs))]
        for column in IMAGE_COLUMNS:
            values = [getattr(outcome, column) for outcome in ordered]
            dtype = "Int64" if column in {"image_width", "image_height", "image_size_bytes"} else "string"
            result[column] = pd.array(values, dtype=dtype)

        summary = ImageProcessingResult(result)
        if len(result) != summary.downloaded_count + summary.missing_count + summary.failed_count + summary.stopped_count:
            raise RuntimeError("Image processing reconciliation failed")
        self.logger.info("Image processing finished | Saved: %d | Missing: %d | Failed: %d",
                         summary.downloaded_count, summary.missing_count, summary.failed_count)
        return summary

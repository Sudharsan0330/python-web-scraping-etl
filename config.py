from dataclasses import dataclass
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent


@dataclass(frozen=True)
class ScraperConfig:

    base_url: str = "https://books.toscrape.com/"

    # Scraping configuration
    headless: bool = True
    max_pages: int = 5
    max_workers: int = 2

    # Retry and timeout configuration
    max_retries: int = 3
    explicit_wait: int = 15
    page_load_timeout: int = 30
    request_delay: float = 1.0
    retry_delay: float = 2.0

    # Output directories
    raw_data_dir: Path = BASE_DIR / "data" / "raw"
    processed_data_dir: Path = BASE_DIR / "data" / "processed"
    rejected_data_dir: Path = BASE_DIR / "data" / "rejected"
    image_dir: Path = BASE_DIR / "data" / "images"
    log_dir: Path = BASE_DIR / "logs"

    def __post_init__(self):

        if self.max_pages < 1:
            raise ValueError("max_pages must be greater than zero")

        if not 1 <= self.max_workers <= 3:
            raise ValueError("max_workers must be between 1 and 3")

        if self.max_retries < 1:
            raise ValueError("max_retries must be greater than zero")

        if self.explicit_wait <= 0 or self.page_load_timeout <= 0:
            raise ValueError("Timeout values must be positive")

        if self.request_delay < 1 or self.retry_delay < 0:
            raise ValueError("Invalid delay configuration")

    def create_directories(self):

        directories = (
            self.raw_data_dir,
            self.processed_data_dir,
            self.rejected_data_dir,
            self.image_dir,
            self.log_dir,
        )

        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)


config = ScraperConfig()

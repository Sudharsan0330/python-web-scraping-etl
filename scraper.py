from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from threading import Lock
from time import monotonic
from urllib.parse import urldefrag, urljoin, urlsplit

from selenium import webdriver
from selenium.common.exceptions import WebDriverException
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

from cancellation import PipelineStopped, StopToken
from config import ScraperConfig, config
from logging_utils import setup_logger


class ScrapeError(RuntimeError):
    """Raised when a scraping operation cannot be completed."""


@dataclass
class ScrapeResult:
    records: list[dict[str, str]]
    failures: list[dict[str, str]]
    pages_scraped: int
    discovered_count: int


class NavigationLimiter:
    """Control the interval between navigation attempts across workers."""

    def __init__(self, interval: float, stop_token=None):
        self.interval = interval
        self.stop_token = stop_token or StopToken()
        self._next = 0.0
        self._lock = Lock()

    def wait(self):
        with self._lock:
            self.stop_token.wait(self._next - monotonic())
            self._next = monotonic() + self.interval


class BrowserSession:
    """Own a single WebDriver; never share it between threads."""

    def __init__(self, settings: ScraperConfig, logger):
        self.settings = settings
        self.logger = logger
        self.driver = None

    def get(self):
        if self.driver is None:
            options = webdriver.ChromeOptions()
            if self.settings.headless:
                options.add_argument("--headless=new")
            options.add_argument("--window-size=1440,1000")
            self.driver = webdriver.Chrome(options=options)
            self.driver.set_page_load_timeout(
                self.settings.page_load_timeout
            )
        return self.driver

    def close(self):
        if self.driver is not None:
            try:
                self.driver.quit()
            except WebDriverException as exc:
                self.logger.warning("Browser cleanup failed: %s", exc)
            finally:
                self.driver = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class BookScraper:
    def __init__(self, settings: ScraperConfig = config):
        self.settings = settings
        self.logger = setup_logger(settings)
        self.stop_token = StopToken()
        self.limiter = NavigationLimiter(settings.request_delay, self.stop_token)
        self.source = urlsplit(settings.base_url)

    def set_stop_token(self, token):
        self.stop_token = token
        self.limiter.stop_token = token

    def _source_url(self, base: str, href: str) -> str:
        if not href:
            return ""
        url = urldefrag(urljoin(base, href))[0]
        target = urlsplit(url)
        if (target.scheme, target.netloc) != (
            self.source.scheme, self.source.netloc
        ):
            raise ScrapeError(f"Unexpected external URL: {url}")
        return url

    def _navigate(self, driver, url: str):
        self.stop_token.check()
        self._source_url(self.settings.base_url, url)
        self.limiter.wait()
        self.stop_token.check()
        driver.get(url)
        self.stop_token.check()
        self._source_url(self.settings.base_url, driver.current_url)

    def _retry(self, session, operation, url: str):
        for attempt in range(1, self.settings.max_retries + 1):
            self.stop_token.check()
            try:
                return operation(session.get(), url)
            except (WebDriverException, ScrapeError) as exc:
                self.logger.warning(
                    "Attempt %d/%d failed for %s: %s",
                    attempt, self.settings.max_retries, url, exc
                )
                session.close()
                self.stop_token.check()
                if attempt == self.settings.max_retries:
                    raise ScrapeError(f"{url}: {exc}") from exc
                self.stop_token.wait(self.settings.retry_delay * attempt)

    def _until(self, wait, condition):
        def checked(driver):
            self.stop_token.check()
            return condition(driver)
        return wait.until(checked)

    def _listing_page(self, driver, url: str):
        self._navigate(driver, url)
        links = self._until(WebDriverWait(driver, self.settings.explicit_wait),
            EC.presence_of_all_elements_located(
                (By.CSS_SELECTOR, "article.product_pod h3 a")
            )
        )
        urls = [
            self._source_url(driver.current_url, link.get_attribute("href"))
            for link in links
        ]
        urls = [link for link in urls if link]
        if not urls:
            raise ScrapeError("No product URLs found")
        next_links = driver.find_elements(By.CSS_SELECTOR, "li.next a")
        next_url = self._source_url(
            driver.current_url, next_links[0].get_attribute("href")
        ) if next_links else ""
        return urls, next_url

    def discover_urls(self):
        page_url = self.settings.base_url
        visited = set()
        unique_urls = {}
        with BrowserSession(self.settings, self.logger) as session:
            while page_url and len(visited) < self.settings.max_pages:
                if self.stop_token.requested:
                    break
                if page_url in visited:
                    raise ScrapeError(f"Pagination cycle: {page_url}")
                try:
                    urls, next_url = self._retry(session, self._listing_page, page_url)
                except PipelineStopped:
                    break
                visited.add(page_url)
                unique_urls.update(dict.fromkeys(urls))
                self.logger.info(
                    "Listing page %d | Unique products: %d",
                    len(visited), len(unique_urls)
                )
                page_url = next_url
        return list(unique_urls), len(visited)

    @staticmethod
    def _text(driver, selector: str) -> str:
        elements = driver.find_elements(By.CSS_SELECTOR, selector)
        return elements[0].text.strip() if elements else ""

    def _product_page(self, driver, url: str):
        self._navigate(driver, url)
        wait = WebDriverWait(driver, self.settings.explicit_wait)
        title = self._until(wait, EC.visibility_of_element_located(
            (By.CSS_SELECTOR, ".product_main h1")
        )).text.strip()
        rows = self._until(wait, EC.presence_of_all_elements_located(
            (By.CSS_SELECTOR, "table.table-striped tr")
        ))
        details = {
            row.find_element(By.TAG_NAME, "th").text.strip():
            row.find_element(By.TAG_NAME, "td").text.strip()
            for row in rows
        }
        ratings = driver.find_elements(
            By.CSS_SELECTOR, ".product_main .star-rating"
        )
        images = driver.find_elements(By.CSS_SELECTOR, "#product_gallery img")
        categories = driver.find_elements(By.CSS_SELECTOR, "ul.breadcrumb li a")
        return {
            "upc": details.get("UPC", ""),
            "title": title,
            "category": categories[-1].text.strip() if categories else "",
            "price_raw": self._text(driver, ".product_main .price_color"),
            "availability_raw": details.get("Availability", ""),
            "rating_raw": (ratings[0].get_attribute("class") or "") if ratings else "",
            "review_count_raw": details.get("Number of reviews", ""),
            "image_url": self._source_url(
                driver.current_url, images[0].get_attribute("src")
            ) if images else "",
            "product_url": url,
            "scraped_at_utc": datetime.now(timezone.utc).isoformat(),
        }

    def _scrape_batch(self, urls: list[str]):
        records, failures = [], []
        with BrowserSession(self.settings, self.logger) as session:
            for url in urls:
                if self.stop_token.requested:
                    break
                try:
                    record = self._retry(session, self._product_page, url)
                    records.append(record)
                    self.logger.info("Extracted: %s", record["title"])
                except PipelineStopped:
                    break
                except ScrapeError as exc:
                    failures.append({"product_url": url, "error": str(exc)})
                    self.logger.error("Product extraction failed: %s", exc)
        return records, failures

    def scrape(self) -> ScrapeResult:
        self.settings.create_directories()
        urls, pages = self.discover_urls()
        if self.stop_token.requested:
            return ScrapeResult([], [], pages, len(urls))
        if not urls:
            raise ScrapeError("No products discovered")
        workers = min(self.settings.max_workers, len(urls))
        records, failures = [], []
        with ThreadPoolExecutor(max_workers=workers,
                                thread_name_prefix="scraper") as pool:
            futures = [pool.submit(self._scrape_batch, urls[i::workers])
                       for i in range(workers)]
            for future in as_completed(futures):
                batch_records, batch_failures = future.result()
                records.extend(batch_records)
                failures.extend(batch_failures)
        records.sort(key=lambda record: record["product_url"])
        failures.sort(key=lambda record: record["product_url"])
        self.logger.info(
            "Finished | Discovered: %d | Extracted: %d | Failed: %d",
            len(urls), len(records), len(failures)
        )
        return ScrapeResult(records, failures, pages, len(urls))


if __name__ == "__main__":
    result = BookScraper().scrape()
    print(f"Pages: {result.pages_scraped}")
    print(f"Discovered: {result.discovered_count}")
    print(f"Extracted: {len(result.records)}")
    print(f"Failed: {len(result.failures)}")
    raise SystemExit(1 if result.failures else 0)

# Web Scraping & ETL Studio

A modular Python desktop application for extracting, transforming, validating, enriching and loading book catalogue data. Built with Selenium, Pandas, PySide6 and optional MySQL integration, this portfolio project demonstrates an end-to-end data automation workflow using the public [Books to Scrape](https://books.toscrape.com/) practice website.

**Status:** Implementation and offline test suite available. Live browser, desktop GUI and MySQL integration verification remain pending.

## Key features

- **Web scraping:** Automatic pagination, product URL discovery, URL deduplication, concurrent detail-page extraction, explicit waits, controlled navigation intervals and retry handling.
- **ETL and data quality:** Pandas-based cleaning, transformation, validation, duplicate resolution and separate rejection reports. Prices are represented as exact integer pence and decimal GBP values.
- **Image processing:** Concurrent downloads with file-size and image validation, aspect-ratio-preserving resizing, JPEG optimisation and UPC-based filenames. Image failures do not discard valid inventory records.
- **Database integration:** Optional MySQL loading with parameterised queries, UPC-based upserts, timestamp-aware updates, batch execution and transaction handling.
- **Desktop application:** PySide6 interface with configurable scraping settings, QThread-based background execution, stage progress, live logs, dataset preview and access to exported reports.
- **Observability and testing:** Rotating logs, per-run identifiers, CSV and JSON audit files, reconciliation checks and a Pytest regression suite.

## Architecture

```mermaid
flowchart TD
    A[PySide6 desktop interface] --> B[ETL pipeline controller]
    B --> C[Selenium extraction and URL discovery]
    C --> D[Raw CSV and scrape failure report]
    C --> E[Pandas transformation and validation]
    E --> F[Rejected records CSV]
    E --> G[Validated dataset]
    G --> H[Optional image enrichment]
    H --> I[Processed CSV]
    I --> J[Optional MySQL upsert]
    I --> K[Execution summary and audit reports]
    J --> K
    B -. configuration and logging .-> L[Configuration and rotating logs]
```

## Technology stack

| Area | Technology |
| --- | --- |
| Programming | Python |
| Web automation | Selenium WebDriver, Google Chrome |
| Concurrency | ThreadPoolExecutor, QThread |
| Data processing | Pandas |
| Image processing | Requests, Pillow |
| Desktop interface | PySide6 / Qt 6 Widgets |
| Database | MySQL, MySQL Connector/Python |
| Data exchange | CSV, JSON |
| Testing | Pytest, unittest.mock |
| Logging | Python logging, RotatingFileHandler |

## Repository structure

```text
python-web-scraping-etl/
|-- config.py                 # Centralised settings and validation
|-- logging_utils.py          # Shared rotating logger
|-- scraper.py                # Selenium extraction and concurrency
|-- data_processor.py         # Data transformation and validation
|-- image_processor.py        # Image downloading and processing
|-- database.py               # Optional MySQL loader
|-- etl_pipeline.py           # Pipeline orchestration and audit output
|-- gui.py                    # Desktop application entry point
|-- tests/
|   `-- test_etl_pipeline.py  # Offline regression tests
|-- requirements.txt         # Python dependencies
|-- .gitignore
|-- LICENSE
`-- README.md
```

Data and log folders are created at runtime.

## Getting started

### Prerequisites

- Python 3.11 or 3.12 recommended
- Google Chrome installed for live scraping
- Git (or download the repository ZIP)
- Internet access for dependency installation and live scraping
- MySQL 8.0.19 or later only if database loading is required

The commands below use Windows PowerShell and a virtual environment. Run them from a terminal, not inside the Python interactive prompt.

### Installation

```powershell
git clone https://github.com/Sudharsan0330/python-web-scraping-etl.git
cd python-web-scraping-etl
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Selenium may need internet access to obtain a compatible browser driver on its first run.

### Launch the application

```powershell
.\.venv\Scripts\python.exe gui.py
```

1. Keep the source website set to Books to Scrape.
2. For the first live run, select one listing page and one worker.
3. Enable headless browser mode and optionally download product images.
4. Leave **Load validated data to MySQL** unchecked unless the database has been configured.
5. Select **Start pipeline**. Review the execution logs, records preview and run summary after completion.
6. Select **Open output folder** to inspect the exported dataset.

The GUI previews up to 500 records. The CSV export contains the full processed dataset. Progress is reported by pipeline stage rather than as a precise per-product percentage.

### Run without the GUI

Use the same virtual environment and execute the following command from the repository root:

```powershell
.\.venv\Scripts\python.exe -c "from etl_pipeline import ETLPipeline; result = ETLPipeline().run(download_images=False, load_to_mysql=False); print(result.summary); raise SystemExit(0 if result.successful else 1)"
```

## Configuration

Defaults are defined in `config.py`. The GUI allows the page count, worker count, headless mode, image processing and database loading to be configured for a run.

| Setting | Default |
| --- | --- |
| Source | `https://books.toscrape.com/` |
| Maximum listing pages | 5 |
| Concurrent workers | 2 (allowed range: 1-3) |
| Headless browser | Enabled |
| Retry attempts | 3 |
| Explicit wait | 15 seconds |
| Page-load timeout | 30 seconds |
| Navigation interval | 1 second |
| Retry delay | 2 seconds |
| Maximum image dimensions | 1200 x 1200 pixels |
| Maximum image download size | 10 MiB |
| MySQL loading | Disabled by default |

## Optional MySQL integration

Create a dedicated local database with an account that has permission to create the `books` table and insert/update its records. For example, run the following statement using a MySQL administrative account:

```sql
CREATE DATABASE IF NOT EXISTS books_etl CHARACTER SET utf8mb4;
```

The application creates the `books` table automatically. Configure the connection through environment variables in the PowerShell session used to start the application:

```powershell
$env:MYSQL_HOST = "127.0.0.1"
$env:MYSQL_PORT = "3306"
$env:MYSQL_DATABASE = "books_etl"
$env:MYSQL_USER = "your_database_user"
$securePassword = Read-Host "MySQL password" -AsSecureString
$env:MYSQL_PASSWORD = [System.Net.NetworkCredential]::new("", $securePassword).Password
.\.venv\Scripts\python.exe gui.py
Remove-Item Env:MYSQL_PASSWORD
```

Enable **Load validated data to MySQL** in the GUI. The optional `MYSQL_BATCH_SIZE` environment variable defaults to 100.

Never commit credentials, database connection strings or private datasets. MySQL affected-row counts do not necessarily equal the number of unique records inserted. Table creation is separate from the transaction that loads the data. If database loading fails, previously exported CSV output remains available.

## Output and audit files

```text
data/
|-- raw/<run_id>/
|   `-- raw_books.csv
|-- processed/<run_id>/
|   |-- validated_books.csv
|   |-- processed_books.csv
|   `-- summary.json
|-- rejected/<run_id>/
|   |-- scrape_failures.csv
|   |-- rejected_books.csv
|   `-- image_failures.csv
`-- images/
    `-- <upc>.jpg
logs/
`-- pipeline.log
```

Run-specific CSV and JSON files are generated as their corresponding stages complete. Shared image files use UPC-based names and can be refreshed by subsequent successful runs. Audit summaries include execution status, timing, record counts, warnings, database status and generated file paths.

### Data model

| Field group | Examples |
| --- | --- |
| Product identity | UPC, title, category, product URL |
| Pricing | GBP price, integer pence |
| Inventory | Stock quantity, in-stock status |
| Ratings | Star rating, review count |
| Image metadata | Image URL, local path, status, dimensions, size, error |
| Audit | UTC extraction timestamp, execution summary |

## Testing

Run the automated regression suite from the repository root:

```powershell
.\.venv\Scripts\python.exe -m pytest tests -q
```

The test suite covers configuration, logger setup, data transformation, invalid and duplicate records, image processing, mocked database transactions, audit exports and pipeline failure handling. Selenium retry and Qt data-model tests are conditional on those packages being installed. Offline tests use fixtures and mock dependencies; they do not establish successful live browser or database integration.

### Live verification checklist

- [ ] Install dependencies and execute the regression suite locally.
- [ ] Launch the PySide6 application successfully.
- [ ] Complete a one-page live scrape and inspect the CSV and audit report.
- [ ] Verify image downloads and image failure reporting.
- [ ] Test optional MySQL loading against a dedicated local database.
- [ ] Repeat the database load and verify UPC-based upsert behaviour.
- [ ] Capture an actual application screenshot for the portfolio.

## Scope and limitations

- The scraper is designed for the Books to Scrape catalogue and its current page structure, not arbitrary websites.
- Scraping and image downloads use bounded concurrency and controlled request intervals.
- The GUI does not yet provide cooperative cancellation; a running pipeline must finish before the window can close.
- Dependencies are currently unpinned. Reproducible version constraints can be recorded after local verification.
- This is an independent portfolio project, not a production system or employer source-code repository. The demonstration source is a public scraping practice site.

## Author

**Sudharsan M** | Python Developer

[LinkedIn](https://www.linkedin.com/in/sudharsan-m-4b5b05292/) | [GitHub](https://github.com/Sudharsan0330)

## License

MIT. See the [LICENSE](LICENSE) file for details.

### Dashboard run controls

- **Start New:** starts a fresh run using the current configuration. Each run receives its own ID and output directories.
- **Stop Pipeline:** requests a cooperative stop. The UI displays `Stopping...` until active operations have returned or timed out and worker resources have been released. Stop is not a forced termination.
- **Reset:** clears the dashboard metrics, preview, displayed logs and run selection; restores the initial configuration. It does not delete files or database records. Reset and Start New are disabled during a run.

Stopped runs retain completed CSV files and images and write a run-specific summary. When extraction stops early, the raw CSV contains only the records successfully collected so far. Unattempted records are counted separately; they are not classified as scraping failures. If image processing stops, the exported inventory identifies unprocessed images as `stopped`. A requested stop before the MySQL data commit rolls back uncommitted data batches where the server confirms rollback; previously committed records are not undone. A stop requested during an already-started commit may arrive too late to prevent completion. MySQL table creation may persist because DDL commits separately.

The GUI waits for active Selenium or HTTP operations and their configured timeouts rather than forcibly destroying threads. Start New becomes available only after all workers finish.

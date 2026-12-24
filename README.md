# Real-Time Data Pipeline

A FastAPI, MySQL, and Kafka application for running a batch data pipeline, streaming simulated records, monitoring data quality, and exploring pipeline and Kafka analytics in a dark-themed single-page dashboard.

## Features

- **Batch processing:** fetches product data from DummyJSON, transforms it, and records pipeline execution history in MySQL.
- **Kafka streaming:** publishes product and simulated events to Kafka; a consumer validates events, retries database writes, and records processing metrics and errors.
- **Daily simulated generation:** continuously publishes configurable batches up to a daily target, with persisted progress and optional invalid-event generation.
- **Data quality monitoring:** reports missing values, duplicates, invalid values, and detailed quality issues from the current cleaned-products data.
- **Operational monitoring:** exposes Kafka health, consumer lag, processing metrics, recent errors, and simulated-generation progress.
- **Interactive analytics:** date-filtered execution and Kafka time series, including success/failure, duration, throughput, latency, retries, and recorded error trends.
- **Single-page dashboard:** responsive dashboard pages served by FastAPI, with Chart.js visualizations and the existing dark theme.

Historical quality-score, MySQL table-growth, consumer-lag, and daily-generation snapshots are not stored by the application. The analytics page presents current-state information or a clear limitation for those metrics rather than inventing historical values.

## Architecture

```mermaid
flowchart LR
    Browser[Browser dashboard] --> Web[FastAPI static frontend]
    Browser --> API[FastAPI REST API]
    Web --> API

    Source[DummyJSON] --> Batch[Batch pipeline]
    Batch --> Clean[Transform and validate]
    Clean --> MySQL[(MySQL)]

    Producer[Product producer] --> Kafka[(Kafka)]
    Simulator[Daily simulated producer] --> Kafka
    Kafka --> Consumer[Kafka consumer]
    Consumer --> Validate{Valid event?}
    Validate -->|Yes| MySQL
    Validate -->|No or processing failure| ErrorTopic[product_errors topic]
    Consumer --> Metrics[(kafka_processing_metrics)]
    Consumer --> Errors[(kafka_errors)]

    API --> MySQL
    API --> Kafka
```

The Kafka consumer processes `product_data` and `simulated_product_events`. It persists processing results and monitoring metrics in MySQL; invalid or failed events are also sent to the `product_errors` topic and recorded as errors.

## Technology stack

| Area | Technologies |
| --- | --- |
| Backend/API | Python 3.13, FastAPI, Uvicorn |
| Data and storage | MySQL, mysql-connector-python, pandas |
| Streaming | Apache Kafka, kafka-python |
| Frontend | HTML, CSS, JavaScript, Chart.js |
| Runtime | Docker Compose, Docker |
| Testing | pytest |

## Project structure

```text
.
├── backend/
│   ├── database/             # MySQL connection and database helpers
│   ├── kafka_integration/    # Kafka producers, consumer, and generation tracker
│   ├── modules/              # API routers, analytics, and quality analysis
│   ├── sql/                  # MySQL schema and index scripts
│   ├── tests/                # Backend test suite
│   ├── data/                 # Local/generated data (excluded from Git)
│   ├── main.py               # FastAPI application
│   └── paths.py              # Project and static-file paths
├── frontend/
│   └── static/               # SPA pages, styles, and scripts
├── docker-compose.yml
├── Dockerfile
├── .dockerignore
├── .env.example
├── .gitignore
├── pytest.ini
├── requirements.txt
└── README.md
```

## Requirements and configuration

- Python 3.13 for running the backend directly.
- Docker Desktop with Docker Compose for the containerized services.
- A reachable MySQL server and the project's required application tables.
- A Kafka broker with the topics `product_data`, `simulated_product_events`, and `product_errors`.
- Network access to DummyJSON when running the batch pipeline.

The Compose configuration expects the Kafka broker to be on the external Docker network `kafka-learning_default`, reachable as `broker:29092`. Start or connect the broker before starting the application services. MySQL is expected on the host at port 3306 and is reached from containers as `host.docker.internal`.

1. Copy `.env.example` to `.env`.
2. Set `DB_USER` and `DB_PASSWORD` in `.env`, and adjust the host, database, Kafka, or simulation settings for your environment. Never commit `.env`.
3. Ensure the `pipeline` database and application tables used by the batch pipeline and dashboard exist. `backend/sql/pipline.sql` creates the legacy `products` table; it is not a complete schema/bootstrap script for all application tables.
4. Apply `backend/sql/kafka_monitoring.sql` to create or update the Kafka metrics and error tables. Apply `backend/sql/analytics_indexes.sql` where appropriate for the pipeline history table. These scripts target the `pipeline` database.
5. Ensure the Kafka broker and required topics are available.

The checked-in `.env.example` contains blank database credentials and safe configuration defaults. Environment variables:

| Variable | Purpose |
| --- | --- |
| `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME` | MySQL connection |
| `DB_HOST_DOCKER` | MySQL hostname used by Docker (defaults to `host.docker.internal`) |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka address for local execution |
| `KAFKA_BOOTSTRAP_SERVERS_DOCKER` | Kafka address for containers (defaults to `broker:29092`) |
| `KAFKA_REQUEST_TIMEOUT_MS` | Kafka health/monitor request timeout |
| `KAFKA_STARTUP_RETRY_SECONDS` | Kafka startup retry delay |
| `KAFKA_DB_RETRY_ATTEMPTS`, `KAFKA_DB_RETRY_DELAY_SECONDS` | Consumer database retry behavior |
| `DAILY_RECORD_TARGET`, `BATCH_SIZE`, `DAILY_TIMEZONE` | Simulated daily generation schedule |
| `SIMULATED_INVALID_PERCENTAGE` | Percentage of generated events intentionally marked invalid |
| `SIMULATED_PUBLISH_RETRY_ATTEMPTS`, `SIMULATED_PUBLISH_RETRY_DELAY_SECONDS` | Simulated producer retry behavior |

## Run locally

From the project root in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m uvicorn backend.main:app --reload --port 8000
```

Open [http://127.0.0.1:8000](http://127.0.0.1:8000) for the dashboard or [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs) for the interactive API docs. The local API command runs the API service; Kafka consumer and simulated producer are separate processes/services.

## Run with Docker Compose

After configuring `.env`, MySQL, and the external Kafka broker/network:

```powershell
docker compose up -d --build
docker compose ps
docker compose logs -f api consumer simulated-producer
```

The dashboard and API are available at [http://localhost:8001](http://localhost:8001); API docs are at [http://localhost:8001/docs](http://localhost:8001/docs).

Stop the project services with:

```powershell
docker compose down
```

Compose starts the API, Kafka consumer, and simulated producer. It does not create or start MySQL or Kafka; those services must already be reachable. For the batch pipeline, use the dashboard or call `POST /pipeline/run`.

## API endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/status` | API/service status |
| `GET` | `/pipeline/status` | Current pipeline status |
| `POST` | `/pipeline/run` | Start a batch pipeline execution |
| `GET` | `/pipeline/history` | Stored pipeline execution history |
| `GET` | `/products` | List stored products |
| `POST` | `/products` | Add a product |
| `GET` | `/products/search?title=...` | Search products by title |
| `GET` | `/products/{product_id}` | Get a product by ID |
| `PUT` | `/products/{products_id}` | Update a product |
| `DELETE` | `/products/{products_id}` | Delete a product |
| `GET` | `/quality-report` | Current cleaned-data quality report |
| `GET` | `/quality-issues` | Current detailed quality issues |
| `GET` | `/kafka/health` | Kafka and consumer health |
| `GET` | `/kafka/metrics` | Kafka processing metrics |
| `GET` | `/kafka/lag` | Current consumer lag |
| `GET` | `/kafka/errors?limit=50` | Recent recorded Kafka errors |
| `GET` | `/kafka/generation` | Simulated-generation progress |
| `GET` | `/kafka/monitoring` | Combined Kafka monitoring information |
| `GET` | `/analytics/summary` | Date-filtered historical analytics |

Analytics accepts optional UTC `start` and `end` date/time query parameters. The `end` value is exclusive; if omitted, the endpoint uses the previous seven days. For example:

```text
/analytics/summary?start=2025-01-01T00:00:00Z&end=2025-01-08T00:00:00Z
```

The analytics API aggregates stored pipeline runs, Kafka processing metrics, and recorded Kafka errors. It requires MySQL 8.0 or later for the historical P95 latency query.

## Kafka workflow

1. Producers publish product records to `product_data` or simulated events to `simulated_product_events`.
2. The consumer validates records and stores accepted data in MySQL.
3. Processing outcomes, duration, and retries are recorded in `kafka_processing_metrics`.
4. Invalid records or processing failures are published to `product_errors` and recorded in `kafka_errors`.
5. The Kafka monitoring and analytics endpoints read the persisted metrics and errors; consumer lag is a current broker measurement, not a stored time series.

Daily simulation defaults to a target of 500 records in batches of 5, using `Asia/Kolkata`. Configure these values through `.env`; generation progress is stored locally under `backend/data/`.

## Data quality and analytics

The quality report and issue list analyze the current cleaned product data. Historical analytics use actual stored pipeline and Kafka records, filtered by the requested time range. Quality-score history, clean-versus-affected record history, MySQL row-growth history, and historical consumer-lag snapshots are not currently persisted, so the dashboard does not present fabricated time series for them.

## Testing

Install the requirements and run the complete backend suite from the project root:

```powershell
python -m pip install -r requirements.txt
python -m pytest -q
```

The tests cover API behavior, pipeline/data quality, analytics date ranges, Kafka processing and monitoring, simulated generation, and database connection behavior. Tests that require live services need the corresponding MySQL/Kafka configuration and services to be available.

## Credential safety

Keep credentials in the local `.env` file or a deployment secret store. `.gitignore` excludes `.env` variants (except `.env.example`), common credential files, generated data, logs, virtual environments, caches, and build artifacts. Review staged changes before publishing:

```powershell
git status --short
git diff --cached --stat
```

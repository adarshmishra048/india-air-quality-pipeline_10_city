# India Air Quality Data Engineering Pipeline

[![CI](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions/workflows/ci.yml)

A data engineering project for collecting, validating and analysing air quality measurements from the OpenAQ API across ten Indian cities.

I started this project to learn how a data pipeline works beyond individual Python scripts and SQL queries. The idea is to follow the entire journey of a measurement: from the source API to raw storage, data quality checks, daily summaries and eventually an analytics dashboard.

The project currently focuses on PM2.5. The local pipeline is working, and the first controlled ingestion of real historical data into Supabase Storage has been completed. Databricks, PySpark and Delta Lake are the next major pieces of the project.

## Current status

**Last updated: December 27, 2026**

| Component                                        | Status                                        |
| ------------------------------------------------ | --------------------------------------------- |
| OpenAQ extraction and pagination                 | Implemented                                   |
| City and sensor discovery                        | Implemented; registry still under development |
| Local Bronze, Silver and Gold processing         | Implemented                                   |
| Daily orchestration, locking and recovery checks | Implemented locally                           |
| Supabase S3 compatibility testing                | 5/5 live scenarios passed                     |
| Historical OpenAQ cloud ingestion                | One-time pilot completed and verified         |
| Telegram notifications                           | Verified for compatibility testing            |
| Automated tests                                  | 2,853 passed, plus 383 subtests               |
| AWS S3 and Lambda                                | Local simulations only                        |
| Automated cloud ingestion                        | Not enabled                                   |
| Databricks, PySpark and Delta Lake               | Planned                                       |
| Analytics dashboard                              | Planned                                       |

This is a development and learning project, not a production air quality monitoring service. Ten cities are in scope, but the successful historical cloud pilot covers only one Delhi sensor and one UTC day.

## Cities in scope

| City      | City      |
| --------- | --------- |
| Delhi     | Hyderabad |
| Mumbai    | Lucknow   |
| Kolkata   | Jaipur    |
| Chennai   | Pune      |
| Bengaluru | Ahmedabad |

Location discovery found 267 candidates across these cities. Spatial checks matched 204 candidates to municipal boundaries; the remaining 63 required further review. Finding a location near a city is not enough to treat it as part of that city or to approve its sensors for ingestion.

## Architecture

The local pipeline separates ingestion from processing so that historical measurements can be replayed without making another OpenAQ request.

```mermaid
flowchart TD
    A[OpenAQ API] --> C[Registry-driven extraction]
    B[City, location and sensor registries] --> C
    O[Daily orchestrator] --> L[Lock and recovery checks]
    L --> C
    C --> D[Bronze - raw JSON]
    C --> M[Extraction manifest]
    D --> E[Silver - validation and deduplication]
    M --> E
    E --> F[Gold - daily sensor summaries]
    D -. One-time historical pilot .-> S[Supabase Storage]
```

The Supabase branch is a separate, controlled historical upload. It is not yet connected to the normal extractor or downstream readers.

The intended cloud architecture is:

```mermaid
flowchart LR
    A[Scheduler] --> B[OpenAQ ingestion]
    B --> C[Supabase Storage]
    C --> D[Databricks / PySpark]
    D --> E[Delta Bronze]
    E --> F[Delta Silver]
    F --> G[Delta Gold]
    G --> H[Dashboard]
    B -. Monitoring .-> T[Telegram]
```

Scheduling, Spark processing, Delta tables and the dashboard in this second diagram are planned, not deployed. AWS remains an alternative once the account and billing setup is resolved.

## Technology stack

| Technology                              | Use                                                 |
| --------------------------------------- | --------------------------------------------------- |
| Python 3.14.4                           | Extraction, transformation and orchestration        |
| OpenAQ API v3 and Requests              | Measurement retrieval                               |
| Shapely and PyProj                      | Geographic boundary and location validation         |
| JSON, gzip and SHA-256                  | Raw storage, compression and integrity verification |
| Supabase Storage and boto3              | S3-compatible object storage                        |
| pytest, unittest.mock                   | Regression tests and simulated external services    |
| Linux fcntl                             | Local pipeline locking                              |
| Git and GitHub Actions                  | Version control and continuous integration          |
| Telegram Bot API                        | Compatibility test notifications                    |
| Databricks, PySpark, Delta Lake and SQL | Planned distributed processing and analytics        |

## Medallion architecture

### Bronze: preserve the source

Bronze keeps the original API responses, including pagination metadata. Each extraction creates a manifest identifying the source files, sensor, date window and result counts. Raw data is retained for auditing and replay rather than being silently corrected in place.

### Silver: validate and clean

Silver checks measurement values, timestamps, units and pollutant identity. It tracks source flags, identifies exact duplicates and conflicting records, and preserves source lineage. Missing intervals are reported rather than filled with invented measurements.

### Gold: prepare data for analysis

Gold produces daily sensor-level summaries, including average, minimum and maximum concentrations, measurement counts and temporal coverage. The local pipeline uses duration-weighted averages and a configurable development coverage threshold (75% by default).

A sensor-level PM2.5 summary is not a city-wide estimate, and PM2.5 concentration is not the same thing as AQI.

## Supabase Storage

Supabase is the current development cloud storage provider. I chose the S3-compatible interface so that the storage integration can use familiar object storage conventions without tying the entire pipeline to the current provider.

| Setting                       | Value                                  |
| ----------------------------- | -------------------------------------- |
| Region                        | `ap-northeast-1`                       |
| Bucket                        | `air-quality-raw`                      |
| Public access                 | Disabled in dashboard                  |
| Configured bucket file limit  | 10 MB                                  |
| Allowed content types         | `application/json`, `application/gzip` |
| Overwrite and production mode | Disabled in application configuration  |
| Normal cloud reads and writes | Disabled                               |

Measurement objects use a partitioned path based on the pollutant, measurement date, city, sensor, run ID and page number. Measurements are compressed with gzip; metadata uses JSON.

### S3 compatibility milestone — December 26, 2026

Five live scenarios passed: object metadata, SHA-256 checksum, conditional writes, compression and the combined scenario. The compatibility harness also delivered both STARTED and SUCCESS Telegram notifications.

The run created five synthetic objects using six upload attempts and ten read attempts, or sixteen reserved operations in total, within the thirty-operation budget. Reserved upload and download bytes were 282 and 50,005 respectively. No deletion or automatic SDK retry was allowed.

Reports are stored locally under `data/metadata/supabase_compatibility_reports/`.

### First real historical ingestion — December 27, 2026

The next milestone was to upload an existing, validated OpenAQ Bronze file to Supabase and verify that it could be downloaded and restored without changing its original bytes.

| Field                        | Result            |
| ---------------------------- | ----------------- |
| City                         | Delhi             |
| Sensor ID                    | 12234778          |
| Parameter                    | PM2.5             |
| Measurement date (UTC)       | December 15, 2026 |
| Measurements                 | 88                |
| Expected 15-minute intervals | 96                |
| Missing intervals            | 8                 |
| Temporal coverage            | 91.67%            |
| Original JSON                | 59,908 bytes      |
| Compressed gzip              | 1,791 bytes       |
| Storage savings              | 97.01%            |
| Upload response              | HTTP 200          |
| End-to-end integrity         | Verified          |

The historical source was already present locally, so this pilot did not need a fresh OpenAQ extraction.

The object was stored at the following key in the private bucket:

```text
raw/openaq/measurements/parameter=pm25/date=2026-12-15/city=delhi/sensor_id=12234778/run_id=20261227T144523736897Z_2001982392c7/page_0001.json.gz
```

The verification download matched the prepared compressed bytes, SHA-256 checksums, object metadata and original JSON. Gzip decompression, pagination and the count of all 88 measurements were checked successfully.

The pilot was limited to one upload and one verification download. It used conditional creation, explicit authorization and a persistent local reservation, with no overwrite, deletion or automatic retry. All 24 post-ingestion report checks passed.

The reservation has been consumed. Do not remove the ledger or rerun the live pilot to reproduce the result. The local reports and reservation are retained at:

```text
data/metadata/supabase_ingestion_reports/
data/metadata/supabase_ingestion_ledger/pilot_reservation.json
```

The operation limits and reservations protect this local pilot. They are not a provider-enforced spending cap, an account-wide quota, or a distributed lock. The successful test also does not establish that other clients are unable to modify or delete stored objects.

## Repository structure

The main files and packages are organised as follows (individual maintenance scripts and test files are omitted for readability):

```text
.
├── .github/workflows/              # CI and manual verification
├── aws_integration/                # Development-only AWS S3 and Lambda
├── config/                         # City, location, sensor and AWS settings
├── events/                         # Local Lambda event fixtures
├── maintenance/                    # Discovery, geography and registry utilities
├── scripts/integration/            # Supabase compatibility harness
├── supabase_integration/
│   ├── compression.py
│   ├── controlled_ingestion.py
│   ├── ingestion_ledger.py
│   ├── s3_config.py
│   ├── s3_keys.py
│   └── s3_storage.py
├── tests/
├── data/                           # Local generated files; ignored by Git
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── discovery/
│   ├── metadata/
│   └── reference/
├── openaq_measurements.py
├── raw_storage.py
├── registry_loader.py
├── run_extraction.py
├── extraction_manifest.py
├── bronze_batch_reader.py
├── duplicate_detection.py
├── silver_batch_processing.py
├── gold_batch_processing.py
├── refresh_pilot_sensor_metadata.py
├── daily_pipeline_orchestrator.py
├── live_pipeline_orchestrator.py
├── pipeline_replay_orchestrator.py
├── pipeline_lock.py
├── pipeline_recovery.py
├── telegram_notifier.py
├── requirements.txt
└── requirements-dev.txt
```

## Getting started

The project has been developed using Python 3.14.4 on Linux. Linux is currently required for the local file-locking implementation.

### Installation

```bash
git clone https://github.com/adarshmishra048/india-air-quality-pipeline_10_city.git
cd india-air-quality-pipeline_10_city

python3 -m venv .venv
source .venv/bin/activate

python -m pip install -r requirements.txt
python -m pip install -r requirements-dev.txt
python -m pip check
```

### Configuration

API credentials are supplied through environment variables. For local use, export the OpenAQ API key without echoing it to the terminal:

```bash
read -rs -p "OpenAQ API key: " OPENAQ_API_KEY
echo
export OPENAQ_API_KEY
```

For Supabase configuration validation and the optional integration tools, configure the following variables in your local environment. Never paste actual secrets into the README or commit them to Git.

| Variable                        | Purpose                           |
| ------------------------------- | --------------------------------- |
| `SUPABASE_S3_ENDPOINT`          | Project-specific S3 endpoint      |
| `SUPABASE_S3_REGION`            | Configured region                 |
| `SUPABASE_S3_BUCKET`            | Bucket name                       |
| `SUPABASE_S3_ACCESS_KEY_ID`     | S3 credential                     |
| `SUPABASE_S3_SECRET_ACCESS_KEY` | S3 credential                     |
| `TELEGRAM_BOT_TOKEN`            | Optional notification credential  |
| `TELEGRAM_CHAT_ID`              | Optional notification destination |

The automated test suite uses synthetic data and mocks and does not require real credentials.

Generated data, downloaded geographic boundaries and development registry artifacts are not included in Git. To run live extraction or offline replay, restore the required local files from a trusted backup or generate them using the maintenance utilities. Complete data bootstrapping from a fresh clone is not automated yet.

## Running the pipeline

Run commands from the project root. For the local daily pipeline, choose an existing development registry and a completed UTC date:

```bash
REGISTRY_DIR="data/discovery/development_sensor_registries/YOUR_REGISTRY"
EXTRACTION_DATE="YYYY-MM-DD"
```

Replace both placeholders with actual values before running these commands.

### 1. Review the daily extraction plan

```bash
python daily_pipeline_orchestrator.py \
    --registry-dir "$REGISTRY_DIR" \
    --date "$EXTRACTION_DATE" \
    --min-coverage 75 \
    --dry-run
```

### 2. Execute the local daily pipeline

After reviewing the plan, use the explicit execution flag:

```bash
python daily_pipeline_orchestrator.py \
    --registry-dir "$REGISTRY_DIR" \
    --date "$EXTRACTION_DATE" \
    --min-coverage 75 \
    --execute
```

This makes real OpenAQ API requests and writes local artifacts. Omitting the date selects the previous completed UTC day. The orchestrator refreshes sensor metadata, extracts measurements, runs local processing and validates the resulting artifacts. It skips a previously validated successful run and blocks unresolved run history.

For lower-level debugging and replay:

```bash
python refresh_pilot_sensor_metadata.py --help
python live_pipeline_orchestrator.py --help
python pipeline_replay_orchestrator.py --help
```

Offline replay processes an existing extraction manifest without fetching the measurements again. Lower-level commands do not provide all the safeguards of the daily entry point.

### 3. Inspect Supabase configuration locally

With the required configuration variables set, and cloud-execution authorization variables unset:

```bash
python -m supabase_integration.s3_config
python -m scripts.integration.verify_supabase_s3_compatibility
python -m supabase_integration.controlled_ingestion
```

These are the default local validation / dry-run invocations, with no cloud-execution flag. The historical ingestion dry run also requires the original approved local Bronze file, which is not included in the repository. A dry run does not consume the one-time reservation.

The live compatibility harness requires both explicit CLI authorization and `SUPABASE_COMPATIBILITY_TESTS_ENABLED=true`. Telegram delivery has its own opt-in variable, `SUPABASE_COMPATIBILITY_TELEGRAM_ENABLED`. Leave cloud authorization disabled for ordinary development. The completed historical pilot does not need another live execution.

### Maintenance utilities

```bash
python -m maintenance.validate_city_coordinates
python -m maintenance.validate_city_boundaries
python -m maintenance.run_sensor_discovery --help
python -m maintenance.record_boundary_investigation_evidence --help
```

## Data quality and execution safety

The pipeline checks for invalid or missing values, negative concentrations, incorrect units, invalid timestamps, duplicate and conflicting measurements, source flags, stale sensor metadata and incomplete extraction. It reconciles measurement counts and checks lineage across the processing layers.

Local daily orchestration uses a non-blocking exclusive Linux file lock to prevent overlapping runs by cooperating processes using the same lock path. A successful historical run is checked against its manifests, hashes, sensor identities and coverage before being skipped.

Failed, interrupted or unresolved run history blocks automatic re-extraction. Recovery currently requires inspection of the original artifacts. Local locking is not a distributed coordination mechanism, and direct lower-level calls can bypass the daily orchestrator's safeguards.

## Testing and CI

Run the automated suite from the project root:

```bash
python -m pytest tests/ -q --strict-config --strict-markers
python -m pip check
```

The latest reported full local run (December 27, 2026) completed with:

| Result                                |        Count |
| ------------------------------------- | -----------: |
| Tests passed                          |        2,853 |
| Subtests passed (reported separately) |          383 |
| Failures                              |            0 |
| Runtime                               | 3.81 seconds |

The suite covers extraction, registries, data quality, replay, concurrency, recovery, storage guards, compression, compatibility scenarios, Telegram, controlled ingestion and persistent reservation handling. Unit tests and mocked operations are distinct from the live cloud milestones described above.

GitHub Actions provides continuous integration and separate manually triggered verification workflows:

| Workflow                    | Purpose                                                                                               |
| --------------------------- | ----------------------------------------------------------------------------------------------------- |
| `ci.yml`                    | Dependency checks, compilation, environment isolation and automated tests on pushes and pull requests |
| `supabase-verification.yml` | Manual verification against an existing synthetic cloud object                                        |
| `telegram-verification.yml` | Manual notification verification                                                                      |

Routine CI does not run live ingestion or compatibility uploads. Manual cloud verification uses GitHub Secrets.

[View workflow runs](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions)

## AWS development work

The AWS integration is retained as a separate development path. It includes S3 configuration validation, object key construction, conditional request preparation, checksum validation and mocked storage operations. The Lambda components validate local manual and scheduled events, registry data and extraction deadlines.

Local demonstrations:

```bash
python -m aws_integration.s3_config
python -m aws_integration.s3_keys
python -m aws_integration.s3_storage
python -m aws_integration.lambda_config
python -m aws_integration.lambda_event --event events/scheduled_event.json
python -m aws_integration.lambda_handler --event events/manual_event.json
```

These demonstrations do not deploy cloud resources or require AWS credentials. Lambda's handler currently validates and plans execution; the mock ingestion engine is a separate component. The intended AWS services have not been deployed, and billing and account readiness remain unresolved.

## Roadmap

- [x] Collect and validate OpenAQ measurements locally.
- [x] Discover monitoring locations and prepare a development sensor registry.
- [x] Implement local Bronze, Silver and Gold transformations.
- [x] Add orchestration, replay, testing, concurrency and recovery controls.
- [x] Build development-only AWS S3 and Lambda simulations.
- [x] Verify Supabase S3-compatible storage and Telegram notifications.
- [x] Complete the one-time historical OpenAQ cloud ingestion pilot.
- [ ] Establish a safe, repeatable cloud ingestion and manifest workflow.
- [ ] Add persistent cumulative usage monitoring and distributed execution protection.
- [ ] Connect verified cloud data to Databricks.
- [ ] Build PySpark transformations and Delta Lake tables.
- [ ] Expand validated sensor coverage across the ten cities.
- [ ] Enable bounded daily scheduling and pipeline monitoring.
- [ ] Create an interactive dashboard and explore natural-language analytics.

## Limitations

- The ten-city development registry and geographic classifications need further review before production use.
- The historical cloud pilot validates only one sensor-day; it does not demonstrate ongoing multi-city cloud ingestion.
- Daily windows are UTC, not Indian local calendar days.
- Missing intervals and flagged or conflicting records can affect summary interpretation.
- Cloud objects are not yet supported by the normal local downstream readers.
- Local manifests and locks do not provide distributed transactions, crash-atomic cloud recovery or full idempotency.
- Automated scheduling, production monitoring and account-wide quota enforcement are not implemented.
- The project targets free-service usage, but application limits do not guarantee a provider will never charge or restrict service.

## Data sources and security

- [OpenAQ](https://openaq.org/) and [OpenAQ API documentation](https://docs.openaq.org/)
- DataMeet-derived municipal boundary datasets. Boundary provenance, licences, attribution and geographic suitability need review before redistribution or production use.

Environment files, generated datasets, virtual environments, local reports, logs and caches are excluded from Git. The repository contains source code, not a complete backup of the local datasets or the ingestion ledger.

Keep secrets out of commits and logs, and preserve the ledger and reports when backing up local data. Production credentials, normal cloud writes and scheduled cloud execution should remain disabled until the relevant safety and recovery controls are in place.

## Author

**Adarsh Mishra**

[GitHub](https://github.com/adarshmishra048)

This is an ongoing hands-on project in data engineering, built incrementally to understand the design decisions behind a reliable pipeline rather than just its final output.

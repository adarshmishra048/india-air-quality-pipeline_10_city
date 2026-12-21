# India Air Quality Data Engineering Pipeline

[![CI](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions/workflows/ci.yml)

A multi-city data engineering project that collects air quality
measurements from the OpenAQ API, validates and processes the data,
and generates daily PM2.5 summaries using a medallion architecture.

## Project Status

The local Python development pipeline is operational, including daily
orchestration, duplicate-run prevention, execution locking and recovery
checks. GitHub Actions CI is operational on the public repository.
The local suite passed 107 tests in a fresh environment; the corrected
GitHub Actions workflow also completed successfully.
Cloud deployment, automated daily scheduling, PySpark processing,
Delta Lake integration and dashboard development are planned.

This project currently uses a development-only sensor registry.
It is not approved for production use.

## Project Objectives

- Collect air quality measurements from 10 Indian cities.
- Preserve immutable raw API responses.
- Implement Bronze, Silver and Gold processing layers.
- Detect invalid, duplicate and conflicting measurements.
- Maintain data lineage and extraction manifests.
- Calculate daily pollutant summaries and temporal coverage.
- Automate daily ingestion and processing.
- Build a cloud-based analytics platform.

## Cities Covered

| No. | City      |
| --- | --------- |
| 1   | Delhi     |
| 2   | Mumbai    |
| 3   | Kolkata   |
| 4   | Chennai   |
| 5   | Bengaluru |
| 6   | Hyderabad |
| 7   | Lucknow   |
| 8   | Jaipur    |
| 9   | Pune      |
| 10  | Ahmedabad |

## Technology Stack

### Currently Implemented

| Technology    | Purpose                    |
| ------------- | -------------------------- |
| Python        | Pipeline development       |
| OpenAQ API v3 | Air quality data source    |
| Requests      | HTTP communication         |
| Shapely       | Spatial analysis           |
| PyProj        | Coordinate transformations |
| JSON          | Local data storage         |
| unittest      | Automated testing          |
| Git           | Version control            |
| GitHub        | Source code repository     |
| GitHub Actions | Continuous integration |
| Linux `fcntl` | Local execution locking |

### Planned Technologies

- AWS Lambda
- Amazon EventBridge
- Amazon S3
- Amazon CloudWatch and AWS billing alarms
- Databricks
- Apache Spark and PySpark
- Delta Lake
- SQL analytics
- Interactive dashboard with natural-language queries

## Current Pipeline Architecture

```mermaid
flowchart TD
    O[Daily Orchestrator] --> L[Exclusive Lock and Recovery Checks]
    L --> V{Validated successful run exists?}
    V -->|Yes| S[Skip extraction]
    V -->|No unresolved history and no prior success| B[Sensor Metadata Refresh and Registry]
    A[OpenAQ API v3] --> B
    B --> C[Measurement Extraction]
    A --> C
    L -->|Unresolved or invalid history| X[Stop for investigation]
    C --> D[Bronze Raw JSON]
    C --> E[Extraction Manifest]
    D --> F[Silver Processing]
    E --> F
    F --> G[Gold Daily Summaries]
    G --> H[Analytics Outputs]
    F --> I[Data Quality and Lineage]
    G --> I
```

## Planned Cloud Architecture

```mermaid
flowchart TD
    A[Amazon EventBridge] --> B[AWS Lambda]
    C[OpenAQ API] --> B
    B --> D[Amazon S3 Raw Storage]
    D --> E[Databricks PySpark]
    E --> F[Bronze Delta Tables]
    F --> G[Silver Delta Tables]
    G --> H[Gold Delta Tables]
    H --> I[Analytics Dashboard]
    I --> J[Natural Language Queries]
```

Cloud services will be evaluated against available free-tier
limits before deployment. Billing alarms are planned but are not hard
spending caps. No cloud resources are deployed yet.

## Medallion Architecture

### Bronze Layer

- Preserves original API response content.
- Stores raw files using unique filenames.
- Retains source data for auditing and replay.
- Maintains extraction manifests.

### Silver Layer

- Validates measurement values and timestamps.
- Validates pollutant parameters and units.
- Detects exact duplicates and conflicting measurements.
- Tracks data quality classifications.
- Calculates temporal coverage.
- Preserves source lineage.

### Gold Layer

- Generates daily sensor-level PM2.5 summaries.
- Calculates duration-weighted average concentrations.
- Calculates minimum and maximum concentrations.
- Reports measurement counts and coverage percentages.
- Applies a configurable development coverage threshold.

The default development coverage threshold is 75%.

Sensor-level summaries are not necessarily representative of
an entire city's air quality. PM2.5 concentrations are not AQI values.

## Project Structure

```text
india-air-quality-pipeline/
├── .github/
│   └── workflows/
│       └── ci.yml
├── config/
│   ├── cities.json
│   ├── city_coordinates.json
│   ├── locations.json
│   └── sensors.json
├── maintenance/
│   ├── Location discovery utilities
│   ├── Boundary validation utilities
│   ├── Sensor discovery utilities
│   ├── Registry preparation utilities
│   └── Sensor quality validation utilities
├── tests/
│   ├── __init__.py
│   ├── test_daily_pipeline_orchestrator.py
│   ├── test_duplicate_detection.py
│   ├── test_gold_batch_processing.py
│   ├── test_live_pipeline_orchestrator.py
│   ├── test_pipeline_concurrency.py
│   ├── test_pipeline_lock.py
│   ├── test_pipeline_recovery.py
│   ├── test_pipeline_replay_orchestrator.py
│   ├── test_raw_storage_v2.py
│   ├── test_refresh_pilot_sensor_metadata.py
│   └── test_silver_batch_processing.py
├── data/                              # Local, ignored by Git
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── discovery/
│   ├── metadata/
│   └── reference/
├── bronze_batch_reader.py
├── classify_sensor_freshness.py
├── daily_pipeline_orchestrator.py
├── discover_location_sensors.py
├── duplicate_detection.py
├── extraction_manifest.py
├── gold_batch_processing.py
├── live_pipeline_orchestrator.py
├── openaq_measurements.py
├── pipeline_lock.py
├── pipeline_recovery.py
├── pipeline_replay_orchestrator.py
├── raw_storage.py
├── refresh_pilot_sensor_metadata.py
├── registry_loader.py
├── run_extraction.py
├── silver_batch_processing.py
├── requirements.txt
├── README.md
└── .gitignore
```

The maintenance directory entries above describe groups of
utilities rather than additional subdirectories.

## Installation

The project has been developed and tested using Python 3.14.4.

### Clone the repository

```bash
git clone https://github.com/adarshmishra048/india-air-quality-pipeline_10_city.git
cd india-air-quality-pipeline_10_city
```

The repository is public. Linux is the supported environment for the
current file-locking implementation; CI uses Ubuntu 24.04.

### Create a virtual environment

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### Install dependencies

```bash
python -m pip install -r requirements.txt
python -m pip check
```

## API Configuration

Obtain an API key from OpenAQ.

https://openaq.org/

Configure the API key in your terminal session:

```bash
read -s -p "Enter OpenAQ API key: " OPENAQ_API_KEY
echo
export OPENAQ_API_KEY
```

Never commit API keys or other credentials to version control.

## Local Data Prerequisites

Generated data, extraction manifests, downloaded boundaries and
development sensor registries are excluded from Git.

A fresh clone can run the automated test suite, but live extraction
and offline replay require the appropriate local data artifacts.

Restore these artifacts from a trusted local backup or generate
them using the maintenance workflows.

Complete fresh-clone data bootstrapping is not yet automated.

## Running the Pipeline

Execute all commands from the project root.

Set the following variables to existing local paths and a
completed UTC date:

```bash
REGISTRY_DIR="data/discovery/development_sensor_registries/YOUR_REGISTRY"
EXTRACTION_DATE="YYYY-MM-DD"
```

Replace the placeholders before executing the commands.

### Daily pipeline (recommended entry point)

Inspect the plan and existing run history without making API requests:

```bash
python daily_pipeline_orchestrator.py \
    --registry-dir "$REGISTRY_DIR" \
    --date "$EXTRACTION_DATE" \
    --min-coverage 75 \
    --dry-run
```

Execute the daily pipeline only after reviewing the dry run:

```bash
python daily_pipeline_orchestrator.py \
    --registry-dir "$REGISTRY_DIR" \
    --date "$EXTRACTION_DATE" \
    --min-coverage 75 \
    --execute
```

Omitting `--date` selects the previous completed UTC day. The daily
orchestrator refreshes pilot sensor metadata, runs live extraction and
processing, and validates the resulting artifacts. A validated prior
success is skipped; unresolved run or extraction history blocks execution.
Dry runs do not acquire the execution lock or create daily run manifests.

### Lower-level development commands

The following commands are useful for targeted development and debugging.
They do not provide all the daily orchestrator's locking and recovery
safeguards. Prefer the daily entry point for routine execution.

### Refresh pilot sensor metadata

```bash
python refresh_pilot_sensor_metadata.py \
    --registry-dir "$REGISTRY_DIR" \
    --execute
```

Update REGISTRY_DIR to the newly generated registry directory
reported by the refresh command.

### Validate the live pipeline

```bash
python live_pipeline_orchestrator.py \
    --registry-dir "$REGISTRY_DIR" \
    --date "$EXTRACTION_DATE" \
    --min-coverage 75 \
    --dry-run
```

### Execute the live pipeline

```bash
python live_pipeline_orchestrator.py \
    --registry-dir "$REGISTRY_DIR" \
    --date "$EXTRACTION_DATE" \
    --min-coverage 75 \
    --execute
```

Live execution makes OpenAQ API requests and creates local data
artifacts. Avoid unnecessary repeated extraction runs.

### Offline replay

The replay orchestrator processes existing extraction manifests
without requesting measurements from the OpenAQ API.

```bash
python pipeline_replay_orchestrator.py --help
```

## Execution Safety and Recovery

- Live daily runs acquire a non-blocking exclusive Linux file lock.
- Cooperating processes using the same lock path cannot run concurrently,
  even when requesting different dates.
- The operating system releases the lock when its owning process exits;
  the lock file is retained and must not be deleted to force execution.
- Failed, interrupted, running or unknown-status manifests block unsafe
  re-extraction for the requested date.
- Unlinked extraction manifests overlapping the requested UTC day and
  pollutant are treated as unresolved history.
- Successful runs are checked for expected sensor identities, coverage
  policy, artifact hashes, lineage and count reconciliation before skipping.
- Daily manifests record stage status, timestamps and errors.

Recovery is deliberately fail-closed: investigate the original manifests
and artifacts before attempting another extraction. Automatic repair,
resume and orphan raw-file discovery are not implemented. Local locking
is not a distributed lock and does not protect direct lower-level calls.

## Maintenance Commands

### Validate city coordinates

```bash
python -m maintenance.validate_city_coordinates
```

### Validate downloaded city boundaries

```bash
python -m maintenance.validate_city_boundaries
```

### Sensor discovery options

```bash
python -m maintenance.run_sensor_discovery --help
```

### Boundary investigation options

```bash
python -m maintenance.record_boundary_investigation_evidence --help
```

Maintenance utilities should be executed as Python modules
from the project root.

## Data Quality Controls

The pipeline implements checks for:

- Invalid or missing measurement values.
- Negative pollutant concentrations.
- Invalid timestamps.
- Unexpected pollutant parameters and units.
- Exact duplicate measurements.
- Conflicting measurement groups.
- Source measurement flags.
- Missing measurement intervals.
- Insufficient temporal coverage.
- Sensor metadata freshness.
- Registry integrity.
- Extraction completeness.
- Bronze, Silver and Gold count reconciliation.
- Data lineage and source integrity.

## Automated Testing

Run the complete unittest suite:

```bash
python -m unittest discover -s tests -t . -p "test_*.py" -v
```

Current verified test results:

| Metric          | Result |
| --------------- | ------ |
| Automated tests | 107    |
| Passed          | 107    |
| Failed          | 0      |
| Success rate    | 100%   |

Additional validation scripts cover duplicate classification
and raw response preservation.

### Test coverage

| Test group | Tests |
| --- | ---: |
| Daily orchestration | 20 |
| Gold processing | 12 |
| Live orchestration | 8 |
| Independent-process concurrency | 5 |
| Execution locking | 10 |
| Recovery protection | 30 |
| Offline replay | 7 |
| Metadata refresh | 7 |
| Silver processing | 8 |
| **Total** | **107** |

The suite passed in a fresh virtual environment created from committed
files, without an OpenAQ API key or existing local datasets. The standalone
validation scripts are not included in the 107 unittest count.

## Continuous Integration

Workflow: [`.github/workflows/ci.yml`](.github/workflows/ci.yml)

| Setting | Configuration |
| --- | --- |
| Triggers | Push, pull request, manual dispatch |
| Runner | Ubuntu 24.04 (standard GitHub-hosted runner) |
| Python | 3.14.4 |
| Dependencies | `requirements.txt` with pip caching |
| Permissions | Read-only repository contents |
| Timeout | 10 minutes |
| Concurrency | Cancel superseded runs in the same workflow/ref group |

CI checks environment isolation, installs dependencies, runs `pip check`,
compiles Python source and executes the complete unittest suite. No OpenAQ
credentials or AWS resources are required. The runner is pinned to Ubuntu
24.04 because the initial Ubuntu 26.04 runner could not install Python
3.14.4. The corrected workflow succeeded in 33 seconds (run #2,
commit `88424ad`). The detailed remote test count has not been separately
inspected; 107 tests were verified locally in the fresh environment.

[View workflow runs](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions)

## Development Progress

- [x] OpenAQ API integration
- [x] Multi-city location discovery
- [x] Geographic boundary validation
- [x] Spatial location matching
- [x] Sensor discovery
- [x] Sensor registry consolidation
- [x] Sensor freshness classification
- [x] Sensor unit validation
- [x] Development pilot registry
- [x] Multi-city measurement extraction
- [x] Bronze processing
- [x] Silver processing
- [x] Gold processing
- [x] Offline pipeline replay
- [x] Live pipeline orchestration
- [x] Pilot sensor metadata refresh
- [x] Automated regression tests
- [x] Project structure organization
- [x] Daily pipeline orchestration
- [x] Duplicate daily run prevention
- [x] Local execution locking
- [x] Run and extraction history recovery checks
- [x] Independent-process concurrency testing
- [x] Fresh environment regression validation
- [x] GitHub Actions CI
- [ ] AWS billing monitoring
- [ ] AWS Lambda integration
- [ ] Amazon S3 integration
- [ ] Automated daily scheduling
- [ ] Databricks integration
- [ ] PySpark transformations
- [ ] Delta Lake tables
- [ ] Analytics dashboard
- [ ] Natural-language analytics

## Known Limitations

- The current pilot uses one selected PM2.5 sensor per city.
- Geographic classifications remain provisional.
- Daily summaries currently use UTC dates.
- Generated data is stored locally as JSON.
- Validated successful daily runs are skipped, but full transactional
  idempotency and automatic recovery are not implemented.
- File locking is local to cooperating processes sharing a lock path.
- Direct lower-level execution can bypass daily safety checks.
- Offline replay can create additional output artifacts.
- Freshness and coverage thresholds are development policies, not
  production approval.
- Cloud infrastructure is not deployed.
- Automated production monitoring is not implemented.
- The project is intended for learning and development.

## Data Sources

- OpenAQ: https://openaq.org/
- OpenAQ documentation: https://docs.openaq.org/
- DataMeet-derived municipal boundary datasets.

Boundary data provenance, licensing, attribution and geographic
suitability must be reviewed before redistribution or production use.

## Security and Version Control

The repository excludes:

- Environment files and common credential file patterns.
  Ignore rules are not a guarantee against accidentally committing secrets.
- Virtual environments.
- Generated datasets.
- Python caches.
- Local logs.
- Local backup archives.

GitHub stores the source code, not a complete backup of local data.

## Author

Adarsh Mishra

GitHub: https://github.com/adarshmishra048

## Project Purpose

This project is being developed as a practical data engineering
learning project covering API ingestion, data quality, spatial
processing, pipeline orchestration, cloud computing, distributed
processing and analytics.
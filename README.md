# India Air Quality Data Engineering Pipeline

[![CI](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions/workflows/ci.yml)

A multi-city data engineering project that collects air quality
measurements from the OpenAQ API, validates and processes the data,
and generates daily PM2.5 summaries using a medallion architecture.

## Project Status

The local Python development pipeline is operational, including daily
orchestration, duplicate-run prevention, execution locking and recovery
checks. GitHub Actions CI is operational on the public repository.
The original 107-test suite passed in a fresh environment and the corrected
GitHub Actions workflow completed successfully. The expanded suite of 197
tests has passed locally, including 90 new AWS integration tests. Remote
CI verification of the expanded suite is pending.

A development-only S3 configuration, object-key builder and mock storage
adapter are implemented and locally tested. They are not connected to the
live extraction pipeline; real AWS uploads remain disabled.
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
| unittest.mock | Simulated S3 requests and failures |
| hashlib / base64 | SHA-256 payload integrity |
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

## Local S3 Integration Architecture

```mermaid
flowchart TD
    A[Local JSON file or payload] --> B[Configuration validation]
    B --> C[Partitioned S3 key builder]
    C --> D[Prepare bytes and SHA-256 checksum]
    D --> E[Dry-run summary]
    D --> F[Conditional PutObject request]
    F --> G[Local mock client]
    G --> H[Simulated response and checksum validation]
    D --> I[Real upload blocked]
```

This is a separate local development component, not an active cloud
pipeline. No boto3 dependency, AWS credentials or bucket is required.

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

## Development-only Amazon S3 Integration

### Configuration and safety

The version-controlled `config/aws.json` contains non-secret settings:

| Setting | Value |
| --- | --- |
| Environment | `development` |
| Region | `ap-south-1` |
| Bucket name | `null` (unassigned) |
| Storage class | `STANDARD` |
| Server-side encryption request | `AES256` (SSE-S3) |
| Raw prefix | `raw/openaq` |
| Metadata prefix | `metadata` |
| Overwrite allowed | `false` |
| Production enabled | `false` |
| Cloud execution enabled | `false` |

The configuration loader rejects unsupported settings and unsafe flags.
The real upload method raises `CloudExecutionDisabledError`. These local
checks do not establish AWS permissions or enforce bucket-side policies.

### Object key layout

The key builder validates dates, supported cities, PM2.5, positive sensor
and page identifiers, run identifiers and allowed key characters. Bucket
names follow the project convention `india-air-quality-raw-<unique-suffix>`.
The following paths illustrate the planned layout (identifiers are examples):

```text
raw/openaq/measurements/parameter=pm25/date=2026-12-21/city=delhi/sensor_id=12234778/run_id=20261222T073221908337Z_6a353d9f93f5/page_0001.json
raw/openaq/sensor_metadata/date=2026-12-22/city=delhi/sensor_id=12234778/run_id=20261222T073221908337Z_6a353d9f93f5/metadata.json
metadata/extraction_manifests/date=2026-12-21/run_id=20261222T073221908337Z_6a353d9f93f5/manifest.json
metadata/daily_pipeline_runs/date=2026-12-21/run_id=20261222T073221908337Z_6a353d9f93f5/manifest.json
metadata/registry_snapshots/date=2026-12-22/run_id=20261222T073221908337Z_6a353d9f93f5/sensors.json
```

Registry snapshots currently support `cities.json`, `locations.json` and
`sensors.json`. Dates use UTC conventions. Key generation is deterministic;
different pages and run IDs produce distinct keys. Compatibility with all
existing extraction artifacts must be checked before pipeline integration.

### Payload integrity and conditional writes

- `prepare_bytes` and `prepare_file` preserve input bytes while validating UTF-8 JSON.
- `prepare_json` serializes Python payloads deterministically; it does not preserve original HTTP response bytes.
- SHA-256 is calculated in hexadecimal and Base64 formats, with payload size recorded.
- Prepared uploads are revalidated before dry runs or request construction.
- Requests include `ContentType`, `ContentLength`, `StorageClass`, `ServerSideEncryption`, `ChecksumAlgorithm`, `ChecksumSHA256` and `IfNoneMatch: *`.
- Conditional creation is intended to prevent overwriting existing objects; simulated HTTP 412 responses raise `S3ObjectAlreadyExistsError`.
- Simulated HTTP 409 conflicts, permission failures, network failures and invalid responses are rejected without automatic retry.
- Simulated success requires HTTP 200 and a matching returned checksum.

These tests verify local request construction and response handling, not
actual S3 behavior. Conditional creation does not prevent deletion or
modification by other clients. Trusted local mocks must not wrap real AWS
clients. Bucket-side security, concurrency and checksum enforcement remain
unverified.

### Run local AWS demonstrations

From the project root:

```bash
python -m aws_integration.s3_config
python -m aws_integration.s3_keys
python -m aws_integration.s3_storage
```

The demonstrations require no AWS credentials and create no cloud resources.
The storage demonstration performs one simulated request. No actual AWS
upload is performed.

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
├── aws_integration/
│   ├── __init__.py
│   ├── s3_config.py
│   ├── s3_keys.py
│   └── s3_storage.py
├── config/
│   ├── aws.json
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
│   ├── test_s3_config.py
│   ├── test_s3_keys.py
│   ├── test_s3_storage.py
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
| Automated tests | 197    |
| Passed          | 197    |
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
| AWS configuration | 24 |
| S3 object keys | 30 |
| S3 storage adapter | 36 |
| **Total** | **197** |

The original 107 tests passed in a fresh virtual environment created from
committed files, without an OpenAQ API key or existing local datasets.
The expanded 197-test suite passed locally on December 23, 2026 (0.332 seconds
in the reported run). Fresh-clone and remote CI verification of the expanded
suite are pending. Standalone validation scripts are not included in the count.

Run the AWS-specific tests independently:

```bash
python -m unittest tests.test_s3_config tests.test_s3_keys tests.test_s3_storage -v
```

The 90 AWS-specific tests cover configuration safety, deterministic key
construction, payload integrity, conditional request parameters, simulated
failures and blocked real uploads.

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
compiles Python source (including `aws_integration/`) and executes the
complete unittest suite. No OpenAQ
credentials or AWS resources are required. The runner is pinned to Ubuntu
24.04 because the initial Ubuntu 26.04 runner could not install Python
3.14.4. The corrected workflow succeeded in 33 seconds (run #2,
commit `88424ad`). The detailed remote test count has not been separately
inspected; 107 tests were verified locally in the fresh environment.
The updated workflow is expected to discover all 197 tests automatically;
its remote execution is pending.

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
- [x] Local AWS development configuration and validation
- [x] S3 partitioned object key builder
- [x] Local S3 storage adapter and mock tests
- [ ] Expanded GitHub Actions CI verification
- [ ] AWS billing monitoring
- [ ] AWS Lambda integration
- [ ] Actual Amazon S3 deployment and live extraction integration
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
- Cloud infrastructure is not deployed; AWS account and billing safety checks remain unresolved.
- S3 storage is mock-only and not connected to the live extractor.
- Bucket policies, public access blocking, real checksum verification and conditional writes have not been tested in AWS.
- Expanded remote CI verification remains pending.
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

## Cloud Deployment Readiness

Deployment remains on hold until account access and billing monitoring
are resolved. The intended approach is to verify free-plan eligibility,
service limits, budget notifications and billing alarms before creating
resources. Budgets and alarms are notifications, not guaranteed spending caps.

Before enabling cloud execution, verify the actual bucket configuration,
public access blocking, least-privilege permissions, encryption, conditional
writes, checksum handling, and compatibility with existing extraction
manifests. Lambda packaging, scheduling and Databricks integration remain
future work. No paid-plan upgrade is assumed.

## Author

Adarsh Mishra

GitHub: https://github.com/adarshmishra048

## Project Purpose

This project is being developed as a practical data engineering
learning project covering API ingestion, data quality, spatial
processing, pipeline orchestration, cloud computing, distributed
processing and analytics.

# India Air Quality Data Engineering Pipeline

[![CI](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adarshmishra048/india-air-quality-pipeline_10_city/actions/workflows/ci.yml)

A multi-city data engineering project that collects air quality
measurements from the OpenAQ API, validates and processes the data,
and generates daily PM2.5 summaries using a medallion architecture.

## Project Status

As of December 26, 2026, the local Python pipeline supports daily orchestration, locking, recovery checks and Bronze/Silver/Gold processing. The latest local regression suite passed **2,449 tests and 383 subtests** in 2.99 seconds. Dependency and compilation checks passed; remote CI for this revision is pending.

Supabase Storage is the current development cloud provider while AWS account and billing issues remain unresolved. Five live synthetic S3 compatibility scenarios passed, both automatic Telegram notifications were delivered, and the local JSON report was saved. Normal cloud reads, writes and production ingestion remain disabled. Real OpenAQ-to-Supabase ingestion, quota monitoring, scheduling, Databricks and the dashboard are pending.

The sensor registry remains development-only; this project is not approved for production use.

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

| Technology        | Purpose                                                     |
| ----------------- | ----------------------------------------------------------- |
| Python            | Pipeline development                                        |
| OpenAQ API v3     | Air quality data source                                     |
| Requests          | HTTP communication                                          |
| Shapely           | Spatial analysis                                            |
| PyProj            | Coordinate transformations                                  |
| JSON              | Local data storage                                          |
| pytest / unittest | Automated testing                                           |
| unittest.mock     | Simulated HTTP, Lambda and S3 dependencies and failures     |
| hashlib / base64  | SHA-256 payload integrity                                   |
| Git               | Version control                                             |
| GitHub            | Source code repository                                      |
| GitHub Actions    | Continuous integration                                      |
| Linux `fcntl`     | Local execution locking                                     |
| Supabase Storage  | Development cloud object storage (synthetic tests verified) |
| boto3             | S3-compatible SDK                                           |
| gzip              | Compressed payloads                                         |
| Telegram Bot API  | Development notifications                                   |

### Planned Technologies

- Scheduled ingestion and cumulative quota monitoring
- AWS Lambda, EventBridge, S3 and billing alarms (deferred alternative)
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

This diagram describes the legacy AWS mock component, not the Supabase compatibility harness. No AWS credentials or bucket are required for the mock demonstration.

## Planned Cloud Architecture

```mermaid
flowchart TD
    A[Daily scheduler - planned] --> B[Python ingestion - cloud wiring pending]
    C[OpenAQ API] --> B
    B --> D[Supabase Storage]
    D --> E[Databricks PySpark]
    E --> F[Bronze Delta tables]
    F --> G[Silver Delta tables]
    G --> H[Gold Delta tables]
    H --> I[Analytics dashboard]
    I --> J[Natural language queries]
    B -. Planned monitoring .-> K[Telegram]
```

Only synthetic cloud compatibility and its Telegram notifications are verified so far. The diagram is a target architecture, not a deployed pipeline. AWS is retained as a deferred alternative.

## Supabase Storage Integration

The `supabase_integration/` package provides configuration validation, object-key validation, compression and a guarded S3 storage adapter. The separate `scripts/integration/` harness tests synthetic objects under `metadata/compatibility_tests/`.

| Setting                                          | Value                                  |
| ------------------------------------------------ | -------------------------------------- |
| Region                                           | `ap-northeast-1`                       |
| Bucket                                           | `air-quality-raw`                      |
| Public access                                    | Disabled in dashboard                  |
| Bucket file limit                                | 10 MB                                  |
| Allowed MIME types                               | `application/json`, `application/gzip` |
| Production, normal cloud reads/writes, overwrite | Disabled in application configuration  |

Credentials are supplied through environment variables or GitHub Secrets, never committed. The compatibility harness requires both an explicit command-line flag and `SUPABASE_COMPATIBILITY_TESTS_ENABLED=true`. Telegram delivery additionally requires `SUPABASE_COMPATIBILITY_TELEGRAM_ENABLED=true`. Default execution is local validation only:

```bash
python -m scripts.integration.verify_supabase_s3_compatibility
```

### Live compatibility milestone — December 26, 2026

| Scenario          | Result |
| ----------------- | ------ |
| Metadata          | Passed |
| SHA-256 checksum  | Passed |
| Conditional write | Passed |
| Compression       | Passed |
| Combined          | Passed |

| Application budget       | Reserved/attempted |   Limit |
| ------------------------ | -----------------: | ------: |
| Unique objects           |                  5 |       5 |
| Upload attempts          |                  6 |      10 |
| Read attempts            |                 10 |      20 |
| Total operation attempts |                 16 |      30 |
| Upload bytes             |                282 | 100,000 |
| Download bytes           |             50,005 | 200,000 |

Maximum synthetic object size is 10,000 bytes. Deletion is prohibited and automatic SDK retries are disabled. Both STARTED and SUCCESS Telegram messages were delivered. The JSON report was saved under `data/metadata/supabase_compatibility_reports/` (ignored by Git). The subsequent default invocation confirmed cloud authorization was disabled.

These counters are application reservations, not provider billing measurements. The test does not establish universal checksum rejection, distributed immutability or a provider-enforced spending cap. No additional live run is required for this milestone. Dashboard inventory review and remote CI for this revision remain pending.

## Development-only Amazon S3 Integration

### Configuration and safety

The version-controlled `config/aws.json` contains non-secret settings:

| Setting                        | Value               |
| ------------------------------ | ------------------- |
| Environment                    | `development`       |
| Region                         | `ap-south-1`        |
| Bucket name                    | `null` (unassigned) |
| Storage class                  | `STANDARD`          |
| Server-side encryption request | `AES256` (SSE-S3)   |
| Raw prefix                     | `raw/openaq`        |
| Metadata prefix                | `metadata`          |
| Overwrite allowed              | `false`             |
| Production enabled             | `false`             |
| Cloud execution enabled        | `false`             |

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

## Development-only Lambda Integration

### Local simulation architecture

```mermaid
flowchart TD
    A[Scheduled or manual sample event] --> B[Handler validation and execution plan]
    B --> C[Execution identity and budget]
    D[Development registry] --> E[Registry and freshness validation]
    E --> F[Mock ingestion engine]
    G[Injected HTTP session] --> F
    F --> H[Injected raw storage callback]
    F --> I[In-memory extraction manifest]
    C -. Planned connection .-> F
    H -. Planned integration .-> J[S3 storage adapter]
```

The handler currently validates and plans execution only. Registry loading
and measurement ingestion are separately callable components. Lambda is
intended for raw ingestion, not Bronze/Silver/Gold transformations.

### Configuration and safety

Non-secret settings in `config/lambda.json`:

| Setting                          | Value                                       |
| -------------------------------- | ------------------------------------------- |
| Environment                      | `development`                               |
| Function name                    | `india-air-quality-ingestion`               |
| Proposed runtime                 | `python3.14`                                |
| Architecture                     | `x86_64`                                    |
| Region                           | `ap-south-1`                                |
| Memory                           | 256 MB                                      |
| Timeout                          | 300 seconds                                 |
| Ephemeral storage                | 512 MB                                      |
| Planned schedule                 | `cron(0 2 * * ? *)` (02:00 UTC / 07:30 IST) |
| Schedule enabled                 | `false`                                     |
| Parameter                        | `pm25`                                      |
| Page limit                       | 100                                         |
| Maximum sensors                  | 10                                          |
| Date policy                      | `previous_completed_utc_day`                |
| Minimum remaining execution time | 90000 ms                                    |
| Production enabled               | `false`                                     |
| Cloud execution enabled          | `false`                                     |
| Live API requests enabled        | `false`                                     |
| Execution coordination required  | `true`                                      |

Configuration validation rejects unexpected fields, incorrect types and
unsafe settings. Runtime availability and resource sizing are not yet
verified in AWS.

### Event contracts

Scheduled simulation (`events/scheduled_event.json`):

```json
{
  "event_version": "1.0",
  "trigger": "scheduled",
  "source": "aws.scheduler",
  "scheduled_time": "2026-12-24T02:00:00Z",
  "parameter": "pm25",
  "execution_mode": "simulation"
}
```

Manual simulation (`events/manual_event.json`):

```json
{
  "event_version": "1.0",
  "trigger": "manual",
  "source": "developer",
  "extraction_date": "2026-12-21",
  "parameter": "pm25",
  "execution_mode": "simulation"
}
```

Scheduled events select the previous completed UTC day relative to the
scheduled timestamp, preserving the extraction window across retries.
Manual events require an explicit completed UTC date. Current and future
extraction dates are rejected. Source labels are not authentication.
The sample events are local fixtures, not deployed scheduler definitions.

### Execution identity and deadline protection

- Logical execution key: `openaq:development:pm25:2026-12-23` (example).
- Each attempt receives a distinct timestamp-and-UUID-derived run ID.
- The Lambda context provides remaining execution time.
- Execution guards check the budget before requests and retry waits.
- A 90-second minimum reserve is used by the current development configuration.
- Insufficient remaining time stops extraction; subsequent sensors are not processed.

Logical identity does not implement distributed deduplication. Coordination
is required by configuration but has not been implemented. Deadline checks
are cooperative and do not guarantee completion of in-flight operations.

### Registry and measurement ingestion

The Lambda registry wrapper requires a validated development pilot registry,
all ten expected cities, one eligible PM2.5 sensor per city, standard units
(`µg/m³`) and recent metadata. Production-enabled sensors and locations
are rejected. Historical fixtures may use their recorded freshness reference
time for offline simulation only; live execution requires current freshness.

`fetch_sensor_measurements()` accepts optional keyword-only dependencies:

- `session_factory`: injected HTTP session factory.
- `raw_storage_callback`: receives the response, sensor ID and page number;
  returns a nonempty string identifying the archived response.
- `execution_guard`: raises when the remaining execution budget is insufficient.

Default local extraction retains its original session and raw-file behavior.
The Lambda ingestion engine requires trusted local mocks for HTTP and storage.
Mocks are not a security sandbox and must not wrap live clients.

The engine stops on extraction failure or interruption, preserves available
partial extraction metadata and marks remaining sensors `not_processed`.
A successful empty response is recorded as `no_data` and does not stop the run.

### Extraction manifests

`build_extraction_manifest(records, run_id=...)` constructs a JSON-serializable
manifest without writing files. It preserves an explicit run ID, copies input
records and reconciles sensor statuses, measurement counts and retrieved pages.
Unknown request counts remain unknown rather than being reported as zero.

`save_extraction_manifest()` retains local persistence and exclusive file
creation. Overwrite protection is not crash-atomic persistence. The existing
`raw_file_paths` field is retained; cloud object references will require
compatibility work with local downstream readers.

### Run local Lambda demonstrations

```bash
python -m aws_integration.lambda_config
python -m aws_integration.lambda_event --event events/scheduled_event.json
python -m aws_integration.lambda_handler --event events/manual_event.json
```

The handler demonstration returns a validated simulation plan, not an actual
extraction. No AWS credentials, OpenAQ API key or cloud resources are needed.

A separate local ten-city ingestion simulation using synthetic responses
completed with 10 successful sensors, 20 measurements, 10 retrieved pages,
10 simulated HTTP requests and 10 mock storage objects. These are test data,
not observed air quality measurements or actual S3 objects.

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
│       ├── ci.yml
│       ├── supabase-verification.yml
│       └── telegram-verification.yml
├── aws_integration/
│   ├── __init__.py
│   ├── lambda_config.py
│   ├── lambda_event.py
│   ├── lambda_handler.py
│   ├── lambda_ingestion.py
│   ├── lambda_registry.py
│   ├── s3_config.py
│   ├── s3_keys.py
│   └── s3_storage.py
├── supabase_integration/
│   ├── __init__.py
│   ├── compression.py
│   ├── s3_config.py
│   ├── s3_keys.py
│   └── s3_storage.py
├── scripts/integration/
│   ├── compatibility_notifications.py
│   ├── compatibility_reports.py
│   ├── compatibility_runner.py
│   ├── compatibility_scenarios.py
│   └── verify_supabase_s3_compatibility.py
├── config/
│   ├── aws.json
│   ├── cities.json
│   ├── city_coordinates.json
│   ├── lambda.json
│   ├── locations.json
│   └── sensors.json
├── events/
│   ├── manual_event.json
│   └── scheduled_event.json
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
│   ├── test_extraction_manifest.py
│   ├── test_gold_batch_processing.py
│   ├── test_lambda_config.py
│   ├── test_lambda_event.py
│   ├── test_lambda_handler.py
│   ├── test_lambda_ingestion.py
│   ├── test_lambda_registry.py
│   ├── test_openaq_injection.py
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
│   ├── test_silver_batch_processing.py
│   ├── test_telegram_notifier.py
│   ├── test_compatibility_entrypoint.py
│   ├── test_compatibility_notifications.py
│   ├── test_compatibility_runner.py
│   ├── test_compatibility_scenarios.py
│   ├── test_supabase_compression.py
│   ├── test_supabase_s3_compatibility.py
│   ├── test_supabase_s3_config.py
│   ├── test_supabase_s3_keys.py
│   └── test_supabase_s3_storage.py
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
├── telegram_notifier.py
├── requirements-dev.txt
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

Install development dependencies and run the complete suite from the project root:

```bash
python -m pip install -r requirements-dev.txt
python -m pytest tests/ -q --strict-config --strict-markers
```

| Latest local result (December 26, 2026) |        Value |
| --------------------------------------- | -----------: |
| Tests passed                            |        2,449 |
| Subtests passed (reported separately)   |          383 |
| Failures                                |            0 |
| Runtime                                 | 2.99 seconds |

`pip check` and project-wide Python compilation also passed. The suite covers local processing, orchestration, AWS mocks, Supabase configuration, keys, compression, storage, compatibility scenarios, runner, entry point and Telegram notifications. Mock tests are distinct from the five successful live compatibility scenarios. Remote CI for this revision is pending.

## Continuous Integration

| Workflow                    | Trigger                    | Purpose                                                                         |
| --------------------------- | -------------------------- | ------------------------------------------------------------------------------- |
| `ci.yml`                    | Push, pull request, manual | Dependency checks, environment isolation, compilation and full pytest suite     |
| `supabase-verification.yml` | Manual only                | Read-only connectivity and integrity check against an existing synthetic object |
| `telegram-verification.yml` | Manual only                | Telegram unit tests and live notification verification                          |

Normal CI uses Ubuntu 24.04, Python 3.14.4, read-only repository permissions and development requirements. Live compatibility writes are not part of routine CI. Manual verification workflows use GitHub Secrets. Remote verification of the current revision is pending.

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
- [x] Remote CI verification of 197-test S3 milestone
- [x] Lambda configuration and event validation
- [x] Lambda handler simulation planning
- [x] Injectable OpenAQ HTTP and raw storage dependencies
- [x] Cooperative extraction deadline protection
- [x] In-memory extraction manifest construction
- [x] Lambda development registry and mock ingestion engine
- [x] Complete 423-test local regression suite
- [x] Supabase configuration, compression and guarded storage adapter
- [x] Five live synthetic Supabase compatibility scenarios
- [x] Automatic compatibility Telegram notifications and local report
- [x] Local regression: 2,449 tests and 383 subtests
- [ ] Remote CI verification of current revision
- [ ] Real OpenAQ-to-Supabase ingestion
- [ ] Cumulative quota monitoring and automatic protection
- [ ] AWS billing monitoring
- [ ] Lambda–S3 adapter integration
- [ ] Handler integration, structured logging and full mocked execution
- [ ] Distributed execution coordination
- [ ] Actual AWS Lambda deployment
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
- Supabase synthetic storage is deployed; AWS account and billing safety checks remain unresolved.
- AWS S3 remains mock-only; Supabase storage is not connected to the live extractor.
- Bucket policies, public access blocking, real checksum verification and conditional writes have not been tested in AWS.
- Remote CI verification of the current revision remains pending.
- Lambda ingestion is simulation-only; the handler does not invoke it yet.
- Sensor metadata refresh and registry packaging for Lambda remain pending.
- Cooperative deadline checks do not bound every in-flight operation.
- Distributed execution coordination and durable cloud recovery are not implemented.
- Local extraction manifest writes are not crash-atomic.
- Cloud object references are not yet supported by local downstream readers.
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

Supabase Free Plan is the current development path. The preflight dashboard showed usage below quota and indicated that overages are not currently billed; restrictions may apply if quotas are exceeded. Usage reporting can lag. Cumulative quota protection and daily usage reports are not implemented.

Before enabling real ingestion, verify least-privilege access, bounded resource usage, raw-byte preservation, manifest compatibility, recovery and idempotency. Complete a controlled real-data pilot before enabling scheduling. Databricks and dashboard integration remain future work. AWS deployment remains deferred. No paid-plan upgrade is assumed.

## Author

Adarsh Mishra

GitHub: https://github.com/adarshmishra048

## Project Purpose

This project is being developed as a practical data engineering
learning project covering API ingestion, data quality, spatial
processing, pipeline orchestration, cloud computing, distributed
processing and analytics.

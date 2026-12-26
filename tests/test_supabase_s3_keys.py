"""Unit tests for Supabase S3 object key generation."""

import pytest

from supabase_integration.s3_keys import (
    SupabaseKeyError,
    SUPPORTED_CITIES,
    SUPPORTED_PARAMETERS,
    SUPPORTED_REGISTRY_FILES,
    MAX_KEY_LENGTH_BYTES,
    validate_date,
    validate_city,
    validate_parameter,
    validate_sensor_id,
    validate_page_number,
    validate_run_id,
    validate_registry_filename,
    validate_object_key,
    generate_run_id,
    build_measurement_key,
    build_sensor_metadata_key,
    build_extraction_manifest_key,
    build_daily_pipeline_run_key,
    build_registry_snapshot_key,
)

TEST_DATE = "2026-12-15"
TEST_RUN_ID = "20261226T142305458851Z_4a617f0260dd"


@pytest.fixture
def measurement_args():
    return {
        "parameter": "pm25",
        "measurement_date": TEST_DATE,
        "city": "delhi",
        "sensor_id": 12234778,
        "run_id": TEST_RUN_ID,
        "page_number": 1,
    }


# ============================================================
# SUPPORTED CONFIGURATION
# ============================================================


def test_supported_cities():
    assert SUPPORTED_CITIES == frozenset(
        {
            "delhi",
            "mumbai",
            "kolkata",
            "chennai",
            "bengaluru",
            "hyderabad",
            "lucknow",
            "jaipur",
            "pune",
            "ahmedabad",
        }
    )


def test_supported_parameters():
    assert SUPPORTED_PARAMETERS == frozenset(
        {
            "pm25",
        }
    )


def test_supported_registry_files():
    assert SUPPORTED_REGISTRY_FILES == frozenset(
        {
            "cities.json",
            "locations.json",
            "sensors.json",
        }
    )


def test_maximum_key_length():
    assert MAX_KEY_LENGTH_BYTES == 1024


# ============================================================
# DATE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "value",
    [
        "2026-12-15",
        "2024-02-29",
        "2000-02-29",
        "2026-01-01",
        "2026-12-31",
    ],
)
def test_valid_dates(value):
    assert validate_date(value) == value


@pytest.mark.parametrize(
    "value",
    [
        None,
        123,
        True,
        [],
        {},
        "",
        "2026-2-01",
        "2026-02-1",
        "15-12-2026",
        "2026/12/15",
        "2026-13-01",
        "2026-00-01",
        "2026-02-29",
        "1900-02-29",
        "2026-04-31",
        "2026-12-00",
        "2026-12-32",
        "0000-01-01",
        "2026-12-15T00:00:00Z",
        " 2026-12-15",
        "2026-12-15 ",
        "../2026-12-15",
    ],
)
def test_invalid_dates(value):
    with pytest.raises(SupabaseKeyError):
        validate_date(value)


# ============================================================
# CITY VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "city",
    sorted(SUPPORTED_CITIES),
)
def test_valid_cities(city):
    assert validate_city(city) == city


@pytest.mark.parametrize(
    "city",
    [
        None,
        123,
        True,
        [],
        {},
        "",
        "Delhi",
        "DELHI",
        "new-delhi",
        "bangalore",
        "sultanpur",
        " delhi",
        "delhi ",
        "../delhi",
        "delhi/mumbai",
    ],
)
def test_invalid_cities(city):
    with pytest.raises(SupabaseKeyError):
        validate_city(city)


# ============================================================
# PARAMETER VALIDATION
# ============================================================


def test_valid_parameter():
    assert validate_parameter("pm25") == "pm25"


@pytest.mark.parametrize(
    "parameter",
    [
        None,
        123,
        True,
        [],
        {},
        "",
        "PM25",
        "pm2.5",
        "pm10",
        "no2",
        "o3",
        " pm25",
        "pm25 ",
        "../pm25",
    ],
)
def test_invalid_parameters(parameter):
    with pytest.raises(SupabaseKeyError):
        validate_parameter(parameter)


# ============================================================
# SENSOR AND PAGE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "value",
    [1, 100, 12234778],
)
def test_valid_sensor_ids(value):
    assert validate_sensor_id(value) == value


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        0,
        -1,
        1.5,
        "1",
        [],
        {},
    ],
)
def test_invalid_sensor_ids(value):
    with pytest.raises(SupabaseKeyError):
        validate_sensor_id(value)


@pytest.mark.parametrize(
    "value",
    [1, 10, 100, 9999, 10000],
)
def test_valid_page_numbers(value):
    assert validate_page_number(value) == value


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        0,
        -1,
        1.5,
        "1",
        [],
        {},
    ],
)
def test_invalid_page_numbers(value):
    with pytest.raises(SupabaseKeyError):
        validate_page_number(value)


# ============================================================
# RUN ID VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "run_id",
    [
        TEST_RUN_ID,
        "20240229T000000000000Z_abcdef123456",
        "20261231T235959999999Z_000000000000",
    ],
)
def test_valid_run_ids(run_id):
    assert validate_run_id(run_id) == run_id


@pytest.mark.parametrize(
    "run_id",
    [
        None,
        123,
        True,
        [],
        {},
        "",
        "invalid-run-id",
        "20261226T142305458851Z",
        "20261226T142305458851Z_abcdef",
        "20261226T142305458851Z_abcdef1234567",
        "20261226T142305458851Z_ABCDEF123456",
        "20261226T142305458851Z_ghijkl123456",
        "20261326T142305458851Z_abcdef123456",
        "20260229T142305458851Z_abcdef123456",
        "20261226T242305458851Z_abcdef123456",
        "20261226T146005458851Z_abcdef123456",
        "20261226T142360458851Z_abcdef123456",
        "20261226T14230545885Z_abcdef123456",
        "20261226T142305458851z_abcdef123456",
        "20261226T142305458851Z-abcdef123456",
        f" {TEST_RUN_ID}",
        f"{TEST_RUN_ID} ",
        f"../{TEST_RUN_ID}",
    ],
)
def test_invalid_run_ids(run_id):
    with pytest.raises(SupabaseKeyError):
        validate_run_id(run_id)


def test_generate_run_id():
    run_id = generate_run_id()

    assert isinstance(run_id, str)
    assert validate_run_id(run_id) == run_id


def test_generated_run_id_sample_uniqueness():
    run_ids = {generate_run_id() for _ in range(100)}

    assert len(run_ids) == 100


# ============================================================
# REGISTRY FILENAME VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "filename",
    sorted(SUPPORTED_REGISTRY_FILES),
)
def test_valid_registry_filenames(filename):
    assert validate_registry_filename(filename) == filename


@pytest.mark.parametrize(
    "filename",
    [
        None,
        123,
        True,
        [],
        {},
        "",
        "config.json",
        "secrets.json",
        "cities.csv",
        "Cities.json",
        "../cities.json",
        "/cities.json",
        "cities.json.gz",
        "cities.json ",
        "folder/cities.json",
    ],
)
def test_invalid_registry_filenames(filename):
    with pytest.raises(SupabaseKeyError):
        validate_registry_filename(filename)


# ============================================================
# GENERIC OBJECT KEY VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "key",
    [
        "raw/openaq/file.json.gz",
        "metadata/manifest.json",
        "date=2026-12-15/city=delhi/file.json",
        "folder_1/file-01.json",
        "a",
    ],
)
def test_valid_object_keys(key):
    assert validate_object_key(key) == key


@pytest.mark.parametrize(
    "key",
    [
        None,
        123,
        True,
        [],
        {},
        "",
        "/raw/file.json",
        "raw/file.json/",
        "raw//file.json",
        "raw/../file.json",
        "raw/./file.json",
        ".",
        "..",
        "raw\\file.json",
        "raw/file name.json",
        "raw/file\nname.json",
        "raw/file\tname.json",
        "raw/file\x00name.json",
        "raw/file.json?x=1",
        "raw/file.json#fragment",
        "raw/%2e%2e/file.json",
        "raw/दिल्ली/file.json",
        "https://example.com/file.json",
    ],
)
def test_invalid_object_keys(key):
    with pytest.raises(SupabaseKeyError):
        validate_object_key(key)


def test_exact_key_length_limit():
    key = "a" * 1024

    assert validate_object_key(key) == key


def test_key_length_exceeds_limit():
    key = "a" * 1025

    with pytest.raises(
        SupabaseKeyError,
        match="maximum byte length",
    ):
        validate_object_key(key)


# ============================================================
# MEASUREMENT KEY GENERATION
# ============================================================


def test_measurement_key(measurement_args):
    key = build_measurement_key(**measurement_args)

    expected = (
        "raw/openaq/measurements/"
        "parameter=pm25/"
        "date=2026-12-15/"
        "city=delhi/"
        "sensor_id=12234778/"
        f"run_id={TEST_RUN_ID}/"
        "page_0001.json.gz"
    )

    assert key == expected


def test_deterministic_measurement_key(measurement_args):
    first = build_measurement_key(**measurement_args)
    second = build_measurement_key(**measurement_args)

    assert first == second


@pytest.mark.parametrize(
    "page_number, filename",
    [
        (1, "page_0001.json.gz"),
        (9, "page_0009.json.gz"),
        (10, "page_0010.json.gz"),
        (100, "page_0100.json.gz"),
        (9999, "page_9999.json.gz"),
        (10000, "page_10000.json.gz"),
    ],
)
def test_page_number_formatting(
    measurement_args,
    page_number,
    filename,
):
    measurement_args["page_number"] = page_number

    key = build_measurement_key(**measurement_args)

    assert key.endswith(f"/{filename}")


@pytest.mark.parametrize(
    "city",
    sorted(SUPPORTED_CITIES),
)
def test_measurement_key_for_all_cities(
    measurement_args,
    city,
):
    measurement_args["city"] = city

    key = build_measurement_key(**measurement_args)

    assert f"/city={city}/" in key


@pytest.mark.parametrize(
    "attribute, value",
    [
        ("measurement_date", "2026-12-16"),
        ("city", "mumbai"),
        ("sensor_id", 12234779),
        ("page_number", 2),
        (
            "run_id",
            "20261226T142305458851Z_abcdef123456",
        ),
    ],
)
def test_distinct_measurement_keys(
    measurement_args,
    attribute,
    value,
):
    original = build_measurement_key(**measurement_args)

    measurement_args[attribute] = value

    modified = build_measurement_key(**measurement_args)

    assert original != modified


@pytest.mark.parametrize(
    "attribute, value",
    [
        ("parameter", "pm10"),
        ("measurement_date", "2026-02-30"),
        ("city", "../delhi"),
        ("sensor_id", True),
        ("sensor_id", 0),
        ("page_number", False),
        ("page_number", -1),
        ("run_id", "invalid"),
    ],
)
def test_invalid_measurement_arguments(
    measurement_args,
    attribute,
    value,
):
    measurement_args[attribute] = value

    with pytest.raises(SupabaseKeyError):
        build_measurement_key(**measurement_args)


# ============================================================
# SENSOR METADATA KEYS
# ============================================================


def test_sensor_metadata_key():
    key = build_sensor_metadata_key(
        snapshot_date=TEST_DATE,
        city="delhi",
        sensor_id=12234778,
        run_id=TEST_RUN_ID,
    )

    assert key == (
        "raw/openaq/sensor_metadata/"
        f"date={TEST_DATE}/"
        "city=delhi/"
        "sensor_id=12234778/"
        f"run_id={TEST_RUN_ID}/"
        "metadata.json"
    )


@pytest.mark.parametrize(
    "attribute, value",
    [
        ("snapshot_date", "invalid"),
        ("city", "unknown"),
        ("sensor_id", 0),
        ("run_id", "invalid"),
    ],
)
def test_invalid_sensor_metadata_arguments(
    attribute,
    value,
):
    arguments = {
        "snapshot_date": TEST_DATE,
        "city": "delhi",
        "sensor_id": 12234778,
        "run_id": TEST_RUN_ID,
    }

    arguments[attribute] = value

    with pytest.raises(SupabaseKeyError):
        build_sensor_metadata_key(**arguments)


# ============================================================
# EXTRACTION MANIFEST KEYS
# ============================================================


def test_extraction_manifest_key():
    key = build_extraction_manifest_key(
        extraction_date=TEST_DATE,
        run_id=TEST_RUN_ID,
    )

    assert key == (
        "metadata/extraction_manifests/"
        f"date={TEST_DATE}/"
        f"run_id={TEST_RUN_ID}/"
        "manifest.json"
    )


@pytest.mark.parametrize(
    "attribute, value",
    [
        ("extraction_date", "invalid"),
        ("run_id", "invalid"),
    ],
)
def test_invalid_extraction_manifest_arguments(
    attribute,
    value,
):
    arguments = {
        "extraction_date": TEST_DATE,
        "run_id": TEST_RUN_ID,
    }

    arguments[attribute] = value

    with pytest.raises(SupabaseKeyError):
        build_extraction_manifest_key(**arguments)


# ============================================================
# DAILY PIPELINE RUN KEYS
# ============================================================


def test_daily_pipeline_run_key():
    key = build_daily_pipeline_run_key(
        pipeline_date=TEST_DATE,
        run_id=TEST_RUN_ID,
    )

    assert key == (
        "metadata/daily_pipeline_runs/"
        f"date={TEST_DATE}/"
        f"run_id={TEST_RUN_ID}/"
        "manifest.json"
    )


@pytest.mark.parametrize(
    "attribute, value",
    [
        ("pipeline_date", "invalid"),
        ("run_id", "invalid"),
    ],
)
def test_invalid_daily_pipeline_arguments(
    attribute,
    value,
):
    arguments = {
        "pipeline_date": TEST_DATE,
        "run_id": TEST_RUN_ID,
    }

    arguments[attribute] = value

    with pytest.raises(SupabaseKeyError):
        build_daily_pipeline_run_key(**arguments)


# ============================================================
# REGISTRY SNAPSHOT KEYS
# ============================================================


@pytest.mark.parametrize(
    "filename",
    sorted(SUPPORTED_REGISTRY_FILES),
)
def test_registry_snapshot_key(filename):
    key = build_registry_snapshot_key(
        snapshot_date=TEST_DATE,
        run_id=TEST_RUN_ID,
        filename=filename,
    )

    assert key == (
        "metadata/registry_snapshots/"
        f"date={TEST_DATE}/"
        f"run_id={TEST_RUN_ID}/"
        f"{filename}"
    )


@pytest.mark.parametrize(
    "attribute, value",
    [
        ("snapshot_date", "invalid"),
        ("run_id", "invalid"),
        ("filename", "../cities.json"),
        ("filename", "secrets.json"),
    ],
)
def test_invalid_registry_snapshot_arguments(
    attribute,
    value,
):
    arguments = {
        "snapshot_date": TEST_DATE,
        "run_id": TEST_RUN_ID,
        "filename": "cities.json",
    }

    arguments[attribute] = value

    with pytest.raises(SupabaseKeyError):
        build_registry_snapshot_key(**arguments)


# ============================================================
# CROSS-NAMESPACE VALIDATION
# ============================================================


def test_all_object_namespaces_are_distinct(
    measurement_args,
):
    keys = [
        build_measurement_key(**measurement_args),
        build_sensor_metadata_key(
            snapshot_date=TEST_DATE,
            city="delhi",
            sensor_id=12234778,
            run_id=TEST_RUN_ID,
        ),
        build_extraction_manifest_key(
            extraction_date=TEST_DATE,
            run_id=TEST_RUN_ID,
        ),
        build_daily_pipeline_run_key(
            pipeline_date=TEST_DATE,
            run_id=TEST_RUN_ID,
        ),
        build_registry_snapshot_key(
            snapshot_date=TEST_DATE,
            run_id=TEST_RUN_ID,
            filename="cities.json",
        ),
    ]

    assert len(set(keys)) == len(keys)

    assert keys[0].endswith(".json.gz")

    for key in keys[1:]:
        assert key.endswith(".json")


def test_all_city_measurement_keys_are_distinct(
    measurement_args,
):
    keys = {
        build_measurement_key(**{**measurement_args, "city": city})
        for city in SUPPORTED_CITIES
    }

    assert len(keys) == 10


def test_all_registry_snapshot_keys_are_distinct():
    keys = {
        build_registry_snapshot_key(
            snapshot_date=TEST_DATE,
            run_id=TEST_RUN_ID,
            filename=filename,
        )
        for filename in SUPPORTED_REGISTRY_FILES
    }

    assert len(keys) == 3


def test_measurement_arguments_are_keyword_only():
    with pytest.raises(TypeError):
        build_measurement_key(
            "pm25",
            TEST_DATE,
            "delhi",
            12234778,
            TEST_RUN_ID,
            1,
        )

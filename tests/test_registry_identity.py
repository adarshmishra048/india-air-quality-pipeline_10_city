"""Offline registry checks, using the planner's valid synthetic fixture."""

import json
import pytest
from supabase_integration import registry_identity as r
from supabase_integration import daily_ingestion as d
from tests.test_daily_ingestion import (
    build_batch,
    mutate,
    prepare,
    refresh_extraction_hash,
)


@pytest.fixture
def batch(tmp_path):
    return build_batch(tmp_path)


@pytest.fixture
def documents(batch):
    path = batch[0] / "data/discovery/refreshed_pilot_registries/test"
    return {p.name: json.loads(p.read_text()) for p in path.glob("*.json")}


def test_valid_inventory(documents):
    assert r.validate_registry(documents) == {
        city: (100 + i, 200 + i) for i, city in enumerate(sorted(r.CITIES), 1)
    }


@pytest.mark.parametrize(
    "file,field,value,message",
    [
        ("cities.json", "city_id", "unknown", "Unknown city"),
        ("cities.json", "country_code", "US", "country_code"),
        ("locations.json", "location_id", True, "Invalid location_id"),
        ("locations.json", "city_id", "unknown", "location city"),
        ("locations.json", "development_enabled", False, "development_enabled"),
        ("locations.json", "production_enabled", True, "production_enabled"),
        ("locations.json", "is_mobile", True, "is_mobile"),
        ("locations.json", "is_monitor", False, "is_monitor"),
        ("sensors.json", "location_id", 202, "Sensor location mismatch"),
        ("sensors.json", "pipeline_enabled", False, "pipeline_enabled"),
        (
            "sensors.json",
            "development_ingestion_eligible",
            False,
            "development_ingestion_eligible",
        ),
        ("sensors.json", "production_enabled", True, "production_enabled"),
        ("sensors.json", "activation_scope", "production", "activation_scope"),
        ("sensors.json", "parameter", "pm10", "parameter"),
        ("sensors.json", "parameter_id", True, "parameter_id"),
        ("sensors.json", "unit", "ppm", "unit"),
        ("sensors.json", "standard_unit", "ppm", "standard_unit"),
        ("sensors.json", "conversion_factor", True, "conversion factor"),
        ("sensors.json", "conversion_factor", 2, "conversion factor"),
    ],
)
def test_invalid_field(documents, file, field, value, message):
    documents[file][0][field] = value
    with pytest.raises(ValueError, match=message):
        r.validate_registry(documents)


@pytest.mark.parametrize(
    "file,key",
    [
        ("cities.json", "city_id"),
        ("locations.json", "location_id"),
        ("sensors.json", "sensor_id"),
    ],
)
def test_duplicate_identity(documents, file, key):
    documents[file][1][key] = documents[file][0][key]
    with pytest.raises(ValueError, match="Duplicate " + key):
        r.validate_registry(documents)


def test_missing_city(documents):
    documents["cities.json"].pop()
    with pytest.raises(ValueError, match="Expected ten cities"):
        r.validate_registry(documents)


def test_manifest_inventory(documents):
    documents["manifest.json"]["selected_sensor_ids"][0] = 999
    with pytest.raises(ValueError, match="Manifest sensor inventory mismatch"):
        r.validate_registry(documents)


def test_manifest_production(documents):
    documents["manifest.json"]["production_enabled_sensors"] = 1
    with pytest.raises(ValueError, match="production_enabled_sensors"):
        r.validate_registry(documents)


@pytest.mark.parametrize(
    "raw,message", [(b'{"x":1,"x":2}', "Duplicate JSON"), (b'{"x":NaN}', "Non-finite")]
)
def test_decode_rejection(raw, message):
    with pytest.raises(ValueError, match=message):
        r.decode_registry(raw)


@pytest.mark.parametrize("field,value", [("sensor_id", 999), ("location_id", 999)])
def test_extraction_identity_integration(batch, field, value):
    prepare(batch)  # prove the unmodified fixture is accepted first
    mutate(batch[2], lambda x: x["extractions"][0].update({field: value}))
    refresh_extraction_hash(batch)
    with pytest.raises(d.DailyIngestionError) as error:
        prepare(batch)
    assert isinstance(error.value.__cause__, ValueError)
    assert "Extraction identity does not match registry" in str(error.value.__cause__)

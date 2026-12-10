from collections import Counter
import json

import pytest
from jsonschema import Draft202012Validator, FormatChecker

from ml.inject_anomalies import generate, make_schedule, validate_schedule
from ml.protocol import (CADENCE, CHAMPS, END, FIELDS, ROOT, STATIONS, VALIDATION_START, WINDOW,
                         second)
from streaming.validation import calculer_qualite


@pytest.fixture(scope="module")
def dataset():
    return generate()


def test_generator_is_reproducible(dataset):
    assert dataset == generate()
    assert len(dataset[0]) == 56_630


def test_schema_and_station_cadence(dataset):
    rows, _ = dataset
    schema = json.loads((ROOT / "schemas" / "measurement_v1.schema.json").read_text())
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    assert len({row["event_id"] for row in rows}) == len(rows)
    for row in rows:
        assert tuple(row) == CHAMPS
        assert row["schema_version"] == "1.1"
        assert row["source"] == "synthetic"
        assert row["station_id"] in STATIONS
        assert 0 <= second(row["timestamp_utc"]) < END
        assert row["pm25_ugm3"] is None
        assert sum(row[field] is not None for field in FIELDS) == (1 if row["station_id"] == "station01" else 3)
        assert row["quality_flag"] == calculer_qualite(row)[0]
    normal_rows = [row for row in rows if second(row["timestamp_utc"]) < VALIDATION_START]
    assert all(row["quality_flag"] == "ok" for row in normal_rows)
    for station in STATIONS:
        for field in FIELDS:
            times = [second(row["timestamp_utc"]) for row in normal_rows
                     if row["station_id"] == station and row[field] is not None]
            assert all(b - a == CADENCE for a, b in zip(times, times[1:]))
    for row in rows[::29]:
        validator.validate(row)


def test_truth_and_absent_events(dataset):
    rows, truth = dataset
    by_id = {row["event_id"]: row for row in rows}
    assert len({row["interval_id"] for row in truth}) == 42
    counts = Counter((row["partition"], row["anomaly_type"]) for row in truth)
    for partition in ("validation", "test"):
        for kind in ("pic", "derive", "valeur_figee", "absence"):
            assert counts[partition, kind] == 5
    assert counts["test", "changement_reel"] == 2
    for item in truth:
        start, end = [second(item[key]) for key in ("start_utc", "end_utc")]
        selected = [row for row in rows if row["station_id"] == item["station_id"]
                    and start <= second(row["timestamp_utc"]) < end]
        if item["anomaly_type"] == "absence":
            assert selected == []
            assert not item["event_ids"]
            continue
        identifiers = item["event_ids"].split("|")
        assert set(identifiers) == {row["event_id"] for row in selected if row[item["field"]] is not None}
        assert all(second(by_id[identifier]["timestamp_utc"]) >= VALIDATION_START for identifier in identifiers)
        if item["anomaly_type"] == "valeur_figee":
            assert len({by_id[identifier][item["field"]] for identifier in identifiers}) == 1


@pytest.mark.parametrize("mutate", ["warmup", "partition", "recovery", "control", "coverage"])
def test_schedule_rejects_invalid_cases(mutate):
    plan = make_schedule()
    if mutate == "warmup":
        plan[0]["start"] = VALIDATION_START + WINDOW - 1
    elif mutate == "partition":
        plan[-3]["end"] = END - WINDOW + 1
    elif mutate == "recovery":
        plan[1]["start"] = plan[0]["end"] + WINDOW - 1
    elif mutate == "control":
        plan[-1]["start"] = plan[-2]["start"] = plan[-3]["end"]
    else:
        plan.pop(0)
    with pytest.raises(ValueError):
        validate_schedule(plan)


def test_schedule_permits_overlapping_faults_on_distinct_stations():
    plan = make_schedule()
    validate_schedule(plan)
    assert any(a["station_id"] != b["station_id"] and a["start"] < b["end"] and b["start"] < a["end"]
               for a in plan if a["anomaly_type"] != "changement_reel"
               for b in plan if b["anomaly_type"] != "changement_reel")

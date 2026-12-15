from copy import deepcopy
import json
from uuid import NAMESPACE_URL, uuid5

import numpy as np
import pytest
from jsonschema import Draft202012Validator, FormatChecker
from sklearn.ensemble import IsolationForest

from ml.detection import (FOREST, STAT, detecter, forest_scores, live_alert, live_samples,
                          load_detector, offline_samples)
from ml.evaluate import QUANTILES, choose_threshold, fit_forests
from ml.protocol import FIELDS, FIT_END, MIN_HISTORY, ROOT, STATIONS, VALIDATION_START, timestamp


def sample(now, value, station="station01", field="temperature_c"):
    return {"event_id": str(uuid5(NAMESPACE_URL, f"{station}/{now}/{field}")),
            "station_id": station, "timestamp_utc": timestamp(now), field: value}


def test_causal_window_and_zero_iqr():
    history = [sample(index * 3, 10.0) for index in range(MIN_HISTORY)]
    row = sample(MIN_HISTORY * 3, 11.0)
    future = sample(MIN_HISTORY * 3 + 3, -5.0)
    expected = offline_samples([*history, row])[0]
    assert expected["iqr"] == 100
    assert expected["features"][1] == 10
    assert offline_samples([*history, row, future])[0] == expected
    assert live_samples(row, [future, row, *reversed(history)]) == [expected]
    before = deepcopy((row, history))
    live_alert(row, history, detector=STAT, k=1.5)
    assert (row, history) == before


def test_warmup_null_and_gap():
    history = [sample(index * 3, 10.0) for index in range(MIN_HISTORY)]
    assert not live_samples(sample(MIN_HISTORY * 3, 99.0), history)
    assert not live_samples(sample(MIN_HISTORY * 3, None), history)
    assert not live_samples(sample(MIN_HISTORY * 3, 12.0), history[:-1])
    assert not live_samples(sample(MIN_HISTORY * 3 + 30, 12.0), history)
    assert not offline_samples([*history, sample(MIN_HISTORY * 3 + 30, 12.0)])
    assert detecter({}, []) is None


def test_frozen_value_feature_and_rolling_window():
    history = [sample(index * 3, 10.0) for index in range(120)]
    row = sample(360, 10.0)
    summary = live_samples(row, history)[0]
    assert summary["features"][-1] == 100
    assert summary["features"][2] == 0
    assert summary["iqr"] == 0
    assert offline_samples([*history, row])[-1] == summary


def test_r4_schema_and_multivariate_messages():
    row = sample(75, 12.0, "station02")
    row["humidity_pct"] = 11.0
    history = [sample(index * 3, 8.0, "station02") for index in range(25)]
    for previous in history:
        previous["humidity_pct"] = 12.0
        previous["quality_flag"] = "suspect"
    alert = live_alert(row, history, detector=STAT, k=1.5)
    assert alert["field"] == "temperature_c"
    complete = {**alert, "schema_version": "1.1", "alert_id": f"{row['event_id']}:statistique",
                "event_id": row["event_id"], "station_id": row["station_id"],
                "timestamp_utc": row["timestamp_utc"], "detected_ts_utc": row["timestamp_utc"]}
    schema = json.loads((ROOT / "schemas" / "alert_v1.schema.json").read_text())
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(complete)


def test_forest_score_direction():
    rng = np.random.default_rng(42)
    model = IsolationForest(random_state=42).fit(rng.normal(size=(500, 2)))
    good, suspicious = forest_scores(model, [{"features": [0, 0]}, {"features": [20, 20]}])
    assert suspicious > good


def test_forests_fit_and_calibrate_on_distinct_segments(monkeypatch):
    calls = []

    class SpyForest:
        def __init__(self, **kwargs):
            self.params = kwargs

        def fit(self, vectors):
            assert all(vector[0] == 1 for vector in vectors)
            calls.append("fit")
            return self

        def score_samples(self, vectors):
            assert all(vector[0] == 2 for vector in vectors)
            calls.append("score")
            return -vectors[:, 1]

    monkeypatch.setattr("ml.evaluate.IsolationForest", SpyForest)
    samples = []
    for station in STATIONS:
        for field in FIELDS:
            for index in range(256):
                samples.append(dict(station_id=station, field=field, time=index, features=(1, index)))
            for index in range(32):
                samples.append(dict(station_id=station, field=field, time=FIT_END + index, features=(2, index)))
            samples.append(dict(station_id=station, field=field, time=VALIDATION_START, features=(9, 99)))
    _, grid, counts = fit_forests(samples)
    assert calls == ["fit", "score"] * 6
    assert all(row["fit_samples"] == 256 and row["calibration_samples"] == 32 for row in counts)
    assert all(np.isclose(grid[station, field][q], 31 * q)
               for station in STATIONS for field in FIELDS for q in QUANTILES)


def test_threshold_tie_breaks():
    rows = [dict(f1=.7, raw_false_alerts=1, candidate=.999),
            dict(f1=.8, raw_false_alerts=10, candidate=.999),
            dict(f1=.8, raw_false_alerts=9, candidate=.975),
            dict(f1=.8, raw_false_alerts=9, candidate=.995)]
    assert choose_threshold(rows) == rows[-1]


def test_frozen_artifacts_match_offline_alerts():
    import csv

    from ml.detection import DEFAULT_RESULTS
    from ml.protocol import read_measurements, second

    with (DEFAULT_RESULTS / "intervalles.csv").open() as handle:
        interval = next(row for row in csv.DictReader(handle) if row["partition"] == "test"
                        and row["anomaly_type"] == "pic" and row["station_id"] == "station02")
    with (DEFAULT_RESULTS / "alertes.csv").open() as handle:
        offline = {(row["detector"], row["event_id"]): row for row in csv.DictReader(handle)}
    start = second(interval["start_utc"])
    recent = [row for row in read_measurements(ROOT / "datasets" / "measurements_labeled.csv")
              if row["station_id"] == "station02" and start - 300 <= second(row["timestamp_utc"]) <= start + 45]
    for detector in (STAT, FOREST):
        engine = load_detector(detector)
        matching = 0
        for index, row in enumerate(recent):
            if second(row["timestamp_utc"]) < start:
                continue
            live = engine(row, recent[:index])
            expected = offline.get((detector, row["event_id"]))
            assert bool(live) == bool(expected)
            if live:
                matching += 1
                assert live["field"] == expected["field"]
                assert live["score"] == pytest.approx(float(expected["score"]), abs=1e-12)
                assert live["threshold"] == float(expected["threshold"])
        assert matching > 0


def test_failed_evaluation_preserves_last_successful_output(tmp_path, monkeypatch):
    from ml.evaluate import run

    output = tmp_path / "results"
    output.mkdir()
    artifact = output / "configuration.json"
    artifact.write_text("configuration précédente")

    def fail(_measurements, _ground_truth, staged, _figures):
        (staged / artifact.name).write_text("configuration intermédiaire")
        raise ValueError("Échec du rendu")

    monkeypatch.setattr("ml.evaluate.build_results", fail)
    with pytest.raises(ValueError, match="Échec du rendu"):
        run(None, None, output)
    assert artifact.read_text() == "configuration précédente"
    assert list(tmp_path.iterdir()) == [output]

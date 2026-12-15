"""Calibre les détecteurs puis produit une évaluation R5 finie et reproductible."""

import argparse
from bisect import bisect_left
from collections import defaultdict
import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest

from streaming.validation import PLAGES_IMPOSSIBLES, hors_plage, respecte_le_schema

from .detection import (DEFAULT_RESULTS, DETECTORS, FEATURES, FOREST, STAT, forest_scores,
                        offline_samples, select_alert)
from .inject_anomalies import validate_schedule
from .metrics import evaluate_events, evaluate_gaps, evaluate_intervals, find_gaps, in_scenario
from .protocol import (CADENCE, END, FIELDS, FIT_END, GROUND_FIELDS, PARTITIONS, ROOT, SEED,
                       STATIONS, TEST_START, TIMEOUT, VALIDATION_START, VALUE_TYPES, WINDOW,
                       read_csv, read_measurements, second, timestamp, write_csv)

K_VALUES = (1.5, 2.0, 2.5, 3.0, 4.0)
QUANTILES = (0.95, 0.975, 0.99, 0.995, 0.999)
IF_PARAMS = dict(n_estimators=100, max_samples=256, contamination="auto", random_state=SEED, n_jobs=1)
METRIC_COLUMNS = ("detector", "partition", "unit", "precision", "recall", "f1", "tp", "fp",
                  "fn", "tn", "raw_false_alerts", "total_alerts", "total_episodes", "redundant_episodes")
ALERT_COLUMNS = ("detector", "partition", "station_id", "event_id", "timestamp_utc",
                 "field", "value", "score", "threshold", "raw_false_alert")


def load_inputs(measurements_file, truth_file):
    rows = read_measurements(measurements_file)
    indexed = defaultdict(list)
    timeline = defaultdict(list)
    seen = set()
    for row in rows:
        now = second(row["timestamp_utc"])
        station = row["station_id"]
        if (row["event_id"] in seen or station not in STATIONS or row["source"] != "synthetic"
                or not respecte_le_schema(row) or not 0 <= now < END):
            raise ValueError(f"Mesure incompatible avec l'expérience : {row['event_id']}")
        if any(row[field] is not None and hors_plage(row[field], *bounds)
               for field, bounds in PLAGES_IMPOSSIBLES.items()):
            raise ValueError(f"Mesure hors des limites physiques : {row['event_id']}")
        seen.add(row["event_id"])
        timeline[station].append(now)
        indexed[station].append((now, row))
    for station in STATIONS:
        indexed[station].sort(key=lambda pair: pair[0])
        timeline[station].sort()
        if not timeline[station] or timeline[station][0] >= FIT_END:
            raise ValueError(f"Données d'apprentissage manquantes : {station}")

    truth = read_csv(truth_file, GROUND_FIELDS)
    for item in truth:
        item["start"] = second(item["start_utc"])
        item["end"] = second(item["end_utc"])
        item["event_ids"] = frozenset(filter(None, item["event_ids"].split("|")))
    validate_schedule(truth)
    for item in truth:
        station, field = item["station_id"], item["field"]
        start, end = [bisect_left(timeline[station], item[key]) for key in ("start", "end")]
        segment = indexed[station][start:end]
        if item["anomaly_type"] == "absence" and segment:
            raise ValueError(f"Messages reçus pendant une absence : {item['interval_id']}")
        expected = {row["event_id"] for _, row in segment if row.get(field) is not None}
        if expected != item["event_ids"] or (field and not expected):
            raise ValueError(f"Vérité terrain incompatible : {item['interval_id']}")
    return rows, truth, timeline


def fit_forests(samples):
    fit = defaultdict(list)
    normal_calibration = defaultdict(list)
    for sample in samples:
        key = sample["station_id"], sample["field"]
        if sample["time"] < FIT_END:
            fit[key].append(sample["features"])
        elif sample["time"] < VALIDATION_START:
            normal_calibration[key].append(sample)
    models, thresholds, counts = {}, {}, []
    for station in STATIONS:
        for field in FIELDS:
            key = station, field
            if len(fit[key]) < IF_PARAMS["max_samples"] or not normal_calibration[key]:
                raise ValueError(f"Échantillons normaux insuffisants : {key}")
            model = IsolationForest(**IF_PARAMS).fit(fit[key])
            scores = forest_scores(model, normal_calibration[key])
            models[key] = model
            thresholds[key] = dict(zip(QUANTILES, (float(x) for x in np.quantile(scores, QUANTILES))))
            counts.append(dict(station_id=station, field=field, fit_samples=len(fit[key]),
                               calibration_samples=len(scores)))
    return models, thresholds, counts


def score_partition(samples, models, partition):
    grouped = defaultdict(list)
    begin, end = PARTITIONS[partition]
    for sample in samples:
        if begin <= sample["time"] < end:
            grouped[sample["station_id"], sample["field"]].append(sample)
    scored = defaultdict(list)
    for key, group in grouped.items():
        for sample, score in zip(group, forest_scores(models[key], group)):
            scored[sample["event_id"]].append((sample, score))
    order = {field: index for index, field in enumerate(FIELDS)}
    for series in scored.values():
        series.sort(key=lambda pair: order[pair[0]["field"]])
    return sorted(scored.values(), key=lambda series: (series[0][0]["time"], series[0][0]["event_id"]))


def alerts_for(series, detector, partition, k=None, thresholds=None):
    alerts = []
    for group in series:
        if detector == STAT:
            candidates = [(sample, sample["iqr"], k) for sample, _ in group]
        else:
            candidates = [(sample, score, thresholds[sample["station_id"], sample["field"]])
                          for sample, score in group]
        alert = select_alert(detector, candidates)
        if alert:
            sample = group[0][0]
            alerts.append({**alert, "event_id": sample["event_id"], "station_id": sample["station_id"],
                           "time": sample["time"], "partition": partition})
    return alerts


def choose_threshold(results):
    return max(results, key=lambda row: (row["f1"], -row["raw_false_alerts"], row["candidate"]))


def calibrate(series, truth, forest_grid):
    results = []
    for detector, grid in ((STAT, K_VALUES), (FOREST, QUANTILES)):
        for candidate in grid:
            threshold = {key: values[candidate] for key, values in forest_grid.items()} if detector == FOREST else None
            alerts = alerts_for(series, detector, "validation", k=candidate, thresholds=threshold)
            stats, _, _, _ = evaluate_intervals(alerts, truth)
            results.append(dict(detector=detector, partition="validation", candidate=candidate, **stats))
    selected = {detector: choose_threshold([row for row in results if row["detector"] == detector])["candidate"]
                for detector in DETECTORS}
    for result in results:
        result["selected"] = result["candidate"] == selected[result["detector"]]
    return selected, results


def save_configuration(output, selected, models, grid, counts):
    output.mkdir(parents=True, exist_ok=True)
    thresholds = {key: candidates[selected[FOREST]] for key, candidates in grid.items()}
    joblib.dump(dict(models=models, thresholds=thresholds), output / "isolation_forest.joblib.tmp", compress=3)
    (output / "isolation_forest.joblib.tmp").replace(output / "isolation_forest.joblib")
    configuration = dict(
        rolling_iqr_k=selected[STAT], isolation_forest_quantile=selected[FOREST],
        isolation_forest_parameters=IF_PARAMS, forest_features=FEATURES,
        boundaries_utc={name: timestamp(value) for name, value in
                        (("fit_start", 0), ("calibration_start", FIT_END), ("validation_start", VALIDATION_START),
                         ("test_start", TEST_START), ("test_end", END))},
        cadence_s=CADENCE, historical_window_s=WINDOW, station_timeout_s=TIMEOUT,
        models=[{**entry, "threshold": thresholds[entry["station_id"], entry["field"]]}
                for entry in counts],
    )
    pending = output / "configuration.json.tmp"
    pending.write_text(json.dumps(configuration, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    pending.replace(output / "configuration.json")
    return thresholds


def summarize_partition(partition, rows, truth, timeline, alerts_by_method, tables):
    begin, end = PARTITIONS[partition]
    events = [row for row in rows if begin <= second(row["timestamp_utc"]) < end]
    absences = [item for item in truth if item["anomaly_type"] == "absence"]
    changes = [item for item in truth if item["anomaly_type"] == "changement_reel"]
    gaps = [alarm for alarm in find_gaps(timeline, END) if begin <= alarm["time"] < end]
    detected_gaps, false_gaps = evaluate_gaps(gaps, truth)
    tables["absences"].append(dict(partition=partition, expected=len(absences), detected=len(detected_gaps),
                                   missed=len(absences) - len(detected_gaps), false_alerts=len(false_gaps),
                                   timeout_s=TIMEOUT, median_delay_s=median(detected_gaps.values()) if detected_gaps else None))
    for item in absences:
        tables["absences_detail"].append(dict(partition=partition, interval_id=item["interval_id"],
                                             station_id=item["station_id"], start_utc=item["start_utc"],
                                             detected=item["interval_id"] in detected_gaps,
                                             delay_s=detected_gaps.get(item["interval_id"])))
    for detector, alerts in alerts_by_method.items():
        stats, detection, false_alerts, false_episodes = evaluate_intervals(alerts, truth)
        event_stats = evaluate_events(events, alerts, truth)
        for unit, values in (("intervalle", stats), ("événement", event_stats)):
            tables["comparaison"].append(dict(detector=detector, partition=partition, unit=unit,
                                              **{key: values.get(key) for key in METRIC_COLUMNS[3:]}))
        false_ids = {alert["event_id"] for alert in false_alerts}
        for alert in alerts:
            tables["alertes"].append({**{key: alert[key] for key in ALERT_COLUMNS
                                         if key not in ("timestamp_utc", "raw_false_alert")},
                                      "timestamp_utc": timestamp(alert["time"]),
                                      "raw_false_alert": alert["event_id"] in false_ids})

        for kind in VALUE_TYPES:
            intervals = [item for item in truth if item["anomaly_type"] == kind]
            delays = []
            for item in intervals:
                alert = detection[item["interval_id"]]
                if alert:
                    delays.append(alert["time"] - item["start"])
                tables["intervalles"].append(dict(detector=detector, partition=partition,
                                                   interval_id=item["interval_id"], anomaly_type=kind,
                                                   station_id=item["station_id"], field=item["field"],
                                                   start_utc=item["start_utc"], end_utc=item["end_utc"],
                                                   first_alert_utc=timestamp(alert["time"]) if alert else None,
                                                   delay_s=alert["time"] - item["start"] if alert else None))
            tables["par_type"].append(dict(detector=detector, partition=partition, anomaly_type=kind,
                                            injected=len(intervals), detected=len(delays),
                                            missed=len(intervals) - len(delays), recall=len(delays) / len(intervals),
                                            median_delay_s=median(delays) if delays else None))
        post_gap = [alert for alert in alerts if any(in_scenario(alert, item, after=True) for item in absences)]
        tables["post_absence"].append(dict(detector=detector, partition=partition, alerts=len(post_gap),
                                           false_alerts=sum(alert["event_id"] in false_ids for alert in post_gap)))
        if changes:
            tables["changement_reel"].append(dict(
                detector=detector, partition=partition, scenarios=len({(c["start"], c["end"]) for c in changes}),
                station_intervals=len(changes), duration_s=changes[0]["end"] - changes[0]["start"],
                alerts=sum(any(in_scenario(alert, item) for item in changes) for alert in alerts),
                false_episodes=sum(any(in_scenario(alert, item) for alert in episode for item in changes)
                                   for episode in false_episodes)))


def build_results(measurements, ground_truth, output, figures):
    rows, truth, timeline = load_inputs(measurements, ground_truth)
    samples = offline_samples(rows)
    models, grid, counts = fit_forests(samples)
    validation_series = score_partition(samples, models, "validation")
    selected, validation = calibrate(validation_series, [item for item in truth if item["partition"] == "validation"], grid)
    thresholds = save_configuration(output, selected, models, grid, counts)
    tables = defaultdict(list)
    tables["calibration"] = validation
    for (station, field), values in grid.items():
        for q, threshold in values.items():
            tables["seuils_foret"].append(dict(station_id=station, field=field, quantile=q,
                                              threshold=threshold, selected=q == selected[FOREST]))
    tables["effectifs_foret"] = counts
    for partition in PARTITIONS:
        series = validation_series if partition == "validation" else score_partition(samples, models, partition)
        alerts = {detector: alerts_for(series, detector, partition, k=selected[STAT], thresholds=thresholds)
                  for detector in DETECTORS}
        summarize_partition(partition, rows, [item for item in truth if item["partition"] == partition],
                            timeline, alerts, tables)
    for name, table in tables.items():
        write_csv(output / f"{name}.csv", table, ALERT_COLUMNS if name == "alertes" else None)
    if not tables["alertes"]:
        write_csv(output / "alertes.csv", [], ALERT_COLUMNS)
    if figures:
        from .figures import render_figures

        render_figures(output, measurements, ground_truth)
    return tables["comparaison"]


def run(measurements, ground_truth, output, figures=True):
    """Publie les fichiers seulement après la réussite de l'évaluation et du rendu."""
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".r5-", dir=output.parent) as directory:
        staged = Path(directory)
        comparison = build_results(measurements, ground_truth, staged, figures)
        output.mkdir(parents=True, exist_ok=True)
        for name in ("changement_reel.csv", "changement_reel.png"):
            if not (staged / name).exists() and (figures or name.endswith(".csv")):
                (output / name).unlink(missing_ok=True)
        for artifact in staged.iterdir():
            artifact.replace(output / artifact.name)
    return comparison


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--measurements", type=Path, default=ROOT / "datasets" / "measurements_labeled.csv")
    parser.add_argument("--ground-truth", type=Path, default=ROOT / "datasets" / "ground_truth.csv")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_RESULTS)
    parser.add_argument("--no-figures", action="store_true", help="Produire uniquement les fichiers d'évaluation.")
    args = parser.parse_args()
    comparison = run(args.measurements, args.ground_truth, args.output_dir, figures=not args.no_figures)
    for row in comparison:
        if row["partition"] == "test" and row["unit"] == "intervalle":
            print(f"{row['detector']} — test : précision={row['precision']:.3f}, rappel={row['recall']:.3f}, "
                  f"F1={row['f1']:.3f}, fausses alertes brutes={row['raw_false_alerts']}")


if __name__ == "__main__":
    main()

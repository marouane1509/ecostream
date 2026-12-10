"""Extraction causale et interfaces pour le consommateur EcoStream."""

from collections import defaultdict, deque
from functools import partial
from pathlib import Path
import json

import joblib
import numpy as np

from streaming.validation import PLAGES_IMPOSSIBLES, est_un_nombre, hors_plage

from .protocol import FIELDS, MIN_HISTORY, ROOT, TIMEOUT, WINDOW, second

STAT = "statistique"
FOREST = "isolation_forest"
DETECTORS = (STAT, FOREST)
FEATURES = ("valeur", "moyenne_passée", "écart_type_passé", "différence",
            "écart_à_la_moyenne", "longueur_série_identique")
LABELS = {"temperature_c": "Température", "humidity_pct": "Humidité", "pressure_hpa": "Pression"}
DEFAULT_RESULTS = ROOT / "ml" / "results"
RESOLUTION = 0.01


def valid_value(row, field):
    value = row.get(field)
    if est_un_nombre(value) and not hors_plage(value, *PLAGES_IMPOSSIBLES[field]):
        return value
    return None


def describe(value, history):
    """Fenêtre historique déjà bornée et continue, sans la mesure courante."""
    if len(history) < MIN_HISTORY:
        return None
    values = np.asarray([sample[1] for sample in history], dtype=float)
    q1, q3 = np.quantile(values, [0.25, 0.75])
    iqr_score = max(0.0, q1 - value, value - q3) / max(q3 - q1, RESOLUTION)
    mean = values.mean()
    identical = 1
    for previous in reversed(values):
        if previous != value:
            break
        identical += 1
    vector = (value, mean, values.std(), value - values[-1], value - mean, identical)
    return float(iqr_score), vector


def offline_samples(rows):
    """Une ligne par champ évaluable, dans l'ordre des événements."""
    histories = defaultdict(deque)
    samples = []
    ordered = sorted(rows, key=lambda row: (second(row["timestamp_utc"]), row["event_id"]))
    for row in ordered:
        now = second(row["timestamp_utc"])
        for field in FIELDS:
            value = valid_value(row, field)
            if value is None:
                continue
            key = row["station_id"], field
            history = histories[key]
            if history and now - history[-1][0] > TIMEOUT:
                history.clear()
            while history and history[0][0] <= now - WINDOW:
                history.popleft()
            stats = describe(value, [sample for sample in history if sample[0] < now])
            if stats is not None:
                samples.append(dict(event_id=row["event_id"], station_id=key[0], field=field,
                                    time=now, value=value, iqr=stats[0], features=stats[1]))
            history.append((now, value))
    return samples


def live_samples(row, history):
    station = row.get("station_id")
    try:
        now = second(row.get("timestamp_utc"))
    except ValueError:
        return []
    recent = []
    for previous in history:
        if previous.get("station_id") != station or previous.get("event_id") == row.get("event_id"):
            continue
        try:
            when = second(previous.get("timestamp_utc"))
        except ValueError:
            continue
        if now - WINDOW < when < now:
            recent.append((when, previous))
    recent.sort(key=lambda pair: (pair[0], pair[1].get("event_id", "")))
    samples = []
    for field in FIELDS:
        value = valid_value(row, field)
        if value is None:
            continue
        contiguous = []
        last_time = now
        for when, previous in reversed(recent):
            past_value = valid_value(previous, field)
            if past_value is None:
                continue
            if last_time - when > TIMEOUT:
                break
            contiguous.append((when, past_value))
            last_time = when
        stats = describe(value, list(reversed(contiguous)))
        if stats is not None:
            samples.append(dict(event_id=row.get("event_id"), station_id=station, field=field,
                                time=now, value=value, iqr=stats[0], features=stats[1]))
    return samples


def forest_scores(model, samples):
    if not samples:
        return []
    return -model.score_samples(np.asarray([sample["features"] for sample in samples]))


def select_alert(detector, candidates):
    """Un seul champ par événement, choisi par dépassement relatif du seuil."""
    exceeded = [(sample, float(score), float(threshold)) for sample, score, threshold in candidates
                if score > threshold]
    if not exceeded:
        return None
    sample, score, threshold = max(exceeded, key=lambda item: item[1] / item[2])
    field = sample["field"]
    return dict(detector=detector, field=field, value=sample["value"], score=score,
                threshold=threshold, message=f"{LABELS[field]} inhabituelle à {sample['station_id']} "
                f"(score {score:.3f}, seuil {threshold:.3f}).")


def live_alert(row, history, *, detector, k=None, bundle=None):
    if detector == STAT and k is None:
        return None
    candidates = []
    for sample in live_samples(row, history):
        key = sample["station_id"], sample["field"]
        if detector == STAT:
            candidates.append((sample, sample["iqr"], k))
        elif key in bundle["models"]:
            score = forest_scores(bundle["models"][key], [sample])[0]
            candidates.append((sample, score, bundle["thresholds"][key]))
    return select_alert(detector, candidates)


def read_iqr_threshold(directory):
    config = json.loads((Path(directory) / "configuration.json").read_text(encoding="utf-8"))
    return config["rolling_iqr_k"]


def load_detector(detector, directory=DEFAULT_RESULTS):
    """Charge une fois la configuration ou le modèle produit localement par ml.evaluate."""
    directory = Path(directory)
    if detector == STAT:
        return partial(live_alert, detector=STAT, k=read_iqr_threshold(directory))
    if detector == FOREST:
        bundle = joblib.load(directory / "isolation_forest.joblib")
        return partial(live_alert, detector=FOREST, bundle=bundle)
    raise ValueError(f"Détecteur inconnu : {detector}")


# Point d'entrée proposé par R4. Chargement de la configuration une fois au démarrage.
DEFAULT_K = read_iqr_threshold(DEFAULT_RESULTS) if (DEFAULT_RESULTS / "configuration.json").is_file() else None


def detecter(mesure, historique_station):
    return live_alert(mesure, historique_station, detector=STAT, k=DEFAULT_K)

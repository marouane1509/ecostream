"""Génération hors ligne des mesures v1.1 et de la vérité terrain L2."""

import argparse
import json
import math
import random
from collections import Counter
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from streaming.validation import PLAGES_IMPOSSIBLES, calculer_qualite, valider

from .protocol import (CADENCE, CHAMPS, END, FIELDS, GROUND_FIELDS, PARTITIONS, REQUIRED_TYPES,
                       ROOT, SEED, STATIONS, TOLERANCE, WINDOW, timestamp, write_csv)

# Valeur centrale, tendance lente, bruit, excours typique d'une panne.
SIGNAL = {
    "temperature_c": (7, 2.2, 0.30, 2.6),
    "humidity_pct": (12.5, 0.65, 0.12, 1.15),
    "pressure_hpa": (2250, 60, 6, 95),
}
SLOTS = (6, 18, 31, 45, 59, 72, 85, 98, 111, 124)
TYPE_ORDER = (
    ("pic", "derive", "absence", "valeur_figee", "pic", "derive", "valeur_figee",
     "absence", "pic", "derive"),
    ("valeur_figee", "absence", "pic", "derive", "valeur_figee", "absence", "pic",
     "derive", "valeur_figee", "absence"),
)


def make_schedule(seed=SEED):
    rng = random.Random(seed)
    schedule = []
    for partition, (begin, _) in PARTITIONS.items():
        for station_index, station in enumerate(STATIONS):
            order_index = (station_index + (partition == "test")) % 2
            for index, (minute, kind) in enumerate(zip(SLOTS, TYPE_ORDER[order_index])):
                durations = {"pic": (3, 6, 9, 12), "derive": (300, 360, 420, 480),
                             "valeur_figee": (180, 240, 300, 360), "absence": (75, 120, 165, 225)}
                start = begin + minute * 60 + rng.randrange(0, 16, CADENCE)
                field = "" if kind == "absence" else FIELDS[(index + station_index + order_index) % 3]
                schedule.append(dict(interval_id=f"{partition}-{station}-{index + 1:02}",
                                     station_id=station, field=field, start=start,
                                     end=start + rng.choice(durations[kind]), anomaly_type=kind,
                                     partition=partition,
                                     magnitude=rng.choice((-1, 1)) * rng.uniform(0.55, 1.5)))
    test_start, _ = PARTITIONS["test"]
    for station in STATIONS:
        schedule.append(dict(interval_id=f"test-{station}-changement", station_id=station,
                             field="temperature_c", start=test_start + 136 * 60,
                             end=test_start + 143 * 60, anomaly_type="changement_reel",
                             partition="test", magnitude=1.0))
    validate_schedule(schedule)
    return schedule


def validate_schedule(schedule):
    ids = {item["interval_id"] for item in schedule}
    if len(ids) != len(schedule):
        raise ValueError("Identifiants de scénarios dupliqués")
    changes = [item for item in schedule if item["anomaly_type"] == "changement_reel"]
    sensors = [item for item in schedule if item["anomaly_type"] != "changement_reel"]
    for item in schedule:
        begin, end = PARTITIONS[item["partition"]]
        kind, field = item["anomaly_type"], item["field"]
        if item["station_id"] not in STATIONS:
            raise ValueError(f"Station inconnue : {item}")
        if (kind == "absence" and field != "") or (kind != "absence" and field not in FIELDS):
            raise ValueError(f"Champ incompatible : {item}")
        if kind not in (*REQUIRED_TYPES, "changement_reel"):
            raise ValueError(f"Type inconnu : {item}")
        if not begin + WINDOW <= item["start"] < item["end"] <= end - TOLERANCE:
            raise ValueError(f"Scénario trop près d'une frontière : {item}")
        if kind != "changement_reel" and item["end"] + WINDOW > end:
            raise ValueError(f"Récupération hors partition : {item}")
    for partition in PARTITIONS:
        counts = Counter(item["anomaly_type"] for item in sensors if item["partition"] == partition)
        if any(counts[kind] < 5 for kind in REQUIRED_TYPES):
            raise ValueError(f"Couverture insuffisante : {partition}")
        for station in STATIONS:
            selected = sorted((item for item in sensors if item["station_id"] == station
                               and item["partition"] == partition), key=lambda item: item["start"])
            for previous, current in zip(selected, selected[1:]):
                if current["start"] < previous["end"] + WINDOW:
                    raise ValueError(f"Récupération trop courte : {previous}, {current}")
    for change in changes:
        for item in sensors:
            if change["start"] <= item["end"] + TOLERANCE and item["start"] - TOLERANCE <= change["end"]:
                raise ValueError(f"Contrôle négatif et panne trop proches : {change}, {item}")
    if changes and ({(item["start"], item["end"], item["partition"]) for item in changes}
                    != {(changes[0]["start"], changes[0]["end"], "test")}
                    or sorted(item["station_id"] for item in changes) != sorted(STATIONS)):
        raise ValueError("Contrôle négatif simultané attendu sur les deux stations de test")


def normal_signal(rng, station_index, field, now):
    center, trend, noise, _ = SIGNAL[field]
    phase = now / 3600
    return round(center + trend * (0.65 * math.sin(phase / 2) + 0.23 * math.sin(phase * 2.1)
                                   + 0.08 * station_index) + rng.gauss(0, noise), 2)


def generate(seed=SEED):
    schedule = make_schedule(seed)
    rng = random.Random(seed)
    affected = {item["interval_id"]: [] for item in schedule}
    previous = {}
    frozen = {}
    rows = []
    for now in range(END):
        for station_index, station in enumerate(STATIONS):
            fields = ((FIELDS[now % CADENCE],) if station == "station01" else
                      FIELDS if now % CADENCE == 0 else ())
            if not fields:
                continue
            active = next((item for item in schedule if item["station_id"] == station
                           and item["start"] <= now < item["end"]), None)
            values = {}
            for field in fields:
                normal = normal_signal(rng, station_index, field, now)
                value = normal
                if active and active["field"] == field:
                    kind, key = active["anomaly_type"], active["interval_id"]
                    span = (now - active["start"]) / (active["end"] - active["start"])
                    excursion = SIGNAL[field][3] * active["magnitude"]
                    if kind == "pic":
                        value += excursion
                    elif kind == "derive":
                        value += excursion * 1.6 * span
                    elif kind == "valeur_figee":
                        value = frozen.setdefault(key, previous[(station, field)])
                    elif kind == "changement_reel":
                        value += 3.2 * math.sin(math.pi * span) ** 2
                values[field] = round(value, 2)
                previous[(station, field)] = normal
            if active and active["anomaly_type"] == "absence":
                continue
            event_id = str(uuid5(NAMESPACE_URL, f"ecostream/r5/{seed}/{station}/{now}"))
            row = dict(event_id=event_id, schema_version="1.1", station_id=station,
                       timestamp_utc=timestamp(now), temperature_c=None, humidity_pct=None,
                       pressure_hpa=None, pm25_ugm3=None, source="synthetic", quality_flag="ok")
            row.update(values)
            row["quality_flag"] = calculer_qualite(row)[0]
            accepted, error = valider(json.dumps(row), station)
            if error or accepted != row:
                raise ValueError(f"Mesure incompatible avec R4 : {event_id}, {error}, {PLAGES_IMPOSSIBLES}")
            if active and active["field"] in values:
                affected[active["interval_id"]].append(event_id)
            rows.append(row)
    truth = []
    for item in schedule:
        event_ids = affected[item["interval_id"]]
        if bool(event_ids) != (item["anomaly_type"] != "absence"):
            raise ValueError(f"Vérité terrain incompatible : {item}")
        truth.append({**{key: item[key] for key in ("interval_id", "station_id", "field",
                                                    "anomaly_type", "partition")},
                      "start_utc": timestamp(item["start"]), "end_utc": timestamp(item["end"]),
                      "event_ids": "|".join(event_ids)})
    return rows, truth


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "datasets")
    parser.add_argument("--seed", type=int, default=SEED)
    args = parser.parse_args()
    rows, truth = generate(args.seed)
    write_csv(args.output_dir / "measurements_labeled.csv", rows, CHAMPS)
    write_csv(args.output_dir / "ground_truth.csv", truth, GROUND_FIELDS)
    print(f"{len(rows)} mesures et {len(truth)} lignes de vérité terrain écrites.")


if __name__ == "__main__":
    main()

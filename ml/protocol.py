"""Paramètres et formats communs à la génération et à l'évaluation."""

import csv
from datetime import datetime, timedelta, timezone
from pathlib import Path

from streaming.validation import CHAMPS, MESURES_PRINCIPALES, lire_horodatage

ROOT = Path(__file__).resolve().parents[1]
FIELDS = MESURES_PRINCIPALES
STATIONS = ("station01", "station02")
START = datetime(2026, 12, 1, tzinfo=timezone.utc)
SEED = 42
CADENCE = 3
WINDOW = 300
TOLERANCE = 10
TIMEOUT = 3 * CADENCE
MIN_HISTORY = 20
FIT_END = 6 * 3600
VALIDATION_START = 432 * 60
TEST_START = 576 * 60
END = 12 * 3600
PARTITIONS = {"validation": (VALIDATION_START, TEST_START), "test": (TEST_START, END)}
VALUE_TYPES = ("pic", "derive", "valeur_figee")
REQUIRED_TYPES = (*VALUE_TYPES, "absence")
GROUND_FIELDS = ("interval_id", "station_id", "field", "start_utc", "end_utc",
                 "anomaly_type", "event_ids", "partition")


def timestamp(seconds):
    return (START + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def second(utc):
    parsed = lire_horodatage(utc)
    if parsed is None:
        raise ValueError(f"Horodatage UTC invalide : {utc!r}")
    return (parsed - START).total_seconds()


def write_csv(path, rows, columns=None):
    rows = list(rows)
    columns = columns or tuple(rows[0])
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def read_csv(path, columns):
    with Path(path).open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if tuple(reader.fieldnames or ()) != columns:
            raise ValueError(f"Colonnes incompatibles : {path}")
        return list(reader)


def read_measurements(path):
    rows = read_csv(path, CHAMPS)
    for row in rows:
        for field in (*FIELDS, "pm25_ugm3"):
            row[field] = float(row[field]) if row[field] else None
    return rows

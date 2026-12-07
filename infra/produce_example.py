"""
EcoStream - envoie des messages de test dans Kafka (tests d'integration et demos) - R3

Reprend schemas/example_measurement_v1.json (message de l'ESP1, temperature seule) et,
a chaque envoi, met un NOUVEL event_id et l'heure actuelle : sinon les envois suivants
seraient comptes comme doublons par le consommateur de R4.
Ajoute aussi l'en-tete Kafka ingestion_ts_utc, comme le pont MQTT -> Kafka de Yahia.

Exemples (depuis la racine du depot, Kafka demarre) :
    python infra/produce_example.py                      # 1 message dans environment.raw
    python infra/produce_example.py --count 20 --interval 3
"""
import argparse
import copy
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

# Utilise seulement si schemas/example_measurement_v1.json est absent.
DEFAULT_EXAMPLE = {
    "event_id": "3f2b9c1e-8a4d-4e7b-9c61-2d5f0a7b8e14",
    "schema_version": "1.1",
    "station_id": "station01",
    "timestamp_utc": "2026-12-02T14:03:05Z",
    "temperature_c": 7.4,
    "humidity_pct": None,
    "pressure_hpa": None,
    "pm25_ugm3": None,
    "source": "synthetic",
    "quality_flag": "ok",
}


def iso_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def load_template(path):
    if path and os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    print("[info] %s introuvable, exemple integre utilise" % path, file=sys.stderr)
    return copy.deepcopy(DEFAULT_EXAMPLE)


def make_message(template, index, now_iso):
    """Copie du modele avec un event_id neuf et l'horodatage actuel."""
    msg = copy.deepcopy(template)
    msg["event_id"] = str(uuid.uuid4())
    msg["timestamp_utc"] = now_iso
    if "seq" in msg:
        msg["seq"] = index
    return msg


def main():
    ap = argparse.ArgumentParser(description="Producteur de test EcoStream")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default="environment.raw")
    ap.add_argument("--file", default=os.path.join("schemas", "example_measurement_v1.json"))
    ap.add_argument("--count", type=int, default=1)
    ap.add_argument("--interval", type=float, default=0.0, help="secondes entre deux envois")
    args = ap.parse_args()

    from confluent_kafka import Producer

    template = load_template(args.file)
    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all"})
    results = {"ok": 0, "error": 0}

    def delivery(err, msg):
        if err:
            results["error"] += 1
            print("ECHEC : %s" % err, file=sys.stderr)
        else:
            results["ok"] += 1
            print("envoye -> %s partition %d offset %d" % (msg.topic(), msg.partition(), msg.offset()))

    for i in range(args.count):
        now = iso_now()
        msg = make_message(template, i, now)
        producer.produce(
            args.topic,
            key=str(msg.get("station_id", "")).encode("utf-8"),   # cle = station_id
            value=json.dumps(msg).encode("utf-8"),
            headers=[("ingestion_ts_utc", now.encode("utf-8"))],
            on_delivery=delivery,
        )
        producer.poll(0)
        if args.interval and i < args.count - 1:
            time.sleep(args.interval)

    remaining = producer.flush(15)
    if remaining:
        print("ERREUR : %d message(s) non confirmes (Kafka joignable sur %s ?)" % (remaining, args.bootstrap),
              file=sys.stderr)
    print("bilan : %d envoye(s), %d echec(s)" % (results["ok"], results["error"] + remaining))
    sys.exit(0 if results["error"] == 0 and remaining == 0 else 1)


if __name__ == "__main__":
    main()

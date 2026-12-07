"""
EcoStream - rejeu d'un topic Kafka (M3) - R3

Relit un topic depuis le debut (ou depuis une date) avec un groupe de consommateurs,
affiche les messages et un bilan : nombre de messages, par station, doublons d'event_id.

Exemples (depuis la racine du depot, Kafka demarre) :
    python infra/replay.py                                   # tout environment.raw
    python infra/replay.py --from 2026-12-07T10:00:00Z       # a partir d'une date (UTC)
    python infra/replay.py --topic environment.alerts --out rejeu_alertes.jsonl
    python infra/replay.py --quiet                           # bilan seulement

Le script ne valide jamais ses offsets (enable.auto.commit = false) et se positionne
lui-meme au debut ou a la date demandee : on peut le relancer autant de fois qu'on veut,
il relit toujours la meme chose. Il s'arrete apres --idle secondes sans nouveau message.
"""
import argparse
import json
import os
import sys
import time
from collections import Counter
from datetime import datetime, timezone


def parse_date_ms(text):
    """'2026-12-07T10:00:00Z' (ou sans fuseau = UTC) -> millisecondes depuis 1970."""
    dt = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def decode_headers(headers):
    """Liste [(cle, octets)] de confluent-kafka -> dict {cle: texte}."""
    out = {}
    for key, value in headers or []:
        out[key] = value.decode("utf-8", "replace") if isinstance(value, (bytes, bytearray)) else value
    return out


class ReplayStats:
    """Bilan du rejeu : utile pour M9 (doublons, repartition par station)."""

    def __init__(self):
        self.total = 0
        self.invalid_json = 0
        self.by_station = Counter()
        self.by_partition = Counter()
        self.event_ids = Counter()
        self.first_ts = None
        self.last_ts = None

    def add(self, partition, value_text):
        self.total += 1
        self.by_partition[partition] += 1
        try:
            msg = json.loads(value_text)
        except (ValueError, TypeError):
            self.invalid_json += 1
            return None
        if not isinstance(msg, dict):
            self.invalid_json += 1
            return None
        self.by_station[msg.get("station_id", "?")] += 1
        if msg.get("event_id"):
            self.event_ids[msg["event_id"]] += 1
        ts = msg.get("timestamp_utc")
        if isinstance(ts, str):
            self.first_ts = ts if self.first_ts is None or ts < self.first_ts else self.first_ts
            self.last_ts = ts if self.last_ts is None or ts > self.last_ts else self.last_ts
        return msg

    @property
    def duplicates(self):
        """Nombre de messages en trop (un event_id vu 3 fois compte pour 2 doublons)."""
        return sum(n - 1 for n in self.event_ids.values() if n > 1)

    def report(self):
        lines = [
            "== Bilan du rejeu ==",
            "messages lus       : %d" % self.total,
            "JSON invalides     : %d" % self.invalid_json,
            "doublons event_id  : %d" % self.duplicates,
            "par station        : %s" % dict(sorted(self.by_station.items())),
            "par partition      : %s" % dict(sorted(self.by_partition.items())),
            "periode (timestamp_utc) : %s -> %s" % (self.first_ts, self.last_ts),
        ]
        return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description="Rejeu d'un topic Kafka EcoStream")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default="environment.raw")
    ap.add_argument("--group", default="replay-" + datetime.now().strftime("%Y%m%d-%H%M%S"),
                    help="groupe de consommateurs (nouveau par defaut)")
    ap.add_argument("--from", dest="from_date", help="date de debut ISO 8601 UTC, ex. 2026-12-07T10:00:00Z")
    ap.add_argument("--max", type=int, default=0, help="nombre max de messages (0 = tous)")
    ap.add_argument("--idle", type=float, default=5.0, help="arret apres N s sans message")
    ap.add_argument("--out", help="fichier .jsonl ou ecrire les messages relus")
    ap.add_argument("--quiet", action="store_true", help="n'afficher que le bilan")
    args = ap.parse_args()

    from confluent_kafka import Consumer, KafkaError, OFFSET_BEGINNING, OFFSET_END

    from_ms = parse_date_ms(args.from_date) if args.from_date else None

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    def on_assign(c, partitions):
        if from_ms is None:
            for p in partitions:
                p.offset = OFFSET_BEGINNING
        else:
            for p in partitions:
                p.offset = from_ms
            partitions = c.offsets_for_times(partitions, timeout=10)
            for p in partitions:
                if p.offset < 0:          # aucun message apres cette date
                    p.offset = OFFSET_END
        c.assign(partitions)
        print("[rejeu] %s, groupe %s, partitions %s, depuis %s"
              % (args.topic, args.group, [p.partition for p in partitions],
                 args.from_date or "le debut"), file=sys.stderr)

    consumer.subscribe([args.topic], on_assign=on_assign)
    stats = ReplayStats()
    out = open(args.out, "w", encoding="utf-8") if args.out else None
    last_activity = time.time()

    try:
        while True:
            if args.max and stats.total >= args.max:
                break
            msg = consumer.poll(1.0)
            if msg is None:
                if time.time() - last_activity > args.idle:
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    print("ERREUR : le topic %s n'existe pas (lancer infra/create_topics)" % args.topic,
                          file=sys.stderr)
                    break
                print("ERREUR Kafka : %s" % msg.error(), file=sys.stderr)
                continue

            last_activity = time.time()
            value = msg.value().decode("utf-8", "replace") if msg.value() is not None else ""
            key = msg.key().decode("utf-8", "replace") if msg.key() is not None else None
            headers = decode_headers(msg.headers())
            parsed = stats.add(msg.partition(), value)

            if not args.quiet:
                summary = value if parsed is None else "%s %s %s=%s" % (
                    parsed.get("timestamp_utc"), parsed.get("event_id"),
                    "temperature_c", parsed.get("temperature_c"))
                print("p%d o%-6d cle=%-10s ingestion=%s | %s"
                      % (msg.partition(), msg.offset(), key, headers.get("ingestion_ts_utc", "-"), summary))
            if out:
                out.write(json.dumps({
                    "partition": msg.partition(), "offset": msg.offset(), "key": key,
                    "kafka_timestamp_ms": msg.timestamp()[1], "headers": headers,
                    "value": parsed if parsed is not None else value,
                }, ensure_ascii=False) + "\n")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        if out:
            out.close()

    print(stats.report())


if __name__ == "__main__":
    main()

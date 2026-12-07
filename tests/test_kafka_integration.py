"""Tests d'integration Kafka (M10). Ignores automatiquement si Kafka n'est pas joignable.

Prerequis : Kafka demarre + topics crees (infra/create_topics.*).
Le test raw -> clean demande aussi le consommateur de R4 en marche (TEST_CLEAN=1).

Lancer :  python -m pytest -m integration -v
"""
import json
import os
import sys
import time
import uuid

import pytest

pytestmark = pytest.mark.integration
ck = pytest.importorskip("confluent_kafka")
from confluent_kafka.admin import AdminClient  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "infra"))
from produce_example import DEFAULT_EXAMPLE, make_message, iso_now, load_template   # noqa: E402

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
RAW = os.environ.get("KAFKA_TOPIC_RAW", "environment.raw")
CLEAN = os.environ.get("KAFKA_TOPIC_CLEAN", "environment.clean")
CLEAN_TIMEOUT_S = float(os.environ.get("CLEAN_TIMEOUT_S", "30"))


@pytest.fixture(scope="module")
def admin():
    a = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        md = a.list_topics(timeout=5)
    except ck.KafkaException:
        pytest.skip("Kafka non joignable sur %s" % BOOTSTRAP)
    missing = [t for t in (RAW, CLEAN) if t not in md.topics]
    if missing:
        pytest.fail("topics absents %s : lancer infra/create_topics" % missing)
    return md


def produce_one(msg):
    """Envoie un message (cle = station_id) et renvoie (partition, offset)."""
    result = {}
    p = ck.Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
    p.produce(RAW, key=msg["station_id"].encode(), value=json.dumps(msg).encode(),
              headers=[("ingestion_ts_utc", iso_now().encode())],
              on_delivery=lambda err, m: result.update(err=err, partition=m.partition(), offset=m.offset()))
    assert p.flush(10) == 0, "message non confirme par Kafka"
    assert result.get("err") is None, result.get("err")
    return result["partition"], result["offset"]


def new_consumer():
    return ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "test-" + uuid.uuid4().hex,
                        "enable.auto.commit": False, "auto.offset.reset": "earliest"})


def test_message_ecrit_puis_relu_dans_raw(admin):
    """Ce qu'on ecrit dans environment.raw se relit a l'offset annonce (base du rejeu)."""
    msg = make_message(load_template(os.path.join(ROOT, "schemas", "example_measurement_v1.json")),
                       0, iso_now())
    partition, offset = produce_one(msg)

    c = new_consumer()
    c.assign([ck.TopicPartition(RAW, partition, offset)])
    got = c.poll(10)
    c.close()
    assert got is not None and got.error() is None
    assert json.loads(got.value())["event_id"] == msg["event_id"]
    assert got.key().decode() == msg["station_id"]
    assert dict(got.headers())["ingestion_ts_utc"]


def test_meme_station_meme_partition(admin):
    """Cle = station_id : tous les messages d'une station vont dans la meme partition (ordre garanti)."""
    partitions = {produce_one(make_message(DEFAULT_EXAMPLE, i, iso_now()))[0] for i in range(5)}
    assert len(partitions) == 1


@pytest.mark.skipif(os.environ.get("TEST_CLEAN") != "1",
                    reason="consommateur R4 requis : lancer avec TEST_CLEAN=1 quand il tourne")
def test_raw_vers_clean(admin):
    """1 message dans environment.raw -> doit ressortir dans environment.clean (consommateur R4 actif).

    Active seulement si TEST_CLEAN=1 :
        PowerShell : $env:TEST_CLEAN="1"; python -m pytest -m integration -v
    """
    c = new_consumer()
    # Se placer a la fin actuelle de clean AVANT d'envoyer, pour ne lire que la suite
    md = admin.topics[CLEAN]
    tps = []
    for pid in md.partitions:
        _, high = c.get_watermark_offsets(ck.TopicPartition(CLEAN, pid), timeout=5)
        tps.append(ck.TopicPartition(CLEAN, pid, high))
    c.assign(tps)

    msg = make_message(DEFAULT_EXAMPLE, 0, iso_now())
    produce_one(msg)

    deadline = time.time() + CLEAN_TIMEOUT_S
    found = False
    while time.time() < deadline and not found:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        try:
            found = json.loads(m.value()).get("event_id") == msg["event_id"]
        except ValueError:
            pass
    c.close()
    assert found, ("event_id %s absent de %s apres %.0f s : le consommateur de R4 tourne-t-il ?"
                   % (msg["event_id"], CLEAN, CLEAN_TIMEOUT_S))

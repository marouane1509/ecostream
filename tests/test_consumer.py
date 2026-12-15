"""Tests de streaming/consumer.py sans Kafka (faux messages). Lancer depuis le dossier ecostream :
    python -m pytest tests/test_consumer.py -v
Le test avec un vrai Kafka est test_raw_vers_clean dans tests/test_kafka_integration.py (TEST_CLEAN=1).
"""

import json
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path

from streaming.consumer import lire_entete, message_rejet, traiter_message
from streaming.pipeline import Pipeline

EXEMPLE = json.loads((Path(__file__).resolve().parent.parent / "schemas" / "example_measurement_v1.json")
                     .read_text(encoding="utf-8"))


class FauxMessage:
    """Imite un message confluent_kafka : value(), key(), headers(), topic(), partition(), offset()."""

    def __init__(self, valeur, cle, entetes=None, partition=0, offset=0):
        self._valeur, self._cle, self._entetes = valeur, cle, entetes
        self._partition, self._offset = partition, offset

    def topic(self):
        return "environment.raw"

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return self._valeur

    def key(self):
        return self._cle

    def headers(self):
        return self._entetes


def message_du_moment(**modifs):
    """L'exemple du contrat avec un event_id neuf et l'heure actuelle (comme infra/produce_example.py)."""
    mesure = dict(EXEMPLE, event_id=str(uuid.uuid4()),
                  timestamp_utc=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    mesure.update(modifs)
    return mesure


class TestConsumer(unittest.TestCase):

    def setUp(self):
        self.pipeline = Pipeline()

    def envoyer(self, mesure, cle=b"station01", entetes=None):
        return traiter_message(self.pipeline, FauxMessage(json.dumps(mesure).encode(), cle, entetes))

    def test_message_accepte(self):
        mesure = message_du_moment()
        cle, valeur, code = self.envoyer(mesure, entetes=[("ingestion_ts_utc", b"2026-12-07T15:00:00.000Z")])
        self.assertIsNone(code)
        self.assertEqual(cle, b"station01")
        clean = json.loads(valeur)
        self.assertEqual(clean["event_id"], mesure["event_id"])
        self.assertEqual(clean["ingestion_ts_utc"], "2026-12-07T15:00:00.000Z")
        self.assertEqual(clean["window_1min"]["temperature_c"]["n"], 1)

    def test_sans_entete_ingestion(self):
        _, valeur, code = self.envoyer(message_du_moment())
        self.assertIsNone(code)
        self.assertIsNone(json.loads(valeur)["ingestion_ts_utc"])

    def test_rejet_doublon(self):
        mesure = message_du_moment()
        self.envoyer(mesure)
        self.assertEqual(self.envoyer(mesure), (None, None, "doublon"))

    def test_rejet_json_invalide(self):
        resultat = traiter_message(self.pipeline, FauxMessage(b"\xff pas du json", b"station01"))
        self.assertEqual(resultat, (None, None, "json_invalide"))

    def test_cle_illisible(self):
        _, _, code = self.envoyer(message_du_moment(), cle=b"\xffstation01")
        self.assertEqual(code, "station_incoherente")

    def test_cle_absente(self):
        _, _, code = self.envoyer(message_du_moment(), cle=None)
        self.assertEqual(code, "station_incoherente")

    def test_lire_entete(self):
        self.assertEqual(lire_entete([("a", b"1"), ("ingestion_ts_utc", b"x")], "ingestion_ts_utc"), "x")
        self.assertIsNone(lire_entete(None, "ingestion_ts_utc"))
        self.assertIsNone(lire_entete([("ingestion_ts_utc", None)], "ingestion_ts_utc"))

    # ---------- message publié dans environment.rejects (contrat, section 12) ----------
    def test_message_rejet(self):
        brut = FauxMessage(b"\xff pas du json", b"station01", partition=1, offset=42)
        _, _, code = traiter_message(self.pipeline, brut)
        cle, valeur = message_rejet(brut, code, maintenant=datetime(2026, 12, 15, 17, 0, tzinfo=timezone.utc))
        self.assertEqual(cle, b"station01")
        self.assertEqual(json.loads(valeur), {
            "schema_version": "1.1",
            "reject_id": "environment.raw:1:42",
            "code": "json_invalide",
            "station_id": "station01",
            "raw_topic": "environment.raw",
            "raw_partition": 1,
            "raw_offset": 42,
            "rejected_ts_utc": "2026-12-15T17:00:00.000Z",
        })

    def test_message_rejet_meme_id_au_rejeu(self):
        # Même message brut (même partition et offset) rejeté deux fois -> même reject_id -> une seule ligne en base.
        brut = FauxMessage(b"{}", b"station01", partition=0, offset=7)
        premier = json.loads(message_rejet(brut, "schema_invalide")[1])
        second = json.loads(message_rejet(brut, "schema_invalide")[1])
        self.assertEqual(premier["reject_id"], second["reject_id"])

    def test_message_rejet_cle_absente(self):
        cle, valeur = message_rejet(FauxMessage(b"{}", None), "station_incoherente")
        self.assertEqual(cle, b"")
        self.assertIsNone(json.loads(valeur)["station_id"])

    def test_message_rejet_doublon(self):
        mesure = message_du_moment()
        self.envoyer(mesure)
        brut = FauxMessage(json.dumps(mesure).encode(), b"station01", offset=1)
        _, _, code = traiter_message(self.pipeline, brut)
        self.assertEqual(json.loads(message_rejet(brut, code)[1])["code"], "doublon")


if __name__ == "__main__":
    unittest.main()

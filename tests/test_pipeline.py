"""Tests de streaming/pipeline.py. Lancer depuis le dossier ecostream :
    python -m unittest discover -s tests -v
"""

import json
import unittest
from datetime import datetime, timezone
from pathlib import Path

from streaming.pipeline import Pipeline

EXEMPLE = Path(__file__).resolve().parent.parent / "schemas" / "example_measurement_v1.json"
MAINTENANT = datetime(2026, 12, 2, 14, 3, 10, tzinfo=timezone.utc)  # 5 s après l'exemple

CHAMPS_CLEAN = {
    "schema_version", "event_id", "station_id", "timestamp_utc", "ingestion_ts_utc",
    "processed_ts_utc", "temperature_c", "humidity_pct", "pressure_hpa", "pm25_ugm3",
    "source", "quality_flag", "suspect_fields", "window_1min", "window_5min",
}


def message(**changements):
    """L'exemple du contrat, avec quelques champs modifiés, en texte JSON."""
    mesure = json.loads(EXEMPLE.read_text(encoding="utf-8"))
    mesure.update(changements)
    return json.dumps(mesure)


class TestPipeline(unittest.TestCase):

    def setUp(self):
        self.pipeline = Pipeline()

    def traiter(self, brut, cle="station01", ingestion=None):
        return self.pipeline.traiter(brut, cle, ingestion, MAINTENANT)

    def test_message_accepte_au_format_clean(self):
        clean, code = self.traiter(message(), ingestion="2026-12-02T14:03:05.412Z")
        self.assertIsNone(code)
        self.assertEqual(set(clean), CHAMPS_CLEAN)
        self.assertEqual(clean["quality_flag"], "ok")
        self.assertEqual(clean["suspect_fields"], [])
        self.assertEqual(clean["ingestion_ts_utc"], "2026-12-02T14:03:05.412Z")
        self.assertEqual(clean["processed_ts_utc"], "2026-12-02T14:03:10.000+00:00")
        self.assertEqual(clean["window_1min"]["temperature_c"]["n"], 1)

    def test_entete_ingestion_absent_ou_illisible(self):
        clean, _ = self.traiter(message())
        self.assertIsNone(clean["ingestion_ts_utc"])
        clean, _ = self.traiter(message(event_id="7c1d2e3f-4a5b-4c6d-8e7f-9a0b1c2d3e4f"), ingestion="hier")
        self.assertIsNone(clean["ingestion_ts_utc"])

    def test_suspect(self):
        clean, _ = self.traiter(message(temperature_c=50))
        self.assertEqual(clean["quality_flag"], "suspect")
        self.assertEqual(clean["suspect_fields"], ["temperature_c"])

    def test_doublon(self):
        self.traiter(message())
        clean, code = self.traiter(message())
        self.assertIsNone(clean)
        self.assertEqual(code, "doublon")

    def test_retard_excessif(self):
        self.traiter(message())
        clean, code = self.traiter(message(event_id="7c1d2e3f-4a5b-4c6d-8e7f-9a0b1c2d3e4f",
                                           timestamp_utc="2026-12-02T14:01:00Z"))
        self.assertEqual(code, "retard_excessif")

    def test_tous_les_codes_sont_comptes(self):
        self.traiter("pas du json")                                      # json_invalide
        self.traiter(message(source="autre"))                            # schema_invalide
        self.traiter(message(), cle="station02")                         # station_incoherente
        self.traiter(message(temperature_c=90))                          # valeur_impossible
        self.traiter(message(timestamp_utc="2026-12-02T15:00:00Z"))      # horodatage_futur
        self.traiter(message())                                          # accepté
        self.traiter(message())                                          # doublon
        self.traiter(message(event_id="7c1d2e3f-4a5b-4c6d-8e7f-9a0b1c2d3e4f",
                             timestamp_utc="2026-12-02T14:01:00Z"))      # retard_excessif
        c = self.pipeline.compteurs
        self.assertEqual(c["recus"], 8)
        self.assertEqual(c["acceptes"], 1)
        for code in ("json_invalide", "schema_invalide", "station_incoherente", "valeur_impossible",
                     "horodatage_futur", "doublon", "retard_excessif"):
            self.assertEqual(c[code], 1, code)

    def test_resume(self):
        self.traiter(message())
        self.traiter(message())
        self.assertEqual(self.pipeline.resume(), "reçus=2, acceptés=1, rejetés={'doublon': 1}")


if __name__ == "__main__":
    unittest.main()

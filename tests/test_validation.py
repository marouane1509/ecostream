"""Tests de streaming/validation.py. Lancer depuis le dossier ecostream :
    python -m unittest discover -s tests -v
"""

import json
import unittest
from datetime import datetime, timezone
from pathlib import Path

from streaming.validation import calculer_qualite, valider

EXEMPLE = Path(__file__).resolve().parent.parent / "schemas" / "example_measurement_v1.json"
MAINTENANT = datetime(2026, 12, 2, 14, 3, 10, tzinfo=timezone.utc)  # 5 s après l'exemple


def message(**changements):
    """L'exemple du contrat, avec quelques champs modifiés, en texte JSON."""
    mesure = json.loads(EXEMPLE.read_text(encoding="utf-8"))
    mesure.update(changements)
    return json.dumps(mesure)


class TestValider(unittest.TestCase):

    def verifier_rejet(self, brut, code_attendu, cle="station01"):
        mesure, code = valider(brut, cle, MAINTENANT)
        self.assertIsNone(mesure)
        self.assertEqual(code, code_attendu)

    def test_exemple_du_contrat_accepte(self):
        mesure, code = valider(message(), "station01", MAINTENANT)
        self.assertIsNone(code)
        self.assertEqual(mesure["station_id"], "station01")

    def test_octets_acceptes(self):
        mesure, code = valider(message().encode("utf-8"), "station01", MAINTENANT)
        self.assertIsNone(code)

    def test_json_invalide(self):
        self.verifier_rejet("{pas du json", "json_invalide")
        self.verifier_rejet(None, "json_invalide")
        self.verifier_rejet(b"\xff\xfe", "json_invalide")
        self.verifier_rejet("[" * 100000, "json_invalide")

    def test_schema_invalide(self):
        sans_source = json.loads(message())
        del sans_source["source"]
        self.verifier_rejet(json.dumps(sans_source), "schema_invalide")
        self.verifier_rejet(message(vent=3), "schema_invalide")
        self.verifier_rejet(message(schema_version="2.0"), "schema_invalide")
        self.verifier_rejet(message(event_id="abc"), "schema_invalide")
        self.verifier_rejet(message(station_id="station1"), "schema_invalide")
        self.verifier_rejet(message(timestamp_utc="2026-12-02 14:03:05"), "schema_invalide")
        self.verifier_rejet(message(timestamp_utc="2026-13-02T14:03:05Z"), "schema_invalide")
        self.verifier_rejet(message(temperature_c="21"), "schema_invalide")
        self.verifier_rejet(message(temperature_c=True), "schema_invalide")
        self.verifier_rejet(message(source="autre"), "schema_invalide")
        self.verifier_rejet("[1, 2]", "schema_invalide")
        self.verifier_rejet('{"temperature_c": NaN}', "schema_invalide")

    def test_nan_dans_un_message_complet(self):
        brut = message().replace('"temperature_c": 7.4', '"temperature_c": NaN')
        self.verifier_rejet(brut, "schema_invalide")

    def test_station_incoherente(self):
        self.verifier_rejet(message(), "station_incoherente", cle="station02")

    def test_valeur_impossible(self):
        self.verifier_rejet(message(temperature_c=90), "valeur_impossible")
        self.verifier_rejet(message(humidity_pct=-1), "valeur_impossible")
        self.verifier_rejet(message(pressure_hpa=5200), "valeur_impossible")
        self.verifier_rejet(message(pressure_hpa=-1), "valeur_impossible")
        self.verifier_rejet(message(pm25_ugm3=-0.5), "valeur_impossible")

    def test_limites_incluses(self):
        mesure, code = valider(message(temperature_c=85, humidity_pct=0), "station01", MAINTENANT)
        self.assertIsNone(code)

    def test_horodatage_futur(self):
        self.verifier_rejet(message(timestamp_utc="2026-12-02T14:04:00Z"), "horodatage_futur")
        mesure, code = valider(message(timestamp_utc="2026-12-02T14:03:30+00:00"), "station01", MAINTENANT)
        self.assertIsNone(code)


class TestCalculerQualite(unittest.TestCase):

    def qualite(self, **changements):
        mesure, _ = valider(message(**changements), "station01", MAINTENANT)
        return calculer_qualite(mesure)

    def test_ok(self):
        self.assertEqual(self.qualite(), ("ok", []))  # l'exemple : température seule (ESP1)

    def test_pm25_null_reste_ok(self):
        self.assertEqual(self.qualite(pm25_ugm3=None), ("ok", []))

    def test_une_seule_mesure_suffit(self):
        self.assertEqual(self.qualite(temperature_c=None, humidity_pct=12.0), ("ok", []))
        self.assertEqual(self.qualite(temperature_c=None, pressure_hpa=2250.0), ("ok", []))

    def test_trois_mesures_ensemble(self):
        self.assertEqual(self.qualite(humidity_pct=12.0, pressure_hpa=2250.0), ("ok", []))

    def test_missing(self):
        self.assertEqual(self.qualite(temperature_c=None), ("missing", []))

    def test_limites_normales_incluses(self):
        self.assertEqual(self.qualite(temperature_c=-1, humidity_pct=15, pressure_hpa=2000), ("ok", []))

    def test_suspect(self):
        self.assertEqual(self.qualite(temperature_c=50, pm25_ugm3=600),
                         ("suspect", ["temperature_c", "pm25_ugm3"]))

    def test_pression_atmospherique_suspecte(self):
        self.assertEqual(self.qualite(temperature_c=None, pressure_hpa=1013.0),
                         ("suspect", ["pressure_hpa"]))

    def test_missing_passe_avant_suspect(self):
        self.assertEqual(self.qualite(temperature_c=None, pm25_ugm3=600),
                         ("missing", ["pm25_ugm3"]))


if __name__ == "__main__":
    unittest.main()

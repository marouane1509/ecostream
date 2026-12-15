"""Tests du simulateur station02 (esp32/simulator/simulator.py), sans broker MQTT.
Lancer depuis le dossier ecostream :  python -m pytest tests/test_simulator.py -v
"""

import json
import random
import unittest
from datetime import datetime, timezone

from esp32.simulator.simulator import GRAINE, GRANDEURS, fabriquer_message
from streaming.validation import calculer_qualite, valider

MAINTENANT = datetime(2026, 12, 9, 11, 0, 0, tzinfo=timezone.utc)


class TestSimulateur(unittest.TestCase):

    def test_message_accepte_par_le_consommateur(self):
        message = fabriquer_message(random.Random(GRAINE), MAINTENANT)
        mesure, code = valider(json.dumps(message), "station02", MAINTENANT)
        self.assertIsNone(code)
        self.assertEqual(calculer_qualite(mesure), ("ok", []))

    def test_1000_mesures_dans_les_plages_normales(self):
        hasard = random.Random(GRAINE)
        for _ in range(1000):
            message = fabriquer_message(hasard, MAINTENANT)
            for grandeur, regle in GRANDEURS.items():
                minimum, maximum = regle["plage"]
                self.assertTrue(minimum <= message[grandeur] <= maximum, (grandeur, message[grandeur]))

    def test_meme_graine_meme_serie(self):
        def serie():
            hasard = random.Random(GRAINE)
            return [[fabriquer_message(hasard, MAINTENANT)[g] for g in GRANDEURS] for _ in range(20)]
        self.assertEqual(serie(), serie())

    def test_event_id_different_a_chaque_mesure(self):
        hasard = random.Random(GRAINE)
        ids = {fabriquer_message(hasard, MAINTENANT)["event_id"] for _ in range(100)}
        self.assertEqual(len(ids), 100)

    def test_dix_champs_exactement(self):
        message = fabriquer_message(random.Random(GRAINE), MAINTENANT)
        self.assertEqual(len(message), 10)
        self.assertEqual(message["station_id"], "station02")
        self.assertEqual(message["timestamp_utc"], "2026-12-09T11:00:00.000+00:00")


if __name__ == "__main__":
    unittest.main()

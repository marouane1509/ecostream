"""Tests de streaming/windows.py. Lancer depuis le dossier ecostream :
    python -m unittest discover -s tests -v
"""

import unittest
from datetime import datetime, timedelta, timezone

from streaming.windows import FenetresGlissantes

DEPART = datetime(2026, 12, 2, 14, 0, 0, tzinfo=timezone.utc)


def mesure(secondes, temperature=20.0, station="station01", humidite=45.0, pression=1013.0):
    """Une mesure validée, prise « secondes » après DEPART."""
    heure = DEPART + timedelta(seconds=secondes)
    return {
        "event_id": f"00000000-0000-4000-8000-{secondes:012d}",
        "schema_version": "1.1",
        "station_id": station,
        "timestamp_utc": heure.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "temperature_c": temperature,
        "humidity_pct": humidite,
        "pressure_hpa": pression,
        "pm25_ugm3": None,
        "source": "synthetic",
        "quality_flag": "ok",
    }


class TestFenetres(unittest.TestCase):

    def setUp(self):
        self.fenetres = FenetresGlissantes()

    def ajouter(self, *args, **kwargs):
        resultat, code = self.fenetres.ajouter(mesure(*args, **kwargs))
        self.assertIsNone(code)
        return resultat

    def test_premiere_mesure(self):
        resultat = self.ajouter(0, temperature=21.0)
        stats = resultat["window_1min"]["temperature_c"]
        self.assertEqual(stats, {"n": 1, "mean": 21.0, "min": 21.0, "max": 21.0, "std": 0.0})
        self.assertEqual(resultat["window_1min"]["duration_s"], 60)
        self.assertEqual(resultat["window_5min"]["duration_s"], 300)

    def test_une_mesure_toutes_les_3_secondes(self):
        for numero in range(20):
            resultat = self.ajouter(numero * 3)
        self.assertEqual(resultat["window_1min"]["temperature_c"]["n"], 20)
        resultat = self.ajouter(60)  # la mesure de 0 s sort de la fenêtre 1 min
        self.assertEqual(resultat["window_1min"]["temperature_c"]["n"], 20)
        self.assertEqual(resultat["window_5min"]["temperature_c"]["n"], 21)

    def test_moyenne_min_max_ecart_type(self):
        self.ajouter(0, temperature=20.0)
        resultat = self.ajouter(10, temperature=22.0)
        stats = resultat["window_1min"]["temperature_c"]
        self.assertEqual(stats["n"], 2)
        self.assertAlmostEqual(stats["mean"], 21.0)
        self.assertEqual((stats["min"], stats["max"]), (20.0, 22.0))
        self.assertAlmostEqual(stats["std"], 1.0)

    def test_limite_de_la_fenetre(self):
        self.ajouter(0, temperature=10.0)
        resultat = self.ajouter(60, temperature=30.0)  # 0 s est exclu de (0 ; 60]
        self.assertEqual(resultat["window_1min"]["temperature_c"]["n"], 1)
        self.assertEqual(resultat["window_5min"]["temperature_c"]["n"], 2)

    def test_valeurs_null_exclues(self):
        self.ajouter(0, temperature=20.0)
        resultat = self.ajouter(3, temperature=None)
        self.assertEqual(resultat["window_1min"]["temperature_c"]["n"], 1)
        self.assertEqual(resultat["window_1min"]["humidity_pct"]["n"], 2)

    def test_aucune_valeur_donne_null(self):
        resultat = self.ajouter(0, temperature=None)
        self.assertIsNone(resultat["window_1min"]["temperature_c"])

    def test_retard_tolere_et_bien_place(self):
        self.ajouter(100, temperature=20.0)
        self.ajouter(130, temperature=40.0)
        resultat = self.ajouter(110, temperature=22.0)  # 20 s de retard : accepté
        stats = resultat["window_1min"]["temperature_c"]
        self.assertEqual(stats["n"], 2)                  # 100 et 110, pas 130 (plus tard)
        self.assertAlmostEqual(stats["mean"], 21.0)

    def test_retard_de_60_s_exactement_accepte(self):
        self.ajouter(200)
        self.ajouter(140)

    def test_retard_excessif(self):
        self.ajouter(200)
        resultat, code = self.fenetres.ajouter(mesure(139))
        self.assertIsNone(resultat)
        self.assertEqual(code, "retard_excessif")
        resultat = self.ajouter(201)                     # la mesure rejetée n'est pas gardée
        self.assertEqual(resultat["window_5min"]["temperature_c"]["n"], 2)

    def test_stations_independantes(self):
        self.ajouter(1000, station="station01")
        resultat = self.ajouter(0, station="station02")  # pas en retard : autre station
        self.assertEqual(resultat["window_5min"]["temperature_c"]["n"], 1)

    def test_memoire_bornee(self):
        for numero in range(1000):
            self.ajouter(numero * 3)
        # 360 s d'historique gardés -> au plus 121 mesures à 1 toutes les 3 s
        self.assertLessEqual(len(self.fenetres.historique["station01"]), 121)


if __name__ == "__main__":
    unittest.main()

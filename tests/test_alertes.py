"""Tests de streaming/alertes.py et du passage clean -> alerte dans le consommateur (sans Kafka).

Les premiers tests utilisent une fausse fonction de détection. Le dernier utilise la vraie
(ml/detection.py de R5) et est ignoré si ml/ n'est pas présent.
"""

import copy
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from streaming.alertes import Alertes, construire_alerte
from streaming.consumer import charger_alertes, chercher_alerte

RACINE = Path(__file__).resolve().parents[1]
EXEMPLE = json.loads((RACINE / "schemas" / "example_clean_v1.json").read_text(encoding="utf-8"))
SCHEMA = Draft202012Validator(json.loads((RACINE / "schemas" / "alert_v1.schema.json").read_text(encoding="utf-8")))
DEBUT = datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc)

RESULTAT = {"detector": "statistique", "field": "temperature_c", "value": 13.9,
            "score": 4.6, "threshold": 3.0, "message": "Température inhabituelle"}


def mesure(n, station="station02", temperature=7.0, secondes=None):
    """Message clean n°n de la station, toutes les 3 s à partir de DEBUT."""
    m = copy.deepcopy(EXEMPLE)
    instant = DEBUT + timedelta(seconds=3 * n if secondes is None else secondes)
    m["event_id"] = f"00000000-0000-4000-8000-{n:012d}"
    m["station_id"] = station
    m["timestamp_utc"] = instant.strftime("%Y-%m-%dT%H:%M:%SZ")
    m["temperature_c"], m["humidity_pct"], m["pressure_hpa"] = temperature, 12.5, 2250.0
    return m


class Detecteur:
    """Fausse fonction detecter : renvoie toujours `resultat` et garde une trace des appels."""

    def __init__(self, resultat=None):
        self.resultat = resultat
        self.appels = []

    def __call__(self, m, historique):
        self.appels.append((m["event_id"], [h["event_id"] for h in historique]))
        return self.resultat


def test_alerte_complete_et_conforme_au_contrat():
    alertes = Alertes(Detecteur(RESULTAT))
    m = mesure(1)
    alerte = alertes.traiter(m, detecte_a="2026-12-15T10:00:03.250Z")
    assert alerte["alert_id"] == m["event_id"] + ":statistique"
    assert (alerte["event_id"], alerte["station_id"], alerte["timestamp_utc"]) == \
        (m["event_id"], "station02", m["timestamp_utc"])
    assert alerte["detected_ts_utc"] == "2026-12-15T10:00:03.250Z"
    assert list(SCHEMA.iter_errors(alerte)) == []
    assert alertes.compteurs["alertes"] == 1


def test_mesure_normale_pas_d_alerte():
    alertes = Alertes(Detecteur(None))
    assert alertes.traiter(mesure(1)) is None
    assert alertes.compteurs == {"alertes": 0, "erreurs_detecteur": 0, "alertes_invalides": 0}


def test_historique_meme_station_sans_la_mesure_et_dans_l_ordre():
    detecteur = Detecteur(None)
    alertes = Alertes(detecteur)
    alertes.traiter(mesure(2))
    alertes.traiter(mesure(1))                       # arrivée en retard : remise à sa place
    alertes.traiter(mesure(3, station="station01"))  # autre station : jamais mélangée
    alertes.traiter(mesure(4))
    assert detecteur.appels[0] == (mesure(2)["event_id"], [])
    assert detecteur.appels[-1] == (mesure(4)["event_id"], [mesure(1)["event_id"], mesure(2)["event_id"]])


def test_historique_limite_a_5_minutes():
    detecteur = Detecteur(None)
    alertes = Alertes(detecteur)
    alertes.traiter(mesure(1, secondes=0))
    alertes.traiter(mesure(2, secondes=100))
    alertes.traiter(mesure(3, secondes=301))  # la mesure à 0 s sort de la fenêtre
    alertes.traiter(mesure(4, secondes=302))
    assert detecteur.appels[-1][1] == [mesure(2)["event_id"], mesure(3)["event_id"]]


def test_le_detecteur_ne_modifie_pas_ce_qui_est_publie():
    def detecteur_brouillon(m, historique):
        m["temperature_c"] = None
        return None
    valeur = json.dumps(mesure(1)).encode("utf-8")
    assert chercher_alerte(Alertes(detecteur_brouillon), valeur) is None
    assert json.loads(valeur)["temperature_c"] == 7.0


def test_erreur_du_detecteur_n_arrete_rien():
    def detecteur_en_panne(m, historique):
        raise ZeroDivisionError("panne")
    alertes = Alertes(detecteur_en_panne)
    assert alertes.traiter(mesure(1)) is None
    assert alertes.compteurs["erreurs_detecteur"] == 1
    assert alertes.historique("station02")  # la mesure est quand même gardée pour la suite


@pytest.mark.parametrize("resultat", [
    {"detector": "statistique", "field": "temperature_c"},          # clés manquantes
    dict(RESULTAT, detector="z_score"),                             # détecteur hors contrat
    dict(RESULTAT, score="élevé"),                                  # score qui n'est pas un nombre
])
def test_alerte_hors_contrat_ecartee(resultat):
    alertes = Alertes(Detecteur(resultat))
    assert alertes.traiter(mesure(1)) is None
    assert alertes.compteurs["alertes_invalides"] == 1


def test_message_par_defaut_si_le_detecteur_n_en_donne_pas():
    alerte = construire_alerte(mesure(1), dict(RESULTAT, message=None), "2026-12-15T10:00:03.250Z")
    assert alerte["message"].startswith("Température inhabituelle à station02")


def test_consommateur_cle_station_et_json():
    cle, valeur = chercher_alerte(Alertes(Detecteur(RESULTAT)), json.dumps(mesure(1)).encode("utf-8"))
    assert cle == b"station02"
    assert json.loads(valeur)["alert_id"].endswith(":statistique")


def test_vraie_detection_de_r5_sur_un_pic():
    detection = pytest.importorskip("ml.detection")
    if detection.DEFAULT_K is None:
        pytest.skip("ml/results/configuration.json absent")
    alertes = Alertes(detection.detecter)
    normales = [alertes.traiter(mesure(n, temperature=7.0 + 0.1 * (n % 3))) for n in range(40)]
    pic = alertes.traiter(mesure(40, temperature=14.9))
    assert normales == [None] * 40
    assert pic["detector"] == "statistique" and pic["field"] == "temperature_c" and pic["value"] == 14.9
    assert list(SCHEMA.iter_errors(pic)) == []


def test_consommateur_sans_detecteur_r5(monkeypatch, caplog):
    # Simule ml/ absent, même si un test précédent a déjà chargé la vraie fonction de R5.
    monkeypatch.setitem(__import__("sys").modules, "ml", None)
    monkeypatch.setitem(__import__("sys").modules, "ml.detection", None)
    assert charger_alertes() is None
    assert "aucune alerte" in caplog.text

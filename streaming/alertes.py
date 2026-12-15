"""Alertes temps réel : une mesure de environment.clean -> une alerte pour environment.alerts.

Pour chaque mesure acceptée, le consommateur appelle Alertes.traiter(). Cette classe :
  1. garde, pour chaque station, les mesures des 5 dernières minutes (temps de l'événement) ;
  2. appelle la fonction de détection de R5, detecter(mesure, historique_station) (ml/detection.py),
     qui renvoie None (mesure normale) ou un dict de 6 clés : detector, field, value, score, threshold, message ;
  3. complète ce résultat en alerte (alert_id, event_id, station_id, timestamp_utc, detected_ts_utc,
     schema_version) et la vérifie avec schemas/alert_v1.schema.json avant de la renvoyer.

alert_id = event_id + ":" + detector : la même mesure donne toujours le même alert_id. Après un rejeu,
une alerte publiée deux fois est donc reconnue comme doublon par le stockage (clé primaire alert_id).

Une erreur du détecteur ou une alerte non conforme au contrat est journalisée et comptée, mais n'arrête
jamais le consommateur : la mesure reste publiée dans environment.clean.

La fonction de détection est passée en paramètre : les tests utilisent une fausse fonction et
n'ont pas besoin de ml/.
"""

import json
import logging
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

from jsonschema import Draft202012Validator

from streaming.validation import lire_horodatage

FENETRE = timedelta(seconds=300)  # historique transmis au détecteur : 5 minutes (interface R5)
SCHEMA_ALERTE = Path(__file__).resolve().parents[1] / "schemas" / "alert_v1.schema.json"
CLES_RESULTAT = {"detector", "field", "value", "score", "threshold", "message"}
NOMS = {"temperature_c": "Température", "humidity_pct": "Humidité",
        "pressure_hpa": "Pression", "pm25_ugm3": "PM2.5"}

journal = logging.getLogger("alertes")


def heure_utc():
    """Heure actuelle au format du contrat, à la milliseconde : 2026-12-15T14:10:41.302Z."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def construire_alerte(mesure, resultat, detecte_a):
    """Complète le résultat du détecteur avec les champs de la mesure (contrat, section 11).

    Lève ValueError si le résultat n'a pas exactement les 6 clés convenues avec R5.
    """
    if not isinstance(resultat, dict) or set(resultat) != CLES_RESULTAT:
        raise ValueError(f"résultat du détecteur inattendu : {resultat!r}")
    message = resultat["message"]
    if not message:
        nom = NOMS.get(resultat["field"], "Mesure")
        message = (f"{nom} inhabituelle à {mesure['station_id']} : {resultat['value']} "
                   f"(score {resultat['score']}, seuil {resultat['threshold']})")
    return {
        "schema_version": "1.1",
        "alert_id": f"{mesure['event_id']}:{resultat['detector']}",
        "event_id": mesure["event_id"],
        "station_id": mesure["station_id"],
        "timestamp_utc": mesure["timestamp_utc"],
        "detected_ts_utc": detecte_a,
        "detector": resultat["detector"],
        "field": resultat["field"],
        "value": resultat["value"],
        "score": resultat["score"],
        "threshold": resultat["threshold"],
        "message": message,
    }


class Alertes:
    """Historique par station + appel du détecteur + vérification de l'alerte."""

    def __init__(self, detecter):
        self.detecter = detecter
        self.historiques = defaultdict(deque)  # station_id -> deque de (instant, mesure)
        self.plus_recent = {}                  # station_id -> instant de la mesure la plus récente
        self.validateur = Draft202012Validator(json.loads(SCHEMA_ALERTE.read_text(encoding="utf-8")))
        self.compteurs = {"alertes": 0, "erreurs_detecteur": 0, "alertes_invalides": 0}

    def historique(self, station_id):
        """Mesures précédentes de la station sur 5 minutes, de la plus ancienne à la plus récente."""
        return [mesure for _, mesure in sorted(self.historiques[station_id], key=lambda paire: paire[0])]

    def traiter(self, mesure, detecte_a=None):
        """Renvoie l'alerte (dict conforme à alert_v1) ou None, puis ajoute la mesure à l'historique."""
        station = mesure["station_id"]
        try:
            resultat = self.detecter(mesure, self.historique(station))
        except Exception:  # le détecteur ne doit jamais arrêter le consommateur
            self.compteurs["erreurs_detecteur"] += 1
            journal.exception("erreur du détecteur sur l'événement %s", mesure.get("event_id"))
            resultat = None
        self._memoriser(mesure)
        if resultat is None:
            return None

        try:
            alerte = construire_alerte(mesure, resultat, detecte_a or heure_utc())
            erreur = next(iter(self.validateur.iter_errors(alerte)), None)
        except (ValueError, KeyError, TypeError) as exc:
            alerte, erreur = None, exc
        if erreur is not None:
            self.compteurs["alertes_invalides"] += 1
            journal.warning("alerte non conforme au contrat pour %s : %s", mesure.get("event_id"),
                            getattr(erreur, "message", erreur))
            return None
        self.compteurs["alertes"] += 1
        return alerte

    def _memoriser(self, mesure):
        station = mesure["station_id"]
        instant = lire_horodatage(mesure["timestamp_utc"])
        historique = self.historiques[station]
        historique.append((instant, mesure))
        recent = max(instant, self.plus_recent.get(station, instant))
        self.plus_recent[station] = recent
        # On oublie ce qui sort de la fenêtre de 5 minutes, en partant de la mesure la plus récente.
        while historique and historique[0][0] <= recent - FENETRE:
            historique.popleft()

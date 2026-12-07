"""Contrôles qualité d'un message de mesure (M4).

Applique le contrat de données v1.1 (voir schemas/README.md, sections 2 à 5 et 8).
Fonctions sans état : elles ne gardent rien en mémoire entre deux messages.
Les doublons et les retards sont traités ailleurs (ils ont besoin de mémoire).
"""

import json
import math
import re
from datetime import datetime, timedelta, timezone

# ---------------------------------------------------------------------------
# 1. Les règles du contrat (tout est ici : si le contrat change, on change ici)
# ---------------------------------------------------------------------------

SCHEMA_VERSION = "1.1"

CHAMPS = (
    "event_id", "schema_version", "station_id", "timestamp_utc",
    "temperature_c", "humidity_pct", "pressure_hpa", "pm25_ugm3",
    "source", "quality_flag",
)

MESURES = ("temperature_c", "humidity_pct", "pressure_hpa", "pm25_ugm3")

# Si aucune de ces trois mesures n'a de valeur -> quality_flag = "missing" (pm25 null est normal).
# Une seule valeur suffit : chaque ESP32 de station01 n'envoie que sa grandeur (contrat, section 2).
MESURES_PRINCIPALES = ("temperature_c", "humidity_pct", "pressure_hpa")

# Niveau 1 : hors de ces plages, la valeur est impossible -> message rejeté.
# (minimum, maximum) ; None = pas de limite de ce côté.
PLAGES_IMPOSSIBLES = {
    "temperature_c": (-40, 85),
    "humidity_pct": (0, 100),
    "pressure_hpa": (0, 5000),        # hPa ; 1 bar = 1000 hPa
    "pm25_ugm3": (0, None),
}

# Niveau 2 : plage normale de chaque émulateur (donnée par le professeur).
# Hors de ces plages, la valeur est inhabituelle -> gardée, marquée "suspect".
PLAGES_NORMALES = {
    "temperature_c": (-1, 15),
    "humidity_pct": (10, 15),
    "pressure_hpa": (2000, 2500),     # 2 à 2,5 bar
    "pm25_ugm3": (None, 500),
}

SOURCES = ("sensor", "synthetic")
QUALITY_FLAGS = ("ok", "missing", "suspect")

AVANCE_MAX = timedelta(seconds=30)  # horodatage plus loin dans le futur -> rejet

FORMAT_EVENT_ID = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
FORMAT_STATION_ID = re.compile(r"station[0-9]{2}")
FORMAT_HORODATAGE = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|\+00:00)"
)

# ---------------------------------------------------------------------------
# 2. Petites fonctions d'aide
# ---------------------------------------------------------------------------


def hors_plage(valeur, minimum, maximum):
    """Vrai si la valeur sort de [minimum ; maximum] (None = pas de limite)."""
    if minimum is not None and valeur < minimum:
        return True
    if maximum is not None and valeur > maximum:
        return True
    return False


def est_un_nombre(valeur):
    """Vrai pour un vrai nombre fini (refuse true/false, NaN et l'infini)."""
    if isinstance(valeur, bool):
        return False
    return isinstance(valeur, (int, float)) and math.isfinite(valeur)


def lire_horodatage(texte):
    """Transforme '2026-12-02T14:03:05Z' en date UTC ; None si le format est mauvais."""
    if not isinstance(texte, str) or not FORMAT_HORODATAGE.fullmatch(texte):
        return None
    try:
        return datetime.fromisoformat(texte.replace("Z", "+00:00"))
    except ValueError:  # ex. mois 13 : le format est bon mais la date n'existe pas
        return None


def respecte_le_schema(message):
    """Vrai si le message a exactement les 10 champs, avec les bons types et formats."""
    if not isinstance(message, dict) or set(message) != set(CHAMPS):
        return False
    if message["schema_version"] != SCHEMA_VERSION:
        return False
    if not isinstance(message["event_id"], str) or not FORMAT_EVENT_ID.fullmatch(message["event_id"]):
        return False
    if not isinstance(message["station_id"], str) or not FORMAT_STATION_ID.fullmatch(message["station_id"]):
        return False
    if lire_horodatage(message["timestamp_utc"]) is None:
        return False
    for champ in MESURES:
        valeur = message[champ]
        if valeur is not None and not est_un_nombre(valeur):
            return False
    if message["source"] not in SOURCES or message["quality_flag"] not in QUALITY_FLAGS:
        return False
    return True


# ---------------------------------------------------------------------------
# 3. Les deux fonctions utilisées par le consommateur
# ---------------------------------------------------------------------------


def valider(brut, cle_kafka=None, maintenant=None):
    """Contrôle un message brut reçu de Kafka.

    brut       : le message tel que reçu (texte ou octets).
    cle_kafka  : la clé Kafka (station_id attendu), en texte ; None = pas de contrôle.
    maintenant : l'heure actuelle en UTC (on la passe dans les tests) ; None = heure réelle.

    Renvoie (mesure, None) si le message est accepté,
         ou (None, code_de_rejet) sinon (codes de la section 8 du contrat).
    """
    # 1) JSON lisible ?
    try:
        message = json.loads(brut)
    except (TypeError, ValueError, RecursionError):
        return None, "json_invalide"

    # 2) Bons champs, bons types ?
    if not respecte_le_schema(message):
        return None, "schema_invalide"

    # 3) Même station que la clé Kafka ?
    if cle_kafka is not None and message["station_id"] != cle_kafka:
        return None, "station_incoherente"

    # 4) Valeurs physiquement possibles ?
    for champ in MESURES:
        valeur = message[champ]
        if valeur is not None and hors_plage(valeur, *PLAGES_IMPOSSIBLES[champ]):
            return None, "valeur_impossible"

    # 5) Horodatage pas dans le futur ?
    if maintenant is None:
        maintenant = datetime.now(timezone.utc)
    if lire_horodatage(message["timestamp_utc"]) > maintenant + AVANCE_MAX:
        return None, "horodatage_futur"

    return message, None


def calculer_qualite(mesure):
    """Recalcule la qualité d'une mesure acceptée.

    Renvoie (quality_flag, suspect_fields) :
    - "missing" si température, humidité et pression valent toutes null (rien n'a été mesuré) ;
    - sinon "suspect" si une valeur sort des plages normales (niveau 2) ;
    - sinon "ok".
    suspect_fields = la liste des mesures hors des plages normales (vide si aucune).
    """
    suspect_fields = [
        champ for champ in MESURES
        if mesure[champ] is not None and hors_plage(mesure[champ], *PLAGES_NORMALES[champ])
    ]
    if all(mesure[champ] is None for champ in MESURES_PRINCIPALES):
        return "missing", suspect_fields
    if suspect_fields:
        return "suspect", suspect_fields
    return "ok", suspect_fields

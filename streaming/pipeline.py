"""Traitement complet d'un message (M4 + M5), sans Kafka.

Enchaîne les 3 briques dans l'ordre du contrat (schemas/README.md, section 8) :
    validation -> doublon -> retard + fenêtres -> qualité -> message environment.clean (section 10)
et compte les messages reçus, acceptés et rejetés (par code de rejet).

Le consommateur Kafka (consumer.py) n'aura qu'à appeler Pipeline.traiter() pour chaque message.
"""

from collections import Counter
from datetime import datetime, timezone

from streaming.dedup import MemoireDoublons
from streaming.validation import calculer_qualite, lire_horodatage, valider
from streaming.windows import FenetresGlissantes


class Pipeline:
    """Garde la mémoire du traitement (doublons, fenêtres, compteurs) entre les messages."""

    def __init__(self):
        self.doublons = MemoireDoublons()
        self.fenetres = FenetresGlissantes()
        self.compteurs = Counter()  # "recus", "acceptes", et un compteur par code de rejet

    def traiter(self, brut, cle_kafka=None, ingestion_ts_utc=None, maintenant=None):
        """Traite un message brut reçu de environment.raw.

        brut             : la valeur du message Kafka (texte ou octets).
        cle_kafka        : la clé Kafka en texte (doit être le station_id).
        ingestion_ts_utc : l'en-tête Kafka « ingestion_ts_utc » en texte (None s'il manque).
        maintenant       : l'heure actuelle en UTC (on la passe dans les tests) ; None = heure réelle.

        Renvoie (message_clean, None) si le message est accepté,
             ou (None, code_de_rejet) sinon.
        """
        self.compteurs["recus"] += 1
        if maintenant is None:
            maintenant = datetime.now(timezone.utc)

        # 1) Contrôles du message seul (JSON, schéma, station, plages, horodatage futur)
        mesure, code = valider(brut, cle_kafka, maintenant)

        # 2) Doublon ?
        if code is None and self.doublons.est_doublon(mesure["event_id"]):
            code = "doublon"

        # 3) Retard + fenêtres glissantes
        if code is None:
            fenetres, code = self.fenetres.ajouter(mesure)

        if code is not None:
            self.compteurs[code] += 1
            return None, code

        # 4) Qualité, puis message de sortie au format du contrat (section 10)
        quality_flag, suspect_fields = calculer_qualite(mesure)
        if lire_horodatage(ingestion_ts_utc) is None:
            ingestion_ts_utc = None  # en-tête absent ou illisible
        clean = {
            "schema_version": "1.0",
            "event_id": mesure["event_id"],
            "station_id": mesure["station_id"],
            "timestamp_utc": mesure["timestamp_utc"],
            "ingestion_ts_utc": ingestion_ts_utc,
            "processed_ts_utc": maintenant.astimezone(timezone.utc).isoformat(timespec="milliseconds"),
            "temperature_c": mesure["temperature_c"],
            "humidity_pct": mesure["humidity_pct"],
            "pressure_hpa": mesure["pressure_hpa"],
            "pm25_ugm3": mesure["pm25_ugm3"],
            "source": mesure["source"],
            "quality_flag": quality_flag,
            "suspect_fields": suspect_fields,
            "window_1min": fenetres["window_1min"],
            "window_5min": fenetres["window_5min"],
        }
        self.compteurs["acceptes"] += 1
        return clean, None

    def resume(self):
        """Une ligne de bilan pour le journal, ex. : reçus=120, acceptés=117, rejetés={'doublon': 3}."""
        rejets = {code: nombre for code, nombre in sorted(self.compteurs.items())
                  if code not in ("recus", "acceptes")}
        return (f"reçus={self.compteurs['recus']}, acceptés={self.compteurs['acceptes']}, "
                f"rejetés={rejets}")

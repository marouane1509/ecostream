"""Consommateur permanent EcoStream (M5) : environment.raw -> environment.clean (+ environment.alerts, environment.rejects).

Pour chaque message de environment.raw, appelle Pipeline.traiter() (validation, doublons,
fenêtres 1 min / 5 min, qualité : voir pipeline.py), puis :
  - message accepté -> publié dans environment.clean (clé = station_id) ;
  - message rejeté  -> une ligne dans le journal avec son code (contrat, section 8), et un message
                       dans environment.rejects (contrat, section 12) : le stockage en tire les compteurs
                       quotidiens de rejets et de doublons ;
  - chaque message accepté passe aussi dans le détecteur d'anomalies de R5 (voir alertes.py) :
    s'il signale une anomalie, l'alerte est publiée dans environment.alerts (clé = station_id).
Toutes les 60 s, le journal affiche le bilan : reçus, acceptés, rejetés par code (M4).

Garantie « au moins une fois » : les offsets de environment.raw ne sont validés (commit) qu'après
la confirmation par Kafka de tous les messages déjà publiés dans environment.clean, environment.alerts et
environment.rejects. Si le programme s'arrête brutalement, les derniers messages sont retraités au redémarrage :
ces topics peuvent donc contenir quelques doublons, que le stockage ignore grâce aux clés primaires
event_id, alert_id et reject_id.

Lancer depuis le dossier ecostream (Kafka démarré, topics créés) :
    python -m streaming.consumer
Arrêter : Ctrl + C (le programme valide ses offsets et affiche son bilan avant de s'arrêter).

Réglages par variables d'environnement (valeurs par défaut = celles de .env.example) :
    KAFKA_BOOTSTRAP, KAFKA_TOPIC_RAW, KAFKA_TOPIC_CLEAN, KAFKA_TOPIC_ALERTS, KAFKA_TOPIC_REJECTS,
    KAFKA_GROUP_QUALITE
"""

import json
import logging
import os
import signal
import time
from datetime import datetime, timezone

from streaming.pipeline import Pipeline

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_RAW = os.environ.get("KAFKA_TOPIC_RAW", "environment.raw")
TOPIC_CLEAN = os.environ.get("KAFKA_TOPIC_CLEAN", "environment.clean")
TOPIC_ALERTES = os.environ.get("KAFKA_TOPIC_ALERTS", "environment.alerts")
TOPIC_REJETS = os.environ.get("KAFKA_TOPIC_REJECTS", "environment.rejects")
# Nom du groupe de consommateurs : Kafka retient où ce groupe en est dans environment.raw.
# Pour tout retraiter depuis le début : arrêter le consommateur, puis infra/reset_offsets.sh (rejeu).
GROUPE = os.environ.get("KAFKA_GROUP_QUALITE", "ecostream-qualite")

PERIODE_COMMIT_S = 5   # validation des offsets au plus toutes les 5 s
PERIODE_BILAN_S = 60   # une ligne de bilan par minute dans le journal

journal = logging.getLogger("consumer")


def en_texte(octets):
    """Octets Kafka -> texte (None reste None). Un octet illisible devient « � » au lieu de planter."""
    if octets is None:
        return None
    return octets.decode("utf-8", errors="replace")


def lire_entete(entetes, nom):
    """Valeur texte de l'en-tête Kafka « nom », ou None s'il est absent."""
    for cle, valeur in entetes or []:
        if cle == nom:
            return en_texte(valeur)
    return None


def traiter_message(pipeline, message):
    """Passe un message Kafka de environment.raw dans le pipeline.

    Renvoie (clé, valeur, None) : clé et valeur en octets, à publier dans environment.clean,
         ou (None, None, code_de_rejet) si le message est rejeté.
    """
    clean, code = pipeline.traiter(
        message.value(),
        # Clé absente -> "" : le contrat exige clé = station_id, donc rejet « station_incoherente »
        # (sans clé, Kafka ne garantit plus l'ordre des messages d'une station).
        cle_kafka=en_texte(message.key()) or "",
        ingestion_ts_utc=lire_entete(message.headers(), "ingestion_ts_utc"),
    )
    if clean is None:
        return None, None, code
    cle = clean["station_id"].encode("utf-8")
    valeur = json.dumps(clean, ensure_ascii=False).encode("utf-8")
    return cle, valeur, None


def message_rejet(message, code, maintenant=None):
    """Message à publier dans environment.rejects pour un message de environment.raw rejeté (contrat, section 12).

    Renvoie (clé, valeur) en octets. reject_id = topic:partition:offset du message brut : le même message
    rejeté deux fois (redémarrage, rejeu) garde le même identifiant, donc une seule ligne en base.
    Le contenu brut n'est pas recopié (il peut être illisible) : on le retrouve dans environment.raw par son offset.
    """
    if maintenant is None:
        maintenant = datetime.now(timezone.utc)
    station = en_texte(message.key()) or None
    rejet = {
        "schema_version": "1.1",
        "reject_id": f"{message.topic()}:{message.partition()}:{message.offset()}",
        "code": code,
        "station_id": station,
        "raw_topic": message.topic(),
        "raw_partition": message.partition(),
        "raw_offset": message.offset(),
        "rejected_ts_utc": maintenant.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
    }
    return (station or "").encode("utf-8"), json.dumps(rejet, ensure_ascii=False).encode("utf-8")


def chercher_alerte(alertes, valeur):
    """Passe un message clean (octets) au détecteur. Renvoie (clé, valeur) de l'alerte à publier
    dans environment.alerts, ou None. Le détecteur reçoit sa propre copie du message."""
    alerte = alertes.traiter(json.loads(valeur))
    if alerte is None:
        return None
    return alerte["station_id"].encode("utf-8"), json.dumps(alerte, ensure_ascii=False).encode("utf-8")


def charger_alertes():
    """Alertes avec le détecteur de R5 (ml/detection.py), chargé une seule fois au démarrage.

    Si ml/detection.py est absent ou ne se charge pas, renvoie None : le consommateur tourne quand même,
    publie environment.clean normalement et ne produit aucune alerte (avertissement dans le journal).
    """
    try:
        from ml import detection
    except ImportError as exc:
        journal.warning("détecteur de R5 absent (%s) : aucune alerte ne sera produite", exc)
        return None
    if detection.DEFAULT_K is None:
        journal.warning("ml/results/configuration.json introuvable : aucune alerte ne sera produite")
    from streaming.alertes import Alertes
    return Alertes(detection.detecter)


def valider_progression(producer, consumer, echecs):
    """Au moins une fois : d'abord attendre la confirmation des messages clean, ensuite seulement
    valider les offsets de raw. En cas d'échec, on lève une erreur SANS valider : au redémarrage,
    les messages concernés seront relus et retraités."""
    restants = producer.flush(10)
    if restants or echecs:
        raise RuntimeError(f"{restants} message(s) non confirmé(s) et {len(echecs)} échec(s) "
                           f"d'envoi vers {TOPIC_CLEAN} / {TOPIC_ALERTES} / {TOPIC_REJETS} (dernier : {echecs[-1] if echecs else '-'}) ; "
                           "offsets non validés")
    consumer.commit(asynchronous=False)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from confluent_kafka import Consumer, Producer  # importé ici : les tests sans Kafka n'en ont pas besoin
    alertes = charger_alertes()  # None si le détecteur de R5 est absent : pas d'alertes, le reste tourne
    compteurs_alertes = (lambda: alertes.compteurs) if alertes else (lambda: "alertes désactivées")

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUPE,
        "enable.auto.commit": False,      # c'est nous qui validons, après publication (voir plus haut)
        "auto.offset.reset": "earliest",  # groupe neuf : on commence au début de environment.raw
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})

    echecs = []

    def accuse_reception(erreur, _message):
        if erreur is not None:
            echecs.append(erreur)

    arret = {"demande": False}

    def demander_arret(*_):
        arret["demande"] = True

    signal.signal(signal.SIGINT, demander_arret)   # Ctrl + C
    signal.signal(signal.SIGTERM, demander_arret)  # docker stop, fin de service

    pipeline = Pipeline()
    non_valides = 0  # messages lus depuis la dernière validation des offsets
    dernier_commit = dernier_bilan = time.monotonic()
    consumer.subscribe([TOPIC_RAW])
    journal.info("démarrage : %s -> %s + %s + %s, groupe %s, Kafka %s",
                 TOPIC_RAW, TOPIC_CLEAN, TOPIC_ALERTES, TOPIC_REJETS, GROUPE, BOOTSTRAP)

    try:
        while not arret["demande"]:
            message = consumer.poll(1.0)
            if message is not None and message.error():
                journal.warning("erreur Kafka : %s", message.error())
            elif message is not None:
                cle, valeur, code = traiter_message(pipeline, message)
                if code is None:
                    producer.produce(TOPIC_CLEAN, key=cle, value=valeur, on_delivery=accuse_reception)
                    alerte = chercher_alerte(alertes, valeur) if alertes else None
                    if alerte is not None:
                        producer.produce(TOPIC_ALERTES, key=alerte[0], value=alerte[1],
                                         on_delivery=accuse_reception)
                else:
                    journal.info("rejet %s : partition %d, offset %d",
                                 code, message.partition(), message.offset())
                    cle_rejet, valeur_rejet = message_rejet(message, code)
                    producer.produce(TOPIC_REJETS, key=cle_rejet, value=valeur_rejet,
                                     on_delivery=accuse_reception)
                non_valides += 1
            producer.poll(0)  # traite les accusés de réception de Kafka

            maintenant = time.monotonic()
            if non_valides and maintenant - dernier_commit >= PERIODE_COMMIT_S:
                valider_progression(producer, consumer, echecs)
                non_valides, dernier_commit = 0, maintenant
            if maintenant - dernier_bilan >= PERIODE_BILAN_S:
                journal.info("bilan : %s, %s", pipeline.resume(), compteurs_alertes())
                dernier_bilan = maintenant

        if non_valides:
            valider_progression(producer, consumer, echecs)
    finally:
        consumer.close()
        journal.info("arrêt, bilan : %s, %s", pipeline.resume(), compteurs_alertes())


if __name__ == "__main__":
    main()

"""Simulateur de la 2e station logique, station02 (tâche M1).

Toutes les 3 s, fabrique une mesure au format du contrat v1.1 (schemas/README.md, section 2) avec les 3 grandeurs
dans le même message, et la publie en QoS 1 sur env/stations/station02/measurements.
Les valeurs restent dans les plages normales du professeur (section 3) : -1 à 15 °C, 10 à 15 %, 2000 à 2500 hPa.
La graine aléatoire est fixée : deux lancements produisent la même série de valeurs.

Lancer depuis le dossier ecostream (broker MQTT démarré) :
    python -m esp32.simulator.simulator
Arrêter : Ctrl + C.

Réglages par variables d'environnement (noms de .env.example) :
    MQTT_HOST (localhost), MQTT_PORT (1883), MQTT_USER et MQTT_PASSWORD (vides = connexion anonyme,
    pour le Mosquitto de développement de infra/).
"""

import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

STATION_ID = "station02"
TOPIC = f"env/stations/{STATION_ID}/measurements"
PERIODE_S = 3     # une mesure toutes les 3 s (le sujet demande 2 à 5 s)
GRAINE = 42       # graine fixée : la série de valeurs est reproductible

# Pour chaque grandeur : valeur de base, bruit (écart-type), plage normale du professeur.
GRANDEURS = {
    "temperature_c": {"base": 7.0, "bruit": 1.5, "plage": (-1.0, 15.0)},
    "humidity_pct": {"base": 12.5, "bruit": 0.8, "plage": (10.0, 15.0)},
    "pressure_hpa": {"base": 2250.0, "bruit": 50.0, "plage": (2000.0, 2500.0)},
}

journal = logging.getLogger("simulateur")


def valeur_simulee(hasard, grandeur):
    """Base + petit bruit aléatoire, ramenée dans la plage normale, arrondie à 2 décimales."""
    regle = GRANDEURS[grandeur]
    valeur = hasard.gauss(regle["base"], regle["bruit"])
    minimum, maximum = regle["plage"]
    return round(min(max(valeur, minimum), maximum), 2)


def fabriquer_message(hasard, maintenant=None):
    """Une mesure de station02 au format du contrat v1.1 (les 10 champs, rien de plus)."""
    if maintenant is None:
        maintenant = datetime.now(timezone.utc)
    return {
        "event_id": str(uuid.uuid4()),  # créé une seule fois par mesure
        "schema_version": "1.1",
        "station_id": STATION_ID,
        "timestamp_utc": maintenant.isoformat(timespec="milliseconds"),
        "temperature_c": valeur_simulee(hasard, "temperature_c"),
        "humidity_pct": valeur_simulee(hasard, "humidity_pct"),
        "pressure_hpa": valeur_simulee(hasard, "pressure_hpa"),
        "pm25_ugm3": None,              # pas de capteur de particules
        "source": "synthetic",
        "quality_flag": "ok",           # le consommateur le recalcule
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    import paho.mqtt.client as mqtt  # importé ici : les tests sans broker n'en ont pas besoin

    hote = os.environ.get("MQTT_HOST", "localhost")
    port = int(os.environ.get("MQTT_PORT", "1883"))
    utilisateur = os.environ.get("MQTT_USER", "")
    mot_de_passe = os.environ.get("MQTT_PASSWORD", "")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"{STATION_ID}-simulateur")
    if utilisateur:
        client.username_pw_set(utilisateur, mot_de_passe)
    client.reconnect_delay_set(min_delay=1, max_delay=30)  # reconnexion automatique après une coupure

    def a_la_connexion(_client, _donnees, _drapeaux, code, _proprietes):
        if code.is_failure:
            journal.warning("connexion refusée par le broker : %s", code)
        else:
            journal.info("connecté à %s:%d, publication sur %s", hote, port, TOPIC)

    def a_la_deconnexion(_client, _donnees, _drapeaux, code, _proprietes):
        journal.warning("déconnecté (%s) : reconnexion automatique en cours", code)

    confirmes = {"nombre": 0}

    def a_la_confirmation(_client, _donnees, _mid, _code, _proprietes):
        confirmes["nombre"] += 1  # QoS 1 : le broker a accusé réception

    client.on_connect = a_la_connexion
    client.on_disconnect = a_la_deconnexion
    client.on_publish = a_la_confirmation

    client.connect_async(hote, port)  # n'échoue pas si le broker est absent : paho réessaie tout seul
    client.loop_start()               # fil de fond : réseau, accusés de réception, reconnexions

    hasard = random.Random(GRAINE)
    envoyes = 0
    try:
        while True:
            message = fabriquer_message(hasard)
            # QoS 1 : si le broker est injoignable, paho garde le message et l'envoie à la reconnexion.
            client.publish(TOPIC, json.dumps(message), qos=1)
            envoyes += 1
            journal.info("mesure %d : %.2f °C, %.2f %%, %.2f hPa (confirmées par le broker : %d)",
                         envoyes, message["temperature_c"], message["humidity_pct"],
                         message["pressure_hpa"], confirmes["nombre"])
            time.sleep(PERIODE_S)
    except KeyboardInterrupt:
        journal.info("arrêt demandé")
    finally:
        client.loop_stop()
        client.disconnect()
        journal.info("bilan : %d mesure(s) publiée(s), %d confirmée(s) par le broker", envoyes, confirmes["nombre"])


if __name__ == "__main__":
    main()

# esp32 — stations de mesure (R1)

Deux stations logiques publient des mesures au format du contrat v1.1 (`schemas/README.md`) :

- **`station01`** : les 3 ESP32, une grandeur chacun (ESP1 température, ESP2 pression, ESP3 humidité).
- **`station02`** : le simulateur Python de ce dossier, avec les 3 grandeurs dans chaque message.

Topic MQTT : `env/stations/<station_id>/measurements`, QoS 1, une mesure toutes les 3 s.

## 1. Les programmes du dossier

| Dossier | Rôle |
|---|---|
| `bonjour/` | Test de la carte : affiche « Bonjour EcoStream » chaque seconde dans le moniteur série (115200 bauds). |
| `emulateur/` | Émule une grandeur et l'affiche dans le moniteur série (sans réseau). La ligne `GRANDEUR` choisit l'ESP. |
| `emulateur_mqtt/` | Même émulation, publiée en MQTT au format du contrat (Wi-Fi + MQTT, reconnexion automatique). |
| `simulator/` | Simulateur Python de `station02` (sans matériel). |

## 2. Carte et réglages Arduino

- Carte : **ESP32S3 Dev Module**.
- Tools → USB CDC On Boot → **Enabled** (sinon rien ne s'affiche dans le moniteur série).
- Moniteur série : 115200 bauds.

## 3. Bibliothèques et versions

- Cœur **esp32 4.0.0** (gestionnaire de cartes).
- Bibliothèque **« MQTT » de Joel Gaehwiler, 2.6.0** (gestionnaire de bibliothèques).
- Simulateur Python : `paho-mqtt==2.2.0` (déjà dans `requirements.txt`).

## 4. Secrets

- Copier `secrets.example.h` en `secrets.h` dans le dossier du programme.
- Y mettre `GRANDEUR`, le Wi-Fi (**2,4 GHz** uniquement) et l'adresse du broker.
- `secrets.h` est ignoré par Git : ne jamais le commiter.

## 5. Capteur

Pas de BME280 branché pour l'instant. Les valeurs sont **émulées** (`source = "synthetic"`),
selon la consigne « Phase 01 » du professeur, dans les plages normales du contrat :
température −1 à 15 °C, humidité 10 à 15 %, pression 2000 à 2500 hPa (2 à 2,5 bar).

## 6. Lancer le simulateur `station02`

Depuis le dossier `ecostream`, environnement Python activé :

```powershell
python -m esp32.simulator.simulator
```

- Réglages lus dans les variables d'environnement (mêmes noms que `.env.example`) :
  `MQTT_HOST` (défaut `localhost`), `MQTT_PORT` (défaut `1883`), `MQTT_USER` et `MQTT_PASSWORD`.
  Si `MQTT_USER` est vide, connexion sans mot de passe (Mosquitto de développement).
- Une ligne s'affiche par mesure ; si le broker redémarre, le simulateur se reconnecte tout seul
  (délai de 1 à 30 s) et envoie les mesures mises en attente.
- **Ctrl + C** pour arrêter : déconnexion propre et bilan (mesures publiées / confirmées par le broker).
- Valeurs reproductibles : graine fixée à 42.

Le fichier `.env` n'est pas chargé automatiquement. Pour changer de broker, dans PowerShell avant de lancer :

```powershell
$env:MQTT_HOST = "adresse_du_broker"
```

Tests (sans broker) : `python -m pytest` (fichier `tests/test_simulator.py`).

# Démarrer en 10 minutes

## Prérequis

- **Git**
- **Docker Desktop**, lancé (Windows ou Mac). Sur un Mac 8 Go, lui réserver au moins 4 Go dans *Settings > Resources*.
- **Python 3.10 ou plus récent**

## 1. Cloner et configurer

```bash
git clone https://github.com/marouane1509/ecostream.git
cd ecostream
cp .env.example .env          # Windows (cmd) : copy .env.example .env
```

Ouvrir `.env` et remplacer les valeurs `changez_moi_...` (voir `docs/securite.md`).

## 2. Installer les bibliothèques Python

```bash
python -m venv .venv
# Windows : .venv\Scripts\activate      Mac/Linux : source .venv/bin/activate
python -m pip install -r requirements.txt
```

## 3. Démarrer l'infrastructure

Toutes les commandes se lancent **depuis la racine du dépôt**.

| Besoin | Commande |
|---|---|
| Kafka seul (IA, Mac 8 Go) | `docker compose --env-file .env -f infra/docker-compose.yml up -d` |
| Kafka + PostgreSQL | `docker compose --env-file .env -f infra/docker-compose.yml --profile db up -d` |
| Kafka + Mosquitto de dev | `docker compose --env-file .env -f infra/docker-compose.yml --profile mqtt up -d` |
| Tout | `docker compose --env-file .env -f infra/docker-compose.yml --profile full up -d` |

Vérifier que les services tournent :

```bash
docker compose --env-file .env -f infra/docker-compose.yml ps
```

Kafka doit être `healthy` (attendre environ 30 s au premier démarrage).

## 4. Créer les topics (une seule fois, relançable sans risque)

```bash
bash infra/create_topics.sh                                     # Mac / Linux / Git Bash
powershell -ExecutionPolicy Bypass -File infra\create_topics.ps1   # Windows PowerShell
```

Résultat attendu : `environment.raw`, `environment.clean`, `environment.alerts` et `environment.rejects`, avec 2 partitions chacun.

## 5. Vérifier que tout marche

```bash
python infra/produce_example.py --count 5     # écrit 5 messages dans environment.raw
python infra/replay.py                        # les relit depuis le début
python -m pytest                              # tous les tests
python -m pytest -m integration -v           # tests d'intégration (Kafka et PostgreSQL démarrés)
```

## 6. Lancer chaque module

| Module | Responsable | Commande |
|---|---|---|
| ESP32 (station01) | Samir | Arduino IDE : `esp32/emulateur_mqtt/` (copier `secrets.example.h` en `secrets.h`) |
| Simulateur (station02) | Samir | `python -m esp32.simulator.simulator` |
| Pont MQTT → Kafka | Yahia | `python mqtt-bridge/bridge.py` (sur le Pi : service `ecostream-bridge`, voir `mqtt-bridge/README.md`) |
| Consommateur qualité / streaming + alertes | Marouane, Mathilde | `python -m streaming.consumer` (Ctrl + C pour arrêter) |
| Évaluation de la détection d'anomalies | Mathilde | `python -m ml.inject_anomalies` puis `python -m ml.evaluate` |
| Stockage PostgreSQL | Kenza | `python -m database.sink` |
| Tableau de bord Grafana | Kenza | http://localhost:3000, voir `dashboard/README.md` |
| DAG Airflow | Kenza | `docker compose -p ecostream-airflow -f airflow/docker-compose.yml up -d`, voir `airflow/README.md` |

## Ports utilisés

| Port (PC) | Service | Remarque |
|---|---|---|
| 9092 | Kafka | programmes lancés sur le PC qui héberge Kafka |
| 9094 | Kafka | accès depuis le Raspberry Pi : `KAFKA_EXTERNAL_HOST` dans `.env` = IP du PC |
| 1883 | Mosquitto (dev) | profils `mqtt` / `full` seulement |
| 5433 | PostgreSQL | redirigé vers 5432 dans le conteneur |

## Arrêter

```bash
docker compose --env-file .env -f infra/docker-compose.yml --profile full down       # garde les données
docker compose --env-file .env -f infra/docker-compose.yml --profile full down -v    # efface TOUT (Kafka + base)
```

## Problèmes fréquents

- **« port is already allocated » sur 9092** : un autre Kafka tourne déjà (par exemple celui du TP du cours). L'arrêter d'abord.
- **« bad interpreter » ou `\r` dans un script `.sh`** : le fichier a été enregistré en fins de ligne Windows. Faire `git add --renormalize .` (le `.gitattributes` force LF).
- **Le pont du Pi n'arrive pas à joindre Kafka** : vérifier `KAFKA_EXTERNAL_HOST` dans `.env` (IP du PC sur le même réseau), puis relancer avec `up -d`. Vérifier aussi que le pare-feu Windows autorise le port 9094.
- **PostgreSQL ne démarre pas** : `POSTGRES_PASSWORD` est vide. Vérifier `.env` et l'option `--env-file .env`.

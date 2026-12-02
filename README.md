# EcoStream — surveillance environnementale intelligente

Projet M2 Data Management & IA — module « Traitement des données en temps réel ».

Chaîne IoT–streaming : stations ESP32 → MQTT (Mosquitto sur Raspberry Pi 4) → Apache Kafka (KRaft)
→ consommateur Python (validation, fenêtres glissantes, détection d'anomalies) → PostgreSQL → tableau de bord,
avec un DAG Apache Airflow quotidien de qualité et de rapport.

> 🚧 Projet en construction. Les instructions de démarrage seront complétées à chaque étape.

## Arborescence

| Dossier | Contenu |
|---|---|
| `esp32/` | Firmware ESP32 et générateur de données synthétiques |
| `mqtt-bridge/` | Passerelle MQTT → Kafka |
| `streaming/` | Consommateur Python permanent (validation, fenêtres 1 et 5 min) |
| `schemas/` | Contrat de données JSON versionné |
| `ml/` | Détection d'anomalies (base statistique vs Isolation Forest) |
| `airflow/dags/` | DAG quotidien |
| `database/` | Scripts PostgreSQL |
| `dashboard/` | Tableau de bord |
| `infra/` | Docker Compose, configuration Mosquitto, scripts d'installation |
| `tests/` | Tests unitaires et d'intégration |
| `datasets/` | Jeu synthétique étiqueté et vérité terrain des anomalies |
| `docs/` | Documentation de l'architecture |

## Guides de l'équipe

Voir [`docs/guides/`](docs/guides/README.md) : démarrage commun, normes, et un guide par rôle.

## Démarrage

À compléter.

## Secrets

Aucun secret dans le dépôt. Copier `.env.example` en `.env` et le remplir localement.

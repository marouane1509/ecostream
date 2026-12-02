# EcoStream — surveillance environnementale intelligente

Projet M2 Data Management & IA — module « Traitement des données en temps réel ».

Chaîne IoT–streaming : stations ESP32 → MQTT (Mosquitto sur Raspberry Pi 4) → Apache Kafka (KRaft)
→ consommateur Python (validation, fenêtres glissantes, détection d'anomalies) → PostgreSQL → tableau de bord,
avec un DAG Apache Airflow quotidien de qualité et de rapport.

> 🚧 Projet en construction. Les instructions de démarrage seront complétées à chaque étape.

## Architecture

<p align="center">
  <img src="docs/images/architecture.png" alt="Architecture EcoStream : ESP32 et simulateur, Mosquitto sur Raspberry Pi, pont MQTT vers Kafka, consommateur temps réel, PostgreSQL, tableau de bord, Airflow" width="900">
</p>

*Schéma illustratif simplifié (les valeurs affichées sur le tableau de bord ne sont pas des mesures).*

## Équipe

| Rôle | Membre | Tâches du sujet | Guide |
|---|---|---|---|
| R1 — ESP32 & simulateur | Samir | M1 | [R1_Samir_esp32_simulateur.md](docs/guides/R1_Samir_esp32_simulateur.md) |
| R2 — Raspberry Pi, Mosquitto & pont MQTT → Kafka | Yahia | M2, M3 (pont) | [R2_Yahia_raspberry_mqtt_pont.md](docs/guides/R2_Yahia_raspberry_mqtt_pont.md) |
| R3 — Kafka & industrialisation | Asmae | M3, M9, M10 | [R3_Asmae_kafka_industrialisation.md](docs/guides/R3_Asmae_kafka_industrialisation.md) |
| R4 — Qualité des données & streaming | Marouane | M4, M5 | [R4_Marouane_qualite_streaming.md](docs/guides/R4_Marouane_qualite_streaming.md) |
| R5 — Détection d'anomalies (IA) | Mathilde | M6 | [R5_Mathilde_ia_anomalies.md](docs/guides/R5_Mathilde_ia_anomalies.md) |
| R6 — Stockage, tableau de bord & Airflow | Kenza | M7, M8 | [R6_Kenza_stockage_dashboard_airflow.md](docs/guides/R6_Kenza_stockage_dashboard_airflow.md) |

## Outils utilisés

<p align="center">
  <img src="docs/images/outils/python.png" alt="Python" height="60">&nbsp;&nbsp;
  <img src="docs/images/outils/kafka.png" alt="Apache Kafka" height="60">&nbsp;&nbsp;
  <img src="docs/images/outils/airflow.png" alt="Apache Airflow" height="60">&nbsp;&nbsp;
  <img src="docs/images/outils/docker.png" alt="Docker" height="60">&nbsp;&nbsp;
  <img src="docs/images/outils/mqtt-explorer.png" alt="MQTT Explorer" height="60">
</p>
<p align="center">
  <img src="docs/images/outils/arduino.png" alt="Arduino" height="60">&nbsp;&nbsp;
  <img src="docs/images/outils/git-github.png" alt="Git et GitHub" height="60">&nbsp;&nbsp;
  <img src="docs/images/outils/vscode.png" alt="Visual Studio Code" height="60">&nbsp;&nbsp;
  <img src="docs/images/outils/powershell.png" alt="PowerShell" height="60">
</p>

| Outil | Rôle dans le projet |
|---|---|
| Python 3.12 | Simulateur, pont MQTT → Kafka, consommateur temps réel, IA, tests |
| Apache Kafka (KRaft) | Transport et historisation des flux (`environment.raw`, `.clean`, `.alerts`) |
| Mosquitto / MQTT | Collecte des mesures des stations (broker sur le Raspberry Pi) |
| Arduino IDE 2 | Programmation du firmware de l'ESP32 (capteur BME280, Wi-Fi, MQTT) |
| Apache Airflow | DAG quotidien : qualité, agrégation, évaluation du modèle, rapport |
| Docker / Docker Compose | Environnement identique sur tous les postes (Windows, macOS) |
| Git / GitHub | Versionnement et travail en équipe (branches, pull requests) |
| Visual Studio Code | Éditeur de code et notebooks |
| PowerShell / Terminal | Lancement des commandes |
| MQTT Explorer | Visualisation des messages MQTT pendant les tests |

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

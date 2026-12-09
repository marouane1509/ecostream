# Guides de l'équipe EcoStream

Commence **toujours** par les deux premiers fichiers, puis lis le guide de ton rôle.

| Fichier | Pour qui |
|---|---|
| `00_demarrage_commun.md` | Tout le monde : installation, Git, Docker, routine de travail |
| `00_normes_equipe.md` | Tout le monde : les règles communes |
| `R1_Samir_esp32_simulateur.md` | Samir — ESP32, capteur BME280, simulateur |
| `R2_Yahia_raspberry_mqtt_pont.md` | Yahia — Raspberry Pi, Mosquitto, pont MQTT → Kafka |
| `R3_Asmae_kafka_industrialisation.md` | Asmae — Kafka, Docker Compose, rejeu, reproductibilité, campagne M9 |
| `R4_Marouane_qualite_streaming.md` | Marouane — contrat JSON, validation, doublons, fenêtres glissantes |
| `R5_Mathilde_ia_anomalies.md` | Mathilde — jeu de données étiqueté, z-score/IQR vs Isolation Forest |
| `R6_Kenza_stockage_dashboard_airflow.md` | Kenza — PostgreSQL, tableau de bord, DAG Airflow |

## Phase 01 du professeur : les 3 ESP32 de `station01` (2026-12-07)

Toute l'équipe travaille sur les ESP32, en 3 binômes. Chaque binôme suit **son** guide :

| Fichier | Binôme | ESP32 |
|---|---|---|
| `P01_ESP1_temperature_Asmae_Kenza.md` | Asmae + Kenza | ESP1 — température (−1 à 15 °C) |
| `P01_ESP2_pression_Samir_Marouane.md` | Samir + Marouane | ESP2 — pression (2 à 2,5 bar) |
| `P01_ESP3_humidite_Mathilde_Yahia.md` | Mathilde + Yahia | ESP3 — humidité (10 à 15 %) |

Programmes Arduino communs : `esp32/bonjour/` (test de la carte), `esp32/emulateur/` (émulateur affiché à l'écran, une ligne à changer par ESP32)
et `esp32/emulateur_mqtt/` (émulateur qui envoie en MQTT, étape 7 ; réglages de chaque carte dans `secrets.h`, jamais commité).

## Ordre de démarrage conseillé (semaine 1)
1. Chacun installe ses outils (guide 00).
2. **Réunion de toute l'équipe** : on écrit ensemble le contrat JSON (`schemas/`, piloté par Marouane, R4).
3. Asmae lance Kafka + Mosquitto de développement dans Docker et partage le Compose.
4. Samir livre le simulateur → tout le monde peut travailler sans matériel.
5. Yahia prépare le Pi ; Samir l'ESP32 ; les autres avancent sur leur partie avec le simulateur.

Les points marqués 🔶 dans les guides sont **à vérifier** (version, doc officielle) : ne les prenez pas pour acquis.

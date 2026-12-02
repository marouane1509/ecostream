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

## Ordre de démarrage conseillé (semaine 1)
1. Chacun installe ses outils (guide 00).
2. **Réunion de toute l'équipe** : on écrit ensemble le contrat JSON (`schemas/`, piloté par Marouane, R4).
3. Asmae lance Kafka + Mosquitto de développement dans Docker et partage le Compose.
4. Samir livre le simulateur → tout le monde peut travailler sans matériel.
5. Yahia prépare le Pi ; Samir l'ESP32 ; les autres avancent sur leur partie avec le simulateur.

Les points marqués 🔶 dans les guides sont **à vérifier** (version, doc officielle) : ne les prenez pas pour acquis.

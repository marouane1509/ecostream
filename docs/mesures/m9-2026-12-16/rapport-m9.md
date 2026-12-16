# Campagne M9 du 16 décembre 2026 : 20 minutes de mesure avec coupures

## Montage

| Élément | Rôle pendant la campagne |
|---|---|
| ESP32-S3 réel (`esp32/emulateur_mqtt`, `GRANDEUR 1`) | station01, température, une mesure toutes les 3 s, QoS 1 |
| Simulateur `esp32/simulator/simulator.py` | station02, température + humidité + pression, toutes les 3 s |
| Partage de connexion d'un téléphone (2,4 GHz) | réseau Wi-Fi commun à l'ESP32 et au PC |
| PC (Docker, profil `full`) | Mosquitto, pont `mqtt-bridge/bridge.py`, Kafka, consommateur, sink, PostgreSQL, Grafana, Airflow |

Pour cette campagne, le broker et le pont tournaient sur le PC et non sur le Raspberry Pi.
Le pont sur le Pi a été mesuré séparément le 15/12 : voir `docs/mesures/r2-2026-12-15/`.

## Déroulé (heure de Paris)

| Heure | Événement |
|---|---|
| 16:25:02 | début de la campagne |
| ≈ 16:30 | coupure du Wi-Fi : partage de connexion désactivé 30 s puis réactivé |
| 16:30:12 → 16:30:48 | ESP32 sans réseau, puis reconnexion Wi-Fi et MQTT automatique |
| 16:34:10 | `docker restart ecostream-mosquitto` (redémarrage du broker) |
| 16:34:11 | ESP32 reconnecté au broker (1 s) |
| 16:34:13 | simulateur station02 et pont reconnectés |
| 16:45:15 | fin de la campagne (20 min 13 s) |

## Résultats

Calculés avec `m9_mesures.sql` (sortie complète : `resultats.txt`).

| Mesure | station01 (ESP32) | station02 (simulateur) | Total |
|---|---|---|---|
| Mesures reçues | 392 | 403 | 795 |
| Débit (mesures/s) | 0,323 | 0,332 | 0,655 |
| Latence médiane station → base | 0,251 s | 0,240 s | 0,243 s |
| Latence p95 | 0,425 s | 0,336 s | 0,396 s |
| Latence max | 36,191 s | 0,488 s | 36,191 s |
| Valeurs manquantes | 12 / 404 | 1 / 404 par grandeur | 15 / 1616 (0,93 %) |
| Doublons et rejets | 0 | 0 | 0 |
| Alertes | 0 | 0 | 0 |

Coupures détectées (trous de plus de 2 cadences) :

| Station | Dernière mesure avant | Reprise | Trou |
|---|---|---|---|
| station01 | 16:30:12 | 16:30:48 | 36 s (coupure Wi-Fi) |
| station02 | 16:34:10 | 16:34:16 | 6 s (redémarrage du broker) |

Mémoire utilisée par Kafka au début de la campagne (`docker stats`) : 696,3 MiB sur 7,698 GiB (8,83 %) sur le PC.

## Ce qui s'est passé à chaque coupure

**Coupure Wi-Fi.** L'ESP32 a signalé « envoi non confirmé », a gardé le message en cours
et l'a renvoyé avec le même `event_id` après la reconnexion. Ce message explique la latence
maximale de 36 s. Les mesures qui auraient dû être prises pendant la coupure n'existent pas :
l'émulateur ne garde pas de file d'attente locale. D'où les 12 valeurs manquantes.

**Redémarrage du broker.** Les trois clients MQTT (ESP32, simulateur, pont) se sont reconnectés
seuls en 1 à 3 s. Station02 a perdu une mesure. Aucun doublon n'a été publié.

## Airflow

Le DAG `ecostream_daily` a été lancé avec `{"report_date": "2026-12-16"}` : 4 tâches réussies
(rapport : `rapport_2026-12-16.json`). Ce rapport couvre **toute la journée** du 16/12, avant et
après la campagne : 0,50 % de valeurs manquantes, 2 doublons, 0 rejet, fraîcheur 1,5 s.
Relancé une seconde fois : toujours une seule ligne par jour dans `daily_quality_report`,
une par station dans `daily_station_stats`, une par détecteur dans `daily_model_evaluation`.

## Limites

- Un seul ESP32 réel (température) ; station02 est simulée.
- Broker et pont sur le PC, pas sur le Raspberry Pi, pendant cette campagne.
- L'ESP32 horodate à la seconde : les latences de station01 ont une précision d'environ 1 s.
- Grafana relit la base toutes les 5 s : la latence jusqu'à l'écran peut être supérieure de 5 s au plus.
- Aucune alerte : les valeurs sont restées dans les plages normales pendant les 20 minutes.

## Captures

Dans `captures/` : coupure et reprise de l'ESP32 (`esp32_coupure_wifi.png`, `esp32_reprise_apres_coupure.png`),
redémarrage du broker (`redemarrage_mosquitto.png`, `esp32_apres_redemarrage_broker.png`),
Grafana (`grafana_campagne_30min.png`, `grafana_qualite.png`), Airflow (`airflow_dag_16dec.png`)
et mémoire de Kafka (`kafka_memoire_docker_stats.png`).

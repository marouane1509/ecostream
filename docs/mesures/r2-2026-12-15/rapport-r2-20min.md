# EcoStream — essai R2 de 20 minutes

**15 décembre 2026, heure de Paris.** Début `2026-12-15T17:25:09.259+01:00`, fin `2026-12-15T17:45:09.269+01:00`. Durée observée **1200,0 s**, puis 20 s de lecture Kafka pour absorber les livraisons tardives.

L’ESP3 physique publie une humidité synthétique sous `station01`. Le simulateur du Raspberry Pi publie sous `station02`. Un abonné MQTT QoS 1 et un consommateur Kafka en lecture seule ont observé le même flux depuis le Pi. L’observation a commencé après réception d’événements des deux stations sur les deux flux.

| Station | MQTT uniques | Retrouvés dans Kafka | Manquants | Doublons MQTT / Kafka | Débit Kafka (év./s) | R4 acceptés |
|---|---:|---:|---:|---:|---:|---:|
| station01 | 400 | 400 | 0 | 0 / 0 | 0,333 | 400 |
| station02 | 240 | 240 | 0 | 0 / 0 | 0,200 | 240 |
| Total | 640 | 640 | 0 | 0 / 0 | 0,533 | 640 |

Les comparaisons par `event_id` n’ont relevé aucun écart de clé ou de contenu entre MQTT et Kafka. R4 a classé 621 événements `ok` et 19 `suspect`. Les PID des trois services sont restés identiques et la synchronisation NTP du Pi indique `yes` au début et `yes` à la fin.

## Latences observées

| Station | Acquisition → lecture Kafka, médiane / p95 | Entrée du pont → lecture Kafka, médiane / p95 | Écart maximal entre événements |
|---|---:|---:|---:|
| station01 | 739,61 / 969,93 ms | 128,65 / 307,19 ms | 3,0 s |
| station02 | 971,79 / 1159,87 ms | 127,26 / 254,18 ms | 6,0 s |
| Total | 758,26 / 1138,56 ms | 127,93 / 283,38 ms | — |

- Le point Kafka est l’instant de lecture par l’observateur. Il inclut le délai du client de mesure. Le temps d’acquisition vient de `timestamp_utc`, à la seconde, et le temps d’entrée du pont de `ingestion_ts_utc`. La médiane et le p95 sont calculés séparément sur les valeurs disponibles, avec interpolation linéaire.
- Les pertes sont mesurées entre les événements observés par l’abonné MQTT et Kafka. Une mesure qui n’atteint jamais MQTT n’entre pas dans ce calcul. Les compteurs de cadence et les écarts entre événements restent disponibles dans `summary.json`.
- L’observateur n’a relevé aucune erreur MQTT, de décodage ou Kafka. Les événements Kafka hors fenêtre MQTT ne sont pas inclus dans le calcul des pertes.
- Un contrôle ponctuel de `environment.clean` (14 s) a trouvé des offsets de fin à 0 sur les deux partitions et n’a reçu aucun nouveau message. Les décisions R4 de ce rapport viennent donc de l’exécution du validateur sur les messages bruts capturés. La latence jusqu’au tableau de bord et la reprise après coupure restent à mesurer.

Au point de contrôle à 17,0 min, 5 événements MQTT attendaient encore d’être observés dans Kafka. Tous ces événements ont été retrouvés avant la fin de la lecture.
La latence maximale acquisition → lecture Kafka a atteint 8479,83 ms.
Le journal du pont ne comporte aucun échec de livraison, aucun débordement du tampon et aucune déconnexion MQTT sur cette période.
Les preuves comprennent `events.csv` (par événement), `minutes.csv` (cadence), `summary.json` (chiffres détaillés). Les observations originales au format JSONL sont conservées séparément.

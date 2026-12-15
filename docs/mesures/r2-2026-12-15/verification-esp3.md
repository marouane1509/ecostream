# EcoStream — preuve de validation ESP3

Essai réalisé le 15 décembre 2026. Horodatages ci-dessous en heure de Paris.

L’ESP32-S3 physique émet une humidité synthétique pour `station01`. Le simulateur du Raspberry Pi émet uniquement pour `station02`. Le chemin testé est ESP3 → Wi-Fi → Mosquitto → pont MQTT–Kafka → `environment.raw` → validation locale R4.

## Résultats

- Les 33 événements observés sur MQTT ont été retrouvés dans Kafka, partition 0, offsets 7046–7078. Les clés de station et les octets des charges utiles correspondent. Aucun identifiant manquant ni réception en double sur cet échantillon.
- R4 a accepté les 33 messages de cette fenêtre, dont 15 de `station01` et 18 de `station02`.
- Les 10 événements observés sur le port série de la carte ont été associés à des messages MQTT et Kafka. Les valeurs d’humidité correspondent et R4 a accepté ces événements.

| Heure (Paris) | event_id | Offset Kafka | Humidité |
|---|---|---:|---:|
| 17:20:44 | `a5da32bc-ecee-49ab-b9f5-f1e3c2768a1c` | 7063 | 11.27 % |
| 17:20:47 | `10c8c617-d385-4d62-8adf-93842a6070c4` | 7064 | 11.89 % |
| 17:20:50 | `46755f5d-fbee-4d6f-aabc-3eab0dbfa7c5` | 7066 | 14.41 % |
| 17:20:53 | `254bba04-5d3c-45c3-9ee6-a8e714bf8da0` | 7067 | 14.79 % |
| 17:20:56 | `b0050716-6085-4234-a7d1-92694c764770` | 7069 | 14.09 % |
| 17:20:59 | `c86a4d02-5cda-4701-824b-ba48d69b51d7` | 7071 | 11.58 % |
| 17:21:02 | `ac8ce938-2285-4373-916e-39a2049a8857` | 7072 | 13.64 % |
| 17:21:05 | `6c054af5-2fc6-499c-9518-adc7007118a7` | 7074 | 10.34 % |
| 17:21:08 | `738bb3b2-d86e-40fa-b6db-a1280062808b` | 7075 | 12.70 % |
| 17:21:11 | `d064aee0-d1af-485a-a358-0c1e5d978e91` | 7077 | 11.46 % |

L’essai couvre le fonctionnement nominal après le démarrage de l’ESP3. La [campagne nominale de 20 minutes](rapport-r2-20min.md) a suivi cet essai. La reprise après coupure reste à mesurer.

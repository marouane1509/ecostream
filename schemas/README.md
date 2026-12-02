# Contrat de données — mesure environnementale (version 1.0)

Ce document fixe le format **unique** d'un message de mesure EcoStream.
L'ESP32 et le simulateur l'envoient, le consommateur temps réel le vérifie,
l'IA et la base de données le réutilisent. Toute modification passe par une
pull request relue par toute l'équipe et change `schema_version`.

Fichiers associés :
- `measurement_v1.schema.json` : le même contrat au format JSON Schema ;
- `example_measurement_v1.json` : un exemple de message valide.

## 1. Transport

| Étape | Règle |
|---|---|
| MQTT | Topic `env/stations/{station_id}/measurements`, QoS 1, un message = une mesure, JSON encodé en UTF-8 |
| Kafka | Topic `environment.raw`, clé = `station_id`, valeur = le JSON reçu **sans modification** |
| Heure d'ingestion | Ajoutée par le pont dans l'en-tête Kafka `ingestion_ts_utc` (ISO 8601 UTC), jamais dans le JSON |

## 2. Champs

Les **10 champs sont toujours présents**. Une mesure peut valoir `null`, mais un champ n'est jamais omis.
Aucun autre champ n'est accepté.

| Champ | Type | Unité | Règle |
|---|---|---|---|
| `event_id` | texte (UUID) | — | Identifiant unique de la mesure, créé **une seule fois** par la station |
| `schema_version` | texte | — | Toujours `"1.0"` pour cette version |
| `station_id` | texte | — | Format `stationNN` (ex. `station01`) ; identique à celui du topic MQTT |
| `timestamp_utc` | texte (ISO 8601) | — | Heure de la mesure (temps de l'événement), en UTC : `2026-12-02T14:03:05Z` ou `+00:00` |
| `temperature_c` | nombre ou `null` | °C | Température |
| `humidity_pct` | nombre ou `null` | % | Humidité relative |
| `pressure_hpa` | nombre ou `null` | hPa | Pression atmosphérique |
| `pm25_ugm3` | nombre ou `null` | µg/m³ | Particules fines PM2.5 ; `null` si la station n'a pas de capteur |
| `source` | texte | — | `"sensor"` (ESP32 réel) ou `"synthetic"` (simulateur) |
| `quality_flag` | texte | — | `"ok"`, `"missing"` ou `"suspect"` ; les stations envoient `"ok"`, le consommateur le recalcule |

## 3. Plages de valeurs (deux niveaux)

| Grandeur | Niveau 1 : impossible → message **rejeté** | Niveau 2 : inhabituel → `quality_flag = "suspect"` |
|---|---|---|
| `temperature_c` | hors de [−40 ; 85] | hors de [−20 ; 45] |
| `humidity_pct` | hors de [0 ; 100] | inférieure à 10 |
| `pressure_hpa` | hors de [300 ; 1100] | hors de [950 ; 1060] |
| `pm25_ugm3` | négative | supérieure à 500 |

- Niveau 1 : limites de fonctionnement du capteur BME280 (fiche technique Bosch). Une valeur hors de ces
  limites ne peut pas venir d'une vraie mesure : c'est une **erreur de mesure**.
- Niveau 2 : valeurs physiquement possibles mais rares pour une salle ou une rue à Paris. Le message est
  **gardé** et marqué `suspect` : il peut s'agir d'un **vrai changement** de l'environnement.

## 4. Valeurs manquantes

- Si `temperature_c`, `humidity_pct` ou `pressure_hpa` vaut `null`, le message est accepté avec
  `quality_flag = "missing"`. La valeur manquante n'entre pas dans les statistiques glissantes.
- `pm25_ugm3 = null` est normal (capteur facultatif) et ne change pas `quality_flag`.

## 5. Horodatage

- `timestamp_utc` = temps de l'événement (moment de la mesure). `ingestion_ts_utc` = temps d'ingestion
  (arrivée dans Kafka). Les deux restent séparés.
- Les horloges des stations sont synchronisées par NTP. Un `timestamp_utc` sans fuseau horaire est refusé.
- Un `timestamp_utc` situé **plus de 30 secondes dans le futur** est rejeté (horloge déréglée).

## 6. Doublons (MQTT QoS 1)

- En QoS 1, un message peut être livré plusieurs fois. Le rejeu Kafka peut aussi renvoyer des messages déjà traités.
- Un renvoi garde **le même `event_id`** : la station crée l'identifiant une seule fois par mesure.
- Le consommateur ignore tout message dont l'`event_id` a déjà été vu, et le compte comme doublon.

## 7. Politique de retard

- Pour chaque station, un message plus ancien que le dernier message accepté est toléré jusqu'à **60 secondes**
  de retard (cas d'une courte reconnexion Wi-Fi). Il est alors placé dans la bonne fenêtre selon son `timestamp_utc`.
- Au-delà de 60 secondes, il est rejeté.

## 8. Codes de rejet (journalisés et comptés)

| Code | Cause |
|---|---|
| `json_invalide` | Le message n'est pas du JSON lisible |
| `schema_invalide` | Champ manquant, champ en trop, mauvais type ou mauvaise `schema_version` |
| `station_incoherente` | `station_id` différent de la clé Kafka |
| `valeur_impossible` | Une mesure hors des plages de niveau 1 |
| `horodatage_futur` | `timestamp_utc` plus de 30 s dans le futur |
| `doublon` | `event_id` déjà reçu |
| `retard_excessif` | Plus de 60 s de retard sur le dernier message de la station |

Les messages acceptés portent `quality_flag` = `ok`, `missing` ou `suspect`.

## 9. Versionnement

- Ajout d'un champ facultatif → version `1.1`.
- Suppression ou changement de sens d'un champ → version `2.0`, avec un nouveau fichier de schéma.
- Une version ne se modifie jamais après sa validation : on en crée une nouvelle.

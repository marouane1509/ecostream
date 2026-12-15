# Contrat de données — mesure environnementale (version 1.1)

Ce document fixe le format **unique** d'un message de mesure EcoStream.
Les ESP32 et le simulateur l'envoient, le consommateur temps réel le vérifie,
l'IA et la base de données le réutilisent. Toute modification passe par une
pull request relue par toute l'équipe et change `schema_version`.

Fichiers associés :
- `measurement_v1.schema.json` : le même contrat au format JSON Schema ;
- `example_measurement_v1.json` : un exemple de message valide ;
- `clean_v1.schema.json` et `example_clean_v1.json` : message de sortie `environment.clean` (section 10) ;
- `alert_v1.schema.json` et `example_alert_v1.json` : message de sortie `environment.alerts` (section 11).

> **Nouveautés de la version 1.1** (consigne « Phase 01 » du professeur, 2026-12-07) : une station est formée de
> **3 ESP32**, un par grandeur, qui émulent leurs valeurs ; la pression émulée est de **2 à 2,5 bar** ;
> nouvelles plages (section 3) et nouvelle règle « missing » (section 4). Les noms et les types des champs ne changent pas.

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
| `event_id` | texte (UUID) | — | Identifiant unique de la mesure, créé **une seule fois** par l'appareil qui l'envoie |
| `schema_version` | texte | — | Toujours `"1.1"` pour cette version |
| `station_id` | texte | — | Format `stationNN` (ex. `station01`) ; identique à celui du topic MQTT |
| `timestamp_utc` | texte (ISO 8601) | — | Heure de la mesure (temps de l'événement), en UTC : `2026-12-02T14:03:05Z` ou `+00:00` |
| `temperature_c` | nombre ou `null` | °C | Température |
| `humidity_pct` | nombre ou `null` | % | Humidité relative |
| `pressure_hpa` | nombre ou `null` | hPa | Pression ; **1 bar = 1 000 hPa** (2,5 bar s'envoie `2500`) |
| `pm25_ugm3` | nombre ou `null` | µg/m³ | Particules fines PM2.5 ; `null` si la station n'a pas de capteur |
| `source` | texte | — | `"sensor"` (valeur lue sur un vrai capteur) ou `"synthetic"` (valeur émulée ou simulée) |
| `quality_flag` | texte | — | `"ok"`, `"missing"` ou `"suspect"` ; les appareils envoient `"ok"`, le consommateur le recalcule |

### Composition des stations

| Station | Appareils | Ce que chaque message contient |
|---|---|---|
| `station01` | 3 ESP32 : ESP1 émule la **température**, ESP2 la **pression**, ESP3 l'**humidité** | **Une seule** mesure renseignée (celle de l'ESP), les trois autres à `null` ; `source = "synthetic"` (valeurs émulées) |
| `station02` | Simulateur Python (2ᵉ station logique demandée par M1) | Les 3 mesures dans le même message ; `source = "synthetic"` |

- Les 3 ESP32 de `station01` publient sur **le même topic** (`env/stations/station01/measurements`)
  avec le **même** `station_id` ; chacun crée ses propres `event_id`.
- Les fenêtres glissantes (section 10) regroupent les messages des 3 ESP32 : chaque grandeur est calculée
  à partir des messages qui la contiennent.

## 3. Plages de valeurs (deux niveaux)

| Grandeur | Niveau 1 : impossible → message **rejeté** | Niveau 2 : hors de la plage normale → `quality_flag = "suspect"` |
|---|---|---|
| `temperature_c` | hors de [−40 ; 85] | hors de [−1 ; 15] |
| `humidity_pct` | hors de [0 ; 100] | hors de [10 ; 15] |
| `pressure_hpa` | hors de [0 ; 5000] | hors de [2000 ; 2500] |
| `pm25_ugm3` | négative | supérieure à 500 |

- Niveau 1 : valeurs qu'aucune mesure ne peut donner. Température et humidité : limites de fonctionnement du
  capteur BME280 (fiche technique Bosch). Pression : une pression négative n'existe pas ; au-delà de 5 000 hPa
  (5 bar, le double du maximum émulé) c'est forcément une erreur. C'est une **erreur de mesure**.
- Niveau 2 : la **plage normale** de chaque émulateur, donnée par le professeur (température −1 à 15 °C,
  pression 2 à 2,5 bar, humidité 10 à 15 %). Le message est **gardé** et marqué `suspect` :
  il peut s'agir d'un **vrai changement** de l'environnement.

## 4. Valeurs manquantes

- Une mesure à `null` veut dire « pas envoyée par cet appareil » : c'est normal pour un ESP32 qui n'émule qu'une grandeur.
- Si **aucune** des trois mesures `temperature_c`, `humidity_pct`, `pressure_hpa` n'a de valeur, le message est accepté
  avec `quality_flag = "missing"` (l'appareil n'a rien mesuré).
- Une valeur `null` n'entre jamais dans les statistiques glissantes.
- `pm25_ugm3 = null` est normal (capteur facultatif) et ne change pas `quality_flag`.

## 5. Horodatage

- `timestamp_utc` = temps de l'événement (moment de la mesure). `ingestion_ts_utc` = temps d'ingestion
  (arrivée dans Kafka). Les deux restent séparés.
- Les horloges des appareils sont synchronisées par NTP. Un `timestamp_utc` sans fuseau horaire est refusé.
- Un `timestamp_utc` situé **plus de 30 secondes dans le futur** est rejeté (horloge déréglée).

## 6. Doublons (MQTT QoS 1)

- En QoS 1, un message peut être livré plusieurs fois. Le rejeu Kafka peut aussi renvoyer des messages déjà traités.
- Un renvoi garde **le même `event_id`** : l'appareil crée l'identifiant une seule fois par mesure.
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

- Ajout d'un champ facultatif ou changement de règles sans changer les champs → version `1.x`
  (ex. `1.1` : nouvelles plages et nouvelle règle « missing »).
- Suppression ou changement de sens d'un champ → version `2.0`, avec un nouveau fichier de schéma.
- Une version ne se modifie jamais après sa validation : on en crée une nouvelle.
- Les messages de sortie (sections 10 et 11) portent la même `schema_version` que le contrat.
- Historique : `1.0` (2026-12-02, première version) ; `1.1` (2026-12-07, consigne « Phase 01 » : 3 ESP32 par station, pression en bar).

## 10. Message de sortie `environment.clean` (mesures nettoyées)

Produit par le consommateur temps réel pour **chaque mesure acceptée** (un message rejeté ne produit rien ici).
Topic Kafka `environment.clean`, clé = `station_id`. Schéma : `clean_v1.schema.json`.

| Champ | Type | Règle |
|---|---|---|
| `schema_version` | texte | Toujours `"1.1"` |
| `event_id`, `station_id`, `timestamp_utc`, `source` | — | Repris tels quels du message d'origine |
| `temperature_c`, `humidity_pct`, `pressure_hpa`, `pm25_ugm3` | nombre ou `null` | Repris tels quels (déjà dans les plages de niveau 1) |
| `ingestion_ts_utc` | texte ISO 8601 UTC ou `null` | Recopié depuis l'en-tête Kafka ; `null` si l'en-tête est absent |
| `processed_ts_utc` | texte ISO 8601 UTC | Moment du traitement par le consommateur |
| `quality_flag` | texte | Recalculé : `missing` si aucune des 3 mesures principales n'a de valeur, sinon `suspect` si une valeur est hors niveau 2, sinon `ok` |
| `suspect_fields` | liste de noms de champs | Les mesures hors niveau 2 (liste vide si aucune) |
| `window_1min`, `window_5min` | objet | Statistiques glissantes, voir ci-dessous |

Fenêtres glissantes :
- calculées sur le **temps de l'événement** (`timestamp_utc`), pour la **même station** : la fenêtre 1 min contient
  les mesures acceptées dont l'heure est dans les 60 s qui précèdent la mesure courante (elle comprise), la fenêtre 5 min les 300 s ;
- grandeurs calculées : `temperature_c`, `humidity_pct`, `pressure_hpa` (pas `pm25_ugm3`, absent des deux stations) ;
- pour chaque grandeur : `n` (nombre de valeurs utilisées), `mean`, `min`, `max`, `std` (écart-type de population) ;
- les valeurs `null` sont exclues ; les valeurs `suspect` sont incluses (elles peuvent être un vrai changement) ;
- si aucune valeur n'est disponible pour une grandeur, ses statistiques valent `null`.

## 11. Message de sortie `environment.alerts` (anomalies)

Produit quand un détecteur d'anomalies signale une mesure. Topic Kafka `environment.alerts`, clé = `station_id`.
Schéma : `alert_v1.schema.json`. Une alerte est un **signal algorithmique**, pas un constat officiel.

| Champ | Type | Règle |
|---|---|---|
| `schema_version` | texte | Toujours `"1.1"` |
| `alert_id` | texte | `event_id` + `:` + `detector` (ex. `…8e14:statistique`) : même mesure et même détecteur = même identifiant, donc pas de doublon après un rejeu |
| `event_id`, `station_id`, `timestamp_utc` | — | Ceux de la mesure qui a déclenché l'alerte |
| `detected_ts_utc` | texte ISO 8601 UTC | Moment de la détection |
| `detector` | texte | `statistique` (base robuste : z-score glissant ou IQR) ou `isolation_forest` (modèle d'IA) |
| `field` | texte ou `null` | Grandeur en cause ; `null` si le détecteur regarde plusieurs grandeurs à la fois |
| `value` | nombre ou `null` | Valeur de la grandeur en cause ; `null` si `field` est `null` |
| `score` | nombre | Score d'anomalie du détecteur |
| `threshold` | nombre | Seuil au-delà duquel l'alerte est levée |
| `message` | texte (200 caractères max) | Phrase courte affichée sur le tableau de bord |

- Une absence de données (station muette) n'est **pas** une alerte en v1 : elle est suivie par l'indicateur de
  fraîcheur du tableau de bord.

## 12. Message de sortie `environment.rejects` (messages rejetés)

Produit par le consommateur temps réel pour **chaque message de `environment.raw` rejeté** (codes de la section 8,
`doublon` compris). Topic Kafka `environment.rejects`, clé = `station_id` lu dans la clé Kafka (vide si absente).
Sert au stockage pour compter, par jour, les rejets et les doublons (`daily_quality_report`).

| Champ | Type | Règle |
|---|---|---|
| `schema_version` | texte | Toujours `"1.1"` |
| `reject_id` | texte | `topic:partition:offset` du message brut (ex. `environment.raw:0:42`) : le même message rejeté deux fois (redémarrage, rejeu) garde le même identifiant, donc pas de doublon en base |
| `code` | texte | Code de rejet de la section 8 |
| `station_id` | texte ou `null` | Clé Kafka du message brut ; `null` si absente |
| `raw_topic`, `raw_partition`, `raw_offset` | texte, entier, entier | Où retrouver le message brut dans Kafka |
| `rejected_ts_utc` | texte ISO 8601 UTC | Moment du rejet |

- Le contenu du message brut n'est pas recopié (il peut être illisible) : on le relit dans `environment.raw`
  avec `raw_partition` et `raw_offset`.
- Après un redémarrage, la mémoire des doublons du consommateur repart de zéro : un doublon dont l'original est
  arrivé avant le redémarrage n'est pas compté ici, il est absorbé par la clé primaire `event_id` en base.

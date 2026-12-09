# streaming/ — contrôle qualité et calcul en continu (R4)

Ce dossier contient le consommateur permanent du projet. Il lit chaque mesure brute de `environment.raw`,
la contrôle, écarte les doublons, calcule des statistiques glissantes par station et publie le résultat
dans `environment.clean`.

Tâches du sujet couvertes :
- **M4** : contrôle du schéma, des unités et des plages, des valeurs manquantes, de l'ordre temporel et des doublons ;
  nombre d'événements rejetés journalisé.
- **M5** : consommateur Python permanent ; moyenne, min, max et écart-type sur 1 min et 5 min par station ;
  publication des résultats nettoyés.

Toutes les règles appliquées viennent du contrat de données : `schemas/README.md` (version 1.1).

## Place dans la chaîne

```
ESP32 / simulateur ──MQTT──▶ Mosquitto ──▶ pont MQTT → Kafka ──▶ environment.raw ──▶ consommateur R4 ──▶ environment.clean
```

## Les fichiers

| Fichier | Rôle |
|---|---|
| `validation.py` | Contrôles d'un message seul : JSON lisible, schéma, `station_id` = clé Kafka, valeurs impossibles, horodatage futur ; calcul de `quality_flag` |
| `dedup.py` | Mémoire des `event_id` déjà vus (doublons dus au QoS 1 de MQTT) |
| `windows.py` | Fenêtres glissantes 1 min et 5 min par station, politique de retard |
| `pipeline.py` | Enchaîne les trois briques et fabrique le message `environment.clean` ; compte les messages reçus, acceptés et rejetés |
| `consumer.py` | La boucle Kafka : lit `environment.raw`, appelle le pipeline, publie dans `environment.clean`, journalise |

Seul `consumer.py` dépend de Kafka. Les quatre autres fichiers n'utilisent que la bibliothèque standard de Python
et se testent sans aucun service lancé.

## Lancer le consommateur

Prérequis : Kafka démarré et les topics créés (`docs/demarrer_10_minutes.md`), environnement Python de l'équipe activé.

Depuis le dossier `ecostream` :

```
python -m streaming.consumer
```

Arrêt : `Ctrl + C`. Le consommateur valide ses derniers offsets, puis affiche son bilan.

Exemple de journal (test du 2026-12-07 avec `infra/produce_example.py --count 5`) :

```
INFO démarrage : environment.raw -> environment.clean, groupe ecostream-qualite, Kafka localhost:9092
INFO bilan : reçus=5, acceptés=5, rejetés={}
```

Chaque message rejeté donne une ligne `rejet <code> : partition <p>, offset <o>`. Une ligne de bilan est écrite
toutes les 60 s.

### Réglages (variables d'environnement)

| Variable | Valeur par défaut | Rôle |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Adresse de Kafka |
| `KAFKA_TOPIC_RAW` | `environment.raw` | Topic lu |
| `KAFKA_TOPIC_CLEAN` | `environment.clean` | Topic écrit |
| `KAFKA_GROUP_QUALITE` | `ecostream-qualite` | Groupe de consommateurs : Kafka y retient la progression dans `environment.raw` |

## Traitement d'un message

Les contrôles s'arrêtent au premier échec. Le code de rejet est celui de la section 8 du contrat.

| Ordre | Contrôle | Code de rejet |
|---|---|---|
| 1 | Le message est du JSON lisible (octets non UTF-8 et imbrication excessive refusés sans planter) | `json_invalide` |
| 2 | Les 10 champs, pas un de plus, avec les bons types et `schema_version` = `"1.1"` (NaN, Infinity ou `true` à la place d'un nombre sont refusés) | `schema_invalide` |
| 3 | `station_id` du message égal à la clé Kafka (une clé absente est refusée) | `station_incoherente` |
| 4 | Aucune mesure hors des plages physiquement possibles (niveau 1, section 3) | `valeur_impossible` |
| 5 | `timestamp_utc` au plus 30 s dans le futur | `horodatage_futur` |
| 6 | `event_id` jamais reçu | `doublon` |
| 7 | Retard d'au plus 60 s sur la mesure la plus récente de la station | `retard_excessif` |

Un message accepté reçoit un `quality_flag` recalculé : `missing` si température, humidité et pression valent toutes
`null` ; sinon `suspect` si une mesure sort des plages normales (niveau 2), avec la liste des champs dans
`suspect_fields` ; sinon `ok`.

Le message publié suit la section 10 du contrat (`schemas/clean_v1.schema.json`) : la mesure d'origine,
`ingestion_ts_utc` (en-tête posé par le pont), `processed_ts_utc` (heure du traitement), `quality_flag`,
`suspect_fields`, `window_1min` et `window_5min`. La clé Kafka reste le `station_id`.

## Fenêtres glissantes

- Fenêtre 1 min = les mesures de la station dont l'heure est dans (t − 60 s ; t], où t est l'heure de la mesure traitée.
  Même principe sur 300 s pour la fenêtre 5 min.
- Le temps utilisé est le **temps de l'événement** (`timestamp_utc`), pas l'heure d'arrivée.
- Pour chaque grandeur : nombre de valeurs, moyenne, min, max, écart-type (de population). Les `null` sont exclus ;
  une grandeur sans aucune valeur dans la fenêtre vaut `null`.
- Les 3 ESP32 de `station01` envoient chacun une grandeur : la fenêtre de la station regroupe leurs messages.
- Une mesure en retard de 60 s au plus est rangée à sa place dans l'historique ; au-delà, elle est rejetée.
- L'historique gardé par station couvre 360 s (5 min + 60 s de retard toléré) : la mémoire reste bornée.

## Garanties et limites

- **Au moins une fois.** Les offsets de `environment.raw` sont validés toutes les 5 s, et seulement après la
  confirmation par Kafka de tous les messages publiés dans `environment.clean` (producteur `acks=all`). Si un envoi
  échoue, le consommateur s'arrête sans valider : au redémarrage, les messages concernés sont relus.
- **Doublons.** La mémoire des `event_id` garde les 100 000 derniers identifiants (environ 12,7 Mo, mesuré avec
  `tracemalloc`). Elle est en mémoire vive : après un redémarrage ou un rejeu, des messages déjà publiés peuvent
  l'être une seconde fois. Le stockage doit donc rester idempotent (clé primaire `event_id`).
- **Plusieurs consommateurs.** La clé Kafka étant le `station_id`, tous les messages d'une station arrivent dans
  la même partition, donc chez le même consommateur du groupe. Lancer un second consommateur avec le même groupe
  répartit les partitions sans mélanger les stations. Seule réserve : quand une partition change de consommateur,
  celui qui la reprend part d'une mémoire vide pour ses fenêtres et ses doublons.
- **Alertes.** La publication dans `environment.alerts` (section 11 du contrat) n'est pas encore branchée ; elle
  attend la fonction de détection d'anomalies (M6).

## Rejeu

Pour retraiter tout l'historique de `environment.raw` : arrêter le consommateur, remettre le groupe
`ecostream-qualite` au début avec `infra/reset_offsets.sh` (voir `docs/demo_rejeu.md`), puis relancer le consommateur.

## Tests

```
python -m pytest
```

- `tests/test_validation.py`, `test_dedup.py`, `test_windows.py`, `test_pipeline.py`, `test_consumer.py` :
  sans Kafka (le dernier utilise de faux messages Kafka).
- `tests/test_kafka_integration.py::test_raw_vers_clean` : un message écrit dans `environment.raw` doit ressortir
  dans `environment.clean`. Il demande Kafka et le consommateur lancé dans un autre terminal :

```
$env:TEST_CLEAN="1"; python -m pytest -m integration -v
```

Résultat du 2026-12-07 sur le PC de Marouane, avec Kafka et le consommateur lancés : 66 tests réussis.

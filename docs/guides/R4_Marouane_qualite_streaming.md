# Guide R4 — Qualité des données & streaming temps réel (Marouane)

> Prérequis : avoir fait le guide `00_demarrage_commun.md`.
> Tâches du sujet : **M4** — versionner le contrat JSON ; contrôler schéma, unités, valeurs manquantes, valeurs incohérentes,
> ordre temporel et doublons ; journaliser le nombre d'événements rejetés.
> **M5** — consommateur Python **permanent**, statistiques glissantes sur **1 min et 5 min** (moyenne, min, max, écart-type)
> **par station**, publication des résultats nettoyés.
> Tes dossiers : `schemas/`, `streaming/` · Branches : `r4/...`
> Légende : ✅ tu dois voir ça · ⚠️ piège fréquent · 🔶 à vérifier · 💡 conseil

---

## 0. Ta mission en une phrase
Tu es le **cœur** de la chaîne : tu lis les messages bruts dans Kafka, tu jettes ou signales les mauvais,
tu calcules des statistiques en continu, et tu republies des données propres (et les alertes) pour la suite.

## 1. Ce que tu vas apprendre (les notions les plus « streaming » du projet)
| Notion | Pourquoi ça te concerne |
|---|---|
| **Consumer group** | Ton consommateur a un `group.id` ; Kafka retient où il en est (ses offsets). |
| **Commit des offsets** | Si tu valides l'offset **après** traitement → « au moins une fois » (at-least-once) : rien n'est perdu, mais des doublons sont possibles. |
| **Doublons** | MQTT QoS 1 + at-least-once + rejeu = le même `event_id` peut arriver plusieurs fois → tu dois les éliminer. |
| **Temps de l'événement vs temps d'ingestion** | `timestamp_utc` = quand la mesure a été prise ; l'en-tête du pont = quand elle est arrivée. Tes fenêtres utilisent le **temps de l'événement**. |
| **Événement en retard** | Un message peut arriver après des messages plus récents (réseau, reconnexion). Il faut une **politique** : jusqu'à quel retard on l'accepte. |
| **Fenêtre glissante** | « Les 60 dernières secondes » qui avancent avec le temps, par station. |

## 2. Ce dont tu as besoin
Docker (Kafka d'Asmae) · le simulateur de Samir (pour avoir des messages sans matériel) · `confluent-kafka` dans ton `.venv`.

---

## Semaine 1 — Le contrat JSON (à faire **avec toute l'équipe**, en premier)

> ✅ **FAIT** : contrat v1.0 validé par l'équipe et fusionné dans `main` (pull request n°1) : `schemas/README.md`,
> `schemas/measurement_v1.schema.json`, `schemas/example_measurement_v1.json`. Les codes de rejet à utiliser dans le consommateur
> sont ceux de la **section 8** du `schemas/README.md` (ils remplacent les noms proposés plus bas).

### Étape 1 — Écrire `schemas/measurement_v1.json` + `schemas/README.md`
Point de départ : le tableau de la **section 3 du sujet**. Pour chaque champ, décide en équipe :
| Champ | À préciser |
|---|---|
| `event_id` | UUID v4, obligatoire, unique. |
| `schema_version` | Valeur exacte (`"1.1"` depuis le 2026-12-07), et la règle : on la change à chaque modification du contrat. |
| `station_id` | Format (ex. `station01`). |
| `timestamp_utc` | ISO 8601 en UTC avec `Z`. |
| `temperature_c`, `humidity_pct`, `pressure_hpa` | **Plage plausible** de chaque mesure (🔶 partir des limites de la fiche technique du BME280, puis resserrer à des valeurs réalistes pour une salle ou une rue). |
| `pm25_ugm3` | Nombre ou `null` (optionnel). |
| `source` | `sensor` ou `synthetic`. |
| `quality_flag` | `ok`, `missing`, `suspect` : qui le remplit, et quand. |

Le sujet demande aussi d'écrire dans ce protocole :
- comment on traite une **valeur manquante** ;
- les **doubles publications MQTT QoS 1** (→ déduplication par `event_id`) ;
- la **politique de retard** (ex. : accepté si moins de X secondes de retard, sinon rejeté et compté) — 🔶 X à choisir et justifier.
💡 Le format « JSON Schema » est un standard pour décrire un JSON ; le valider en Python demande une bibliothèque
supplémentaire (`jsonschema`) → hors liste du cours : soit tu la justifies, soit tu codes les contrôles à la main (c'est faisable et plus pédagogique).

---

## Semaine 2 — Le consommateur permanent

### Organisation des fichiers (proposée)
| Fichier | Rôle | Testable seul ? |
|---|---|---|
| `streaming/validation.py` | Fonctions pures : un message en entrée → « valide » ou « rejeté + raison » | ✅ oui (tests unitaires faciles) |
| `streaming/dedup.py` | Mémoire des `event_id` déjà vus (taille limitée) | ✅ oui |
| `streaming/windows.py` | Fenêtres 1 min / 5 min par station + calcul des stats | ✅ oui |
| `streaming/consumer.py` | La boucle Kafka qui assemble tout | intégration |
Lancement : `python -m streaming.consumer` (style du cours).
💡 Garde la logique **hors** de la boucle Kafka : tu pourras la tester sans Kafka, et l'expliquer facilement à l'oral.

### Étape 2 — Lire `environment.raw`
- `confluent_kafka.Consumer` avec : `bootstrap.servers` (depuis `.env`), `group.id` (ex. `streaming-v1`),
  `auto.offset.reset` = `earliest`, `enable.auto.commit` = `false` (tu valides toi-même).
- Boucle : `msg = consumer.poll(1.0)` → si `None` on continue ; si `msg.error()` on journalise ; sinon on traite.
- ✅ Premier test : afficher simplement chaque message reçu du simulateur.
- ⚠️ Un `group.id` déjà utilisé reprend là où il s'était arrêté : si « rien n'arrive », c'est peut-être qu'il a déjà tout lu.

### Étape 3 — Les contrôles (M4), dans cet ordre
1. **Format** : le message est-il du JSON lisible ? → sinon rejet `json_invalide`.
2. **Schéma** : tous les champs obligatoires présents ? bons types ? bonne `schema_version` ? → sinon `schema_invalide`.
3. **Valeurs manquantes** : champ `null` alors qu'il est obligatoire → `valeur_manquante` (ou `quality_flag = missing` selon votre contrat).
4. **Unités / plages** : valeur hors plage plausible → `valeur_incoherente` (ou `suspect`).
5. **Doublon** : `event_id` déjà vu → `doublon` (ignoré, mais compté).
6. **Ordre temporel** : `timestamp_utc` plus ancien que le dernier vu pour cette station, au-delà de la tolérance → `retard_excessif`.
- Chaque rejet : **compteur par raison** + journalisation régulière (ex. toutes les 30 s :
  `reçus=…, valides=…, rejetés={doublon: 3, valeur_incoherente: 1, …}`). C'est exactement ce que demande M4.
- ⚠️ La déduplication garde les `event_id` en mémoire : limite la taille (ex. les N derniers, ou les X dernières minutes),
  sinon la mémoire grossit sans fin. Explique ce choix dans le rapport.

### Étape 4 — Les fenêtres glissantes (M5)
- Pour **chaque station**, garde les mesures valides des 5 dernières minutes (une `collections.deque` par station convient bien).
- À chaque nouvelle mesure : retirer celles plus vieilles que 5 min (en **temps de l'événement**), puis calculer pour
  **1 min** et **5 min** : moyenne, min, max, écart-type, pour chaque grandeur (température, humidité, pression).
- Module `statistics` de Python : `mean`, `pstdev` ou `stdev` (⚠️ `stdev` exige au moins 2 valeurs ; choisis et explique lequel).
- ✅ Test : avec le simulateur à 1 message / 3 s, une fenêtre de 1 min doit contenir environ 20 mesures.

### Étape 5 — Publier les résultats
- **`environment.clean`** : la mesure validée + ses statistiques 1 min et 5 min, clé = `station_id`.
- **`environment.alerts`** : quand le détecteur de Mathilde (R5) signale une anomalie (elle te fournit une fonction à appeler).
  En attendant, tu peux brancher une règle simple (seuil) pour tester le circuit.
- ✅ **FAIT** (pull request n°3) : formats de sortie dans `schemas/README.md` sections 10 et 11, `schemas/clean_v1.schema.json`,
  `schemas/alert_v1.schema.json` et leurs exemples. Ton programme doit produire **exactement** ces messages.

### Étape 6 — Valider l'offset au bon moment
- Ordre : traiter → produire dans `clean`/`alerts` → `consumer.commit(message=msg)` (ou un commit groupé toutes les N secondes).
- Conséquence : **at-least-once**. Si le programme plante entre la production et le commit, le message sera retraité au redémarrage
  → c'est pour ça que la déduplication et des écritures **idempotentes** en aval sont nécessaires. À savoir expliquer à l'oral.

### Étape 7 — Arrêt propre
Ctrl + C → `consumer.close()` (rend la main au groupe proprement) et `producer.flush()`.

---

## Semaines 3 et 4
- S3 : intégrer le détecteur de Mathilde ; tester le **rejeu** avec Asmae (le consommateur retraite tout ; sa mémoire des `event_id` repart vide, donc `environment.clean` reçoit les mesures en double, et c'est la clé primaire `event_id` de Kenza qui les écarte). Fait le 2026-12-10 : voir `docs/demo_rejeu.md`.
- S4 : campagne de 20 min ; tes compteurs de rejets sont des résultats du rapport.
- Rapport : contrat de données, règles de validation, déduplication, politique de retard, fenêtres, garantie at-least-once.

## Tes interfaces avec les autres
| Avec | Quoi |
|---|---|
| Toute l'équipe | Contrat d'entrée `schemas/measurement_v1.json`. |
| Yahia (R2) | Clé Kafka et nom de l'en-tête « heure d'ingestion » dans `environment.raw`. |
| Mathilde (R5) | La fonction de détection à appeler (entrées / sorties). |
| Kenza (R6) | Formats de `environment.clean` et `environment.alerts`. |
| Asmae (R3) | Démo de rejeu, test d'intégration. |

## Checklist « fini »
- [ ] Contrat v1 écrit, validé par l'équipe, avec plages, valeurs manquantes, QoS 1, politique de retard.
- [ ] Le consommateur tourne en continu, se relance sans perte.
- [ ] Compteurs de rejets par raison, journalisés.
- [ ] Stats 1 min / 5 min par station publiées dans `environment.clean`.
- [ ] Tests unitaires sur `validation`, `dedup`, `windows`.
- [ ] README dans `streaming/` : lancement, variables `.env`, garanties.

## Docs officielles
confluent-kafka (Python) : https://docs.confluent.io/kafka-clients/python/current/overview.html ·
Configuration des consommateurs Kafka : https://kafka.apache.org/documentation/#consumerconfigs ·
Module statistics : https://docs.python.org/3/library/statistics.html

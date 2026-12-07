# Guide R6 — Stockage, tableau de bord & Airflow (Kenza)

> Prérequis : avoir fait le guide `00_demarrage_commun.md`.
> Tâches du sujet : **M7** — historiser dans PostgreSQL ; afficher séries chronologiques, moyennes glissantes, alertes,
> **fraîcheur** et **taux de données manquantes**. **M8** — DAG Airflow quotidien :
> contrôle qualité → agrégation par station → évaluation du modèle → rapport ; tester **échec, relance et idempotence**.
> Tes dossiers : `database/`, `dashboard/`, `airflow/` · Branches : `r6/...`
> Légende : ✅ tu dois voir ça · ⚠️ piège fréquent · 🔶 à vérifier · 💡 conseil

---

## ✅ Contrat de données v1.1 — ce qui te concerne
> 🆕 **Version 1.1 (2026-12-07, consigne « Phase 01 » du prof)** : `schema_version` = `"1.1"` partout. Les messages de `station01` (3 ESP32) n'ont qu'**une** mesure renseignée, les autres à `null` : c'est normal (pas « manquant »). Pression en hPa, valeurs autour de 2 000 à 2 500. Les fenêtres (`window_stats`) regroupent bien les 3 ESP32. Aucun type de colonne ne change.
Le contrat est validé : lis **`schemas/README.md`, sections 2 et 6**. Proposition de correspondance pour la table `measurements` :

| Champ du contrat | Type PostgreSQL proposé |
|---|---|
| `event_id` | `UUID` **clé primaire** (empêche les doublons, même après un rejeu) |
| `schema_version`, `station_id`, `source`, `quality_flag` | `TEXT` |
| `timestamp_utc` | `TIMESTAMPTZ` |
| `temperature_c`, `humidity_pct`, `pressure_hpa`, `pm25_ugm3` | `DOUBLE PRECISION` (vide autorisé, car `null` possible) |
| + `ingestion_ts_utc` (en-tête Kafka) | `TIMESTAMPTZ` |
| + heure d'insertion en base | `TIMESTAMPTZ` (sert à la latence de M9) |

---

## 📦 Ce que Marouane (R4) a préparé pour toi : les formats de sortie (pull request n°3, dans `main`)

**En clair.** Le programme de Marouane lit les mesures brutes, les vérifie, les nettoie, puis envoie **deux sortes de messages**
dans Kafka. Ce sont **exactement les messages que ton programme (le « sink ») va lire et ranger dans la base** :

| Topic Kafka | Un message = | Exemple à ouvrir |
|---|---|---|
| `environment.clean` | une mesure acceptée + sa qualité (`ok` / `missing` / `suspect`) + ses **moyennes, min, max, écart-type sur 1 min et 5 min** | `schemas/example_clean_v1.json` |
| `environment.alerts` | une anomalie détectée (quelle station, quelle mesure, quelle valeur, quel score, une phrase à afficher) | `schemas/example_alert_v1.json` |

Le détail de chaque champ : **`schemas/README.md`, sections 10 et 11**.

**À quoi ça te sert.**
- Tu peux **écrire tes tables et ton sink dès maintenant**, sans attendre que le programme de Marouane tourne :
  le format ne changera pas (sauf nouvelle version validée).
- Tu peux **tester ton sink avec les deux fichiers d'exemple** : ce sont de vrais messages, au bon format.
- Ton tableau de bord a déjà ses données : courbes (mesures), **moyennes glissantes** (fenêtres 1 et 5 min), **alertes**.

**Proposition de rangement dans tes tables** (🔶 à adapter, c'est ta partie) :

| Table | Ce que tu y mets | Clé primaire (= pas de doublon après un rejeu) |
|---|---|---|
| `measurements` | 1 ligne par message `clean` : `event_id`, `station_id`, `timestamp_utc`, `ingestion_ts_utc` (peut être vide), `processed_ts_utc`, les 4 mesures, `source`, `quality_flag`, `suspect_fields` (`TEXT[]`), + ton heure d'insertion | `event_id` |
| `window_stats` | jusqu'à 6 lignes par message `clean` : 2 fenêtres (60 s, 300 s) × 3 grandeurs (température, humidité, pression) ; colonnes `event_id`, `station_id`, `timestamp_utc`, `window_s`, `field`, `n`, `avg_val`, `min_val`, `max_val`, `std_val` | (`event_id`, `window_s`, `field`) |
| `alerts` | 1 ligne par message `alerts` : `alert_id`, `event_id`, `station_id`, `timestamp_utc`, `detected_ts_utc`, `detector`, `field`, `value`, `score`, `threshold`, `message` | `alert_id` (texte, pas UUID) |

- ⚠️ Dans une fenêtre, une grandeur peut valoir `null` (aucune valeur disponible) : dans ce cas, n'écris **pas** de ligne pour elle.
- ⚠️ Dans une alerte, `field` et `value` peuvent être vides (`null`) quand le modèle regarde plusieurs grandeurs à la fois.
- 💡 Pour le panneau « alertes » : `message` est déjà une phrase en français, prête à afficher.
- 💡 Une station qui n'envoie plus rien ne crée **pas** d'alerte : c'est ton panneau **fraîcheur** qui la montre.

---

## 0. Ta mission en une phrase
Tu rends le projet **visible** et **durable** : les données propres sont rangées dans une base, affichées sur un tableau de bord,
et chaque jour Airflow produit un bilan de qualité.

## 1. Ce que tu vas apprendre
- Concevoir des tables PostgreSQL pour des séries temporelles ; écrire des requêtes **paramétrées** et **idempotentes**.
- Écrire un consommateur Kafka qui alimente une base.
- Construire un tableau de bord.
- Airflow : DAG, tâches, dépendances, relances, idempotence.

## 2. Ce dont tu as besoin
Docker Desktop (PostgreSQL, Grafana et Airflow tournent dedans) · 🔶 Airflow est **gourmand en mémoire** :
vérifie la RAM de ton PC et la mémoire minimale indiquée sur la page « Running Airflow in Docker » de la doc officielle.
💡 Tu peux installer **pgAdmin** ou utiliser `psql` dans le conteneur pour regarder la base.

---

## Semaine 2 — PostgreSQL

### Étape 1 — Se connecter à la base
- PostgreSQL est lancé par le Compose d'Asmae (R3), port **5433** sur ton PC.
- Ligne de commande dans le conteneur :
  `docker compose -f infra/docker-compose.yml exec postgres psql -U <utilisateur> -d <base>` (valeurs de ton `.env`).
  ✅ L'invite `<base>=#` apparaît. `\dt` liste les tables, `\q` pour quitter.

### Étape 2 — Créer les tables (`database/schema.sql`)
Proposition (colonnes détaillées plus haut, dans « 📦 Ce que Marouane (R4) a préparé pour toi ») :
| Table | Contenu | Clé / idempotence |
|---|---|---|
| `measurements` | une ligne par message `environment.clean` | **clé primaire `event_id`** → une mesure rejouée n'est pas insérée deux fois |
| `window_stats` | stats 1 min / 5 min, une ligne par mesure, taille et grandeur (tirées de `window_1min` / `window_5min`) | clé (`event_id`, `window_s`, `field`) |
| `alerts` | une ligne par message `environment.alerts` | **clé primaire `alert_id`** → une alerte rejouée n'est pas insérée deux fois |
| `daily_station_stats` | agrégats quotidiens (écrits par Airflow) | clé (station, jour) |
| `daily_quality_report` | bilan qualité du jour | clé (jour) |
- Colonnes de temps en **`TIMESTAMPTZ`** (avec fuseau), en UTC.
- Garde séparés : heure de l'événement, heure d'ingestion, heure d'insertion en base (utile pour la latence de M9).
- Un index sur `(station_id, timestamp_utc)` pour que les graphiques restent rapides.
- 💡 Le script doit pouvoir être relancé sans erreur : `CREATE TABLE IF NOT EXISTS`.

### Étape 3 — Le « sink » : Kafka → PostgreSQL (`database/sink.py`)
- Consommateur Kafka (comme celui de R4) qui lit `environment.clean` et `environment.alerts`.
- Pilote PostgreSQL : 🔶 `psycopg` (version 3) n'est pas dans la liste des outils du cours → une phrase de justification dans ta PR
  (« il faut un pilote pour parler à PostgreSQL depuis Python »).
- Insertion **paramétrée** (jamais de texte concaténé) et idempotente :
  `INSERT ... ON CONFLICT (event_id) DO NOTHING` (et `ON CONFLICT (alert_id)` pour `alerts`,
  `ON CONFLICT (event_id, window_s, field)` pour `window_stats`).
- 💡 Premier test sans Kafka : lire `schemas/example_clean_v1.json` et `schemas/example_alert_v1.json` et les insérer.
  ✅ Lancer 2 fois → toujours 1 ligne dans `measurements`, 6 dans `window_stats`, 1 dans `alerts`.
- Valider l'offset Kafka **après** le `COMMIT` de la base → at-least-once, et les doublons sont absorbés par la clé primaire.
✅ Test : simulateur → … → `SELECT count(*) FROM measurements;` augmente.

---

## Semaine 2 — Le tableau de bord

### Choix de l'outil (🔶 à valider en équipe, avec justification)
💡 Proposition : **Grafana** — il se connecte directement à PostgreSQL et sait afficher des séries temporelles **sans écrire d'application web**.
(Alternative : une petite application Python ; plus de code à écrire.)
- Image `grafana/grafana` (version précise) ajoutée au Compose avec Asmae ; interface web sur le port 3000 → http://localhost:3000.
- 🔶 Identifiants du premier lancement : voir la doc Grafana ; change le mot de passe au premier login.
- Ajouter la source de données : menu **Connections → Data sources → Add data source → PostgreSQL**.
  ⚠️ Piège classique : depuis Grafana (qui est **dans** Docker), l'adresse de la base est **`postgres:5432`**
  (nom du service + port interne), **pas** `localhost:5433` (ça, c'est depuis ton PC).

### Les panneaux exigés par M7
| Panneau | Idée de requête |
|---|---|
| Séries chronologiques | température/humidité/pression par station dans le temps |
| Moyennes glissantes | depuis `window_stats` (1 min et 5 min) |
| Alertes | tableau des dernières alertes + leur nombre |
| **Fraîcheur** | `now() - max(timestamp_utc)` par station (combien de secondes depuis la dernière mesure) |
| **Taux de données manquantes** | mesures reçues ÷ mesures attendues sur une période (ex. 1 toutes les 3 s → 20 attendues par minute) |
- Exporte le tableau de bord en JSON dans `dashboard/` pour que tout le monde ait **le même** (Grafana permet l'export/import).

---

## Semaine 3 — Airflow

### Étape 1 — Lancer Airflow
- Doc officielle : https://airflow.apache.org/docs/apache-airflow/stable/ → page **« Running Airflow in Docker »**.
  Elle fournit un fichier `docker-compose.yaml` officiel et les étapes d'initialisation : **suis-les dans l'ordre**.
- 🔶 Note la **version exacte** d'Airflow (2.x ou 3.x) : beaucoup d'exemples d'Internet sont pour une autre version
  (les imports changent entre Airflow 2 et 3). Prends les exemples **de la doc de ta version**.
- Interface web : 🔶 généralement http://localhost:8080 ; identifiants par défaut indiqués sur la même page de doc.
- Avec Asmae : intégrer Airflow au projet (même réseau Docker que PostgreSQL, sinon Airflow ne trouvera pas la base) dans un **profil**
  séparé, pour que Mathilde n'ait jamais à le lancer.

### Étape 2 — Comprendre la règle d'or
Airflow lance des **tâches qui se terminent** (ex. « calculer le bilan d'hier »). Il ne remplace **pas** le consommateur
permanent de R4. Question classique de soutenance.

### Étape 3 — Le DAG quotidien (`airflow/dags/ecostream_daily.py`)
4 tâches, dans cet ordre (exigé par M8) :
1. **contrôle qualité** : pour le jour traité, taux de manquants, nb de doublons/rejets, fraîcheur → `daily_quality_report` ;
2. **agrégation par station** : moyenne, min, max par station → `daily_station_stats` ;
3. **évaluation du modèle** : lance le script d'évaluation de Mathilde (R5) ;
4. **rapport** : un fichier (ex. Markdown ou CSV) qui résume le jour.
- Planification : **une fois par jour**. Chaque exécution traite **un jour précis** : celui de la « date logique » d'Airflow
  (pas « maintenant ») → relancer un jour passé donne le même résultat.

### Étape 4 — Idempotence, échec, relance (les 3 tests exigés)
- **Idempotence** : relancer le DAG pour le même jour ne doit pas créer de doublons.
  Méthode simple : dans une transaction, `DELETE` les lignes de ce jour puis `INSERT` ; ou `INSERT ... ON CONFLICT ... DO UPDATE`.
  ✅ Test : lancer 2 fois le même jour → même nombre de lignes.
- **Échec** : fais volontairement échouer une tâche (ex. base arrêtée) → ✅ la tâche passe en rouge, les suivantes ne s'exécutent pas.
- **Relance** : configure des **tentatives automatiques** (`retries`, `retry_delay` dans les paramètres par défaut du DAG),
  puis montre une relance manuelle depuis l'interface (bouton *Clear* sur la tâche). Garde des captures pour le rapport.

---

## Semaine 4
- Pendant la campagne de 20 min : le tableau de bord sert à mesurer la **latence acquisition → dashboard** avec Asmae.
- Rapport : schéma de la base, idempotence du sink, dashboard (captures), DAG, tests échec/relance/idempotence.

## Tes interfaces avec les autres
| Avec | Quoi |
|---|---|
| Marouane (R4) | ✅ Formats de `environment.clean` et `environment.alerts` fixés (PR n°3). Dis-lui si un champ te manque ou te gêne : il fera une nouvelle version. |
| Mathilde (R5) | Script d'évaluation lançable par Airflow et ce qu'il produit. |
| Asmae (R3) | Services PostgreSQL / Grafana / Airflow dans le Compose, ports, profils. |

## Checklist « fini »
- [ ] `database/schema.sql` relançable ; insertions idempotentes.
- [ ] Sink Kafka → PostgreSQL qui tourne en continu.
- [ ] Dashboard avec les 5 éléments de M7, exporté dans `dashboard/`.
- [ ] DAG à 4 tâches ; tests d'échec, de relance et d'idempotence faits et capturés.
- [ ] README dans `database/`, `dashboard/`, `airflow/`.

## Docs officielles
Airflow : https://airflow.apache.org/docs/apache-airflow/stable/ · PostgreSQL : https://www.postgresql.org/docs/ ·
Grafana : https://grafana.com/docs/grafana/latest/ · psycopg : https://www.psycopg.org/psycopg3/docs/

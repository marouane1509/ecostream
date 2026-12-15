
# R6 — Orchestration Apache Airflow

Responsable : Kenza BIZARAN

## Objectif

Automatiser le contrôle qualité, les agrégations
et le reporting quotidien du projet EcoStream.

## Environnement

- Apache Airflow 3.1.0
- Docker
- PostgreSQL
- Réseau Docker : ecostream_default
- Dépôt EcoStream monté en lecture seule dans `/opt/ecostream`
  (la tâche `evaluation_modele` y lit `ml/` et `datasets/`).
  numpy, scikit-learn et joblib sont déjà dans l'image Airflow : rien à installer.

## Lancement

```powershell
docker compose -p ecostream-airflow -f airflow/docker-compose.yml up -d
```

Interface : http://localhost:8085

## Connexion PostgreSQL

Créer une connexion Airflow :

- Connection ID : ecostream_postgres
- Type : Postgres
- Hôte : ecostream-postgres
- Port : 5432
- Base : valeur de `POSTGRES_DB` dans `.env`

Les identifiants doivent être configurés localement.

## DAGs

- ecostream_connection_test : test de connexion.
- ecostream_daily : traitement quotidien.

## Tâches du DAG principal

1. controle_qualite : fraîcheur, taux de données manquantes, doublons et rejets
   du jour → `daily_quality_report`.
2. agregation_stations : moyennes, minimums et maximums par station → `daily_station_stats`.
3. evaluation_modele : rejoue l'évaluation de R5 (`ml/evaluate.py`) sur le jeu
   synthétique étiqueté (précision, rappel, F1 sur la partition test) et compte
   les alertes du jour par détecteur → `daily_model_evaluation`.
4. generation_rapport : rapport JSON du jour (stations, qualité, évaluation du modèle).

### Taux de données manquantes

Calculé sans réglage manuel. Pour chaque station et chaque grandeur envoyée
ce jour-là : valeurs attendues = durée entre la première et la dernière mesure
divisée par la cadence (3 s par défaut, contrat) + 1 ; valeurs reçues = mesures
non nulles de cette grandeur. On compte par grandeur car `station01` est formée
de 3 ESP32 qui envoient chacun une seule grandeur.

Autre cadence pour un lancement : conf `{"cadence_s": 5}`.

Limite : une coupure avant la première ou après la dernière mesure du jour
n'est pas comptée ; elle se voit avec la fraîcheur.

## Planification

Exécution quotidienne à minuit UTC.

Deux tentatives de relance automatique,
espacées d'une minute, en cas d'échec.

## Tests réalisés

- Connexion Airflow vers PostgreSQL.
- Exécution du DAG.
- Génération des rapports JSON.
- Test d'idempotence.
- Test d'échec contrôlé.
- Test de reprise après échec.

## Résultats

Le test d'idempotence du 11 décembre 2026
a conservé une ligne d'agrégation contenant
57 mesures et une ligne de rapport qualité.

Le test d'échec a été réalisé en arrêtant
temporairement PostgreSQL.

## Rapports

Les rapports JSON sont disponibles dans :

/opt/airflow/reports/

## Test du 15 décembre 2026 (taux de manquants et évaluation)

Données d'essai insérées dans PostgreSQL : `station02` (3 grandeurs, toutes
les 3 s pendant 10 min, trou de 60 s) et `station01` (température seule,
5 min sans trou), 2 alertes, 1 doublon et 2 rejets.

- Taux de données manquantes : 8,52 % (60 valeurs manquantes sur 704 attendues,
  résultat attendu).
- Doublons : 1, rejets : 2.
- Évaluation (partition test, par intervalle) : statistique F1 = 0,710,
  isolation_forest F1 = 0,161, identiques aux résultats de R5.
- Durée du DAG : 66 s (dont environ 30 s pour l'évaluation).
- Deuxième lancement pour le même jour : mêmes lignes, aucun doublon (idempotence).

## Limites actuelles

L'évaluation du modèle porte sur le jeu synthétique étiqueté : les données réelles
n'ont pas de vérité terrain. Pour les données du jour, le DAG compte seulement
les alertes par détecteur.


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
- Base : postgres

Les identifiants doivent être configurés localement.

## DAGs

- ecostream_connection_test : test de connexion.
- ecostream_daily : traitement quotidien.

## Tâches du DAG principal

1. controle_qualite
2. agregation_stations
3. evaluation_modele
4. generation_rapport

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

## Limites actuelles

L'évaluation IA reste en attente de l'intégration R5.
Les compteurs de doublons et de rejets doivent
être raccordés aux métriques de R4.

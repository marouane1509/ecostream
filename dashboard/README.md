# R6 — Dashboard Grafana

Responsable : Kenza BIZARAN

## Objectif

Visualiser les données environnementales, les anomalies et les
indicateurs de qualité du projet EcoStream.

## Source de données

Le dashboard lit les données enregistrées dans PostgreSQL.

- Hôte depuis Grafana dans Docker : `postgres`
- Port interne : `5432`
- Base : valeur de `POSTGRES_DB` dans le fichier `.env`
- Utilisateur PostgreSQL en lecture seule : `grafanareader`

## Installation

Depuis la racine du dépôt, créer un fichier `.env` à partir de
`.env.example`, puis renseigner `POSTGRES_PASSWORD`. Le fichier
`.env` et les mots de passe utilisés doivent rester locaux.

Démarrer les services :

```powershell
docker compose --env-file .env -f infra/docker-compose.yml --profile full up -d
```

Sur une installation neuve, créer les tables PostgreSQL :

```powershell
Get-Content -Raw database/schema.sql |
    docker exec -i ecostream-postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

## Compte PostgreSQL en lecture seule

Sur une installation neuve, ouvrir `psql` :

```powershell
docker exec -it ecostream-postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

Dans `psql`, créer le compte qui sera utilisé par la source de données
Grafana. Choisir un mot de passe local et remplacer `<nom_de_la_base>`
par la valeur de `POSTGRES_DB` dans `.env` avant d’exécuter la commande
`GRANT CONNECT`.

```sql
CREATE ROLE grafanareader LOGIN PASSWORD 'mot-de-passe-a-choisir';

GRANT CONNECT ON DATABASE <nom_de_la_base> TO grafanareader;
GRANT USAGE ON SCHEMA public TO grafanareader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafanareader;
```

Quitter `psql` avec `\q`. Ne pas enregistrer le mot de passe dans le dépôt.

Si `grafanareader` existe déjà, ne pas relancer `CREATE ROLE`.
Vérifier ses droits de lecture sur les tables utilisées par le dashboard.

## Connexion à Grafana

Ouvrir http://localhost:3000 sur l’ordinateur qui exécute Docker.
Sur une installation neuve, se connecter avec `admin` / `admin`,
puis choisir un nouveau mot de passe.

Dans Grafana, ajouter une source de données PostgreSQL avec :

- Hôte : `postgres:5432`
- Base : valeur de `POSTGRES_DB` dans `.env`
- Utilisateur : `grafanareader`
- Mot de passe : celui choisi pour `grafanareader`

Enregistrer et tester la connexion à la source de données.

Pour donner accès au dashboard à une autre personne sur la même
installation Grafana, créer un utilisateur Grafana avec le rôle
`Viewer`. Ce compte Grafana est distinct du compte PostgreSQL
`grafanareader`.

## Import du dashboard

Depuis le menu des dashboards dans Grafana, importer le fichier
`dashboard/ecostream_dashboard.json`. Sélectionner la source
PostgreSQL créée précédemment si Grafana le demande.

La version de Grafana et celle du plugin Dynamic Text sont définies
dans `infra/docker-compose.yml`.

## Pages du dashboard

### 1. Monitoring environnemental

- Température, humidité, pression et PM2.5.
- Évolution temporelle des mesures.
- Statistiques glissantes.

### 2. Détection des anomalies

- Visualisation des alertes disponibles.
- Identification des mesures suspectes.
- Résultats IA à intégrer avec R5.

### 3. Qualité et Reporting

- Indicateurs de qualité.
- Fraîcheur des données.
- Agrégations quotidiennes.
- Suivi des données manquantes, selon disponibilité.

## Actualisation

Rafraîchissement automatique toutes les 5 secondes.

## Limites

Les données variables doivent être validées avec les capteurs réels
ou le simulateur R1.

Le taux de données manquantes est calculé chaque jour par le DAG Airflow
(cadence mesurée pour chaque station, voir `airflow/README.md`) et affiché dans le
rapport qualité quotidien.

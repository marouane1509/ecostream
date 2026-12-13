
# R6 — Dashboard Grafana

Responsable : Kenza BIZARAN

## Objectif

Visualiser les données environnementales, les anomalies
et les indicateurs de qualité.

## Source de données

PostgreSQL.

- Hôte Docker : ecostream-postgres
- Port interne : 5432
- Base : postgres
- Utilisateur de lecture : grafanareader

## Interface

http://localhost:3000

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

Les données variables doivent être validées avec
les capteurs réels ou le simulateur R1.

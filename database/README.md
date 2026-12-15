
# R6 — Stockage PostgreSQL

Responsable : Kenza BIZARAN

## Objectif

Stocker et historiser les données environnementales
traitées par le consommateur Kafka R4.

## Fichiers

- schema.sql : création des tables et des index.
- sink.py : insertion des données Kafka dans PostgreSQL.

## Tables

- measurements : mesures environnementales.
- window_stats : statistiques glissantes sur 1 et 5 minutes.
- alerts : alertes et anomalies.
- rejects : messages rejetés par le consommateur R4 (topic environment.rejects),
  utilisés pour compter les rejets et les doublons du jour.
- daily_station_stats : agrégations quotidiennes.
- daily_quality_report : bilan qualité quotidien.
- daily_model_evaluation : évaluation quotidienne du modèle (DAG Airflow).

## Lancement

Depuis la racine du projet :

```powershell
python -m database.sink
```

## Idempotence

La clé primaire event_id et ON CONFLICT DO NOTHING
permettent d'éviter la réinsertion des mesures.

## Tests réalisés

- Connexion à PostgreSQL.
- Insertion des mesures.
- Vérification des données stockées.
- Vérification des statistiques glissantes.

## Limites

Les compteurs de rejets et de doublons viennent de la table rejects
(remplie à partir de environment.rejects). Un doublon arrivé après un
redémarrage du consommateur n'y figure pas : il est absorbé par la clé
primaire event_id de measurements.

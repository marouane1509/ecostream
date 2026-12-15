# R5 · Détection d’anomalies EcoStream

Le module compare un IQR glissant et Isolation Forest pour M6. Il produit les mesures synthétiques et la vérité terrain séparée demandées pour L2. Il fonctionne hors ligne avec le contrat EcoStream v1.1.

## Reproduire l’expérience

Depuis la racine du dépôt, avec Python 3.12. Sur macOS, vérifiez que `python3.12` désigne la version ARM64 si plusieurs Python sont installés.

```bash
python3.12 -m venv ml/.venv
source ml/.venv/bin/activate
python -m pip install -r requirements.txt
python -m ml.inject_anomalies
python -m ml.evaluate
python -m pytest -q -p no:cacheprovider ml/tests
```

Sous Windows, activez l’environnement avec `ml\.venv\Scripts\Activate.ps1`. Le script de génération accepte `--seed` et `--output-dir`. Pour évaluer une autre génération du même protocole, fournissez toujours ensemble `--measurements` et `--ground-truth`. `--output-dir` permet d’isoler une exécution. `--no-figures` désactive le rendu PNG. Les versions des bibliothèques sont celles du `requirements.txt` commun de l’équipe, à la racine du dépôt.

## Jeu de données et protocole

La graine 42, les UUID déterministes et le départ au **1er décembre 2026 à 00:00 UTC** reproduisent le même jeu. Un signal à variation lente et bruit contrôlé suit les plages d’émulation du contrat. `station01` publie des événements monovariés, avec une mesure toutes les trois secondes par grandeur et un décalage d’une seconde entre les trois appareils. `station02` publie les trois grandeurs dans le même événement toutes les trois secondes. La colonne PM2.5 reste vide. La chaîne R4 accepte les pressions émulateur de 2 000 à 2 500 hPa et recalcule la qualité. Les mesures suspectes acceptées participent à l’expérience aussi. `quality_flag` ne participe ni aux caractéristiques ni à la vérité terrain.

- `datasets/measurements_labeled.csv` conserve le nom prévu par le guide. Ses dix colonnes sont celles du contrat v1.1. Les cellules numériques vides représentent les valeurs JSON `null`.
- `datasets/ground_truth.csv` contient `interval_id`, `station_id`, `field`, `start_utc`, `end_utc`, `anomaly_type`, `event_ids` et `partition`. Les fenêtres d’injection sont semi-ouvertes `[début, fin[`. `event_ids` liste, avec le séparateur `|`, les événements concernés. Une absence concerne la station entière et laisse `field` et `event_ids` vides.
- Pour chaque partition d’évaluation, le calendrier contient cinq pics de quelques messages, cinq dérives progressives, cinq gels de plusieurs minutes et cinq absences de station. La durée et l’amplitude varient avec la graine. Deux lignes de test décrivent un seul changement environnemental synchronisé, à raison d’une ligne par station.
- Le calendrier est vérifié avant toute écriture. Chaque fenêtre d’injection commence après au moins cinq minutes dans sa partition. Deux pannes sur la même station sont espacées de cinq minutes après la fin de la première. La récupération après le dernier incident reste dans sa partition. Des incidents sur des stations distinctes peuvent coïncider. Le contrôle négatif reste en dehors des fenêtres de panne et de leur tolérance de dix secondes.

| Segment | Début UTC | Fin UTC exclue | Usage |
|---|---|---|---|
| Ajustement | 00:00 | 06:00 | Ajuster les six modèles, sur du normal |
| Calibration normale | 06:00 | 07:12 | Construire les seuils candidats d’Isolation Forest |
| Validation | 07:12 | 09:36 | Choisir le seuil des deux méthodes |
| Test | 09:36 | 12:00 | Mesurer la performance indépendante |

Les deux premiers segments constituent les 60 % d’apprentissage. Les deux derniers représentent 20 % chacun. Les historiques peuvent utiliser les observations précédentes d’une autre partition. L’extraction reste causale et le test intervient après le choix et la sauvegarde des seuils.

## Méthodes et seuils

- **IQR glissant.** Pour une station et une grandeur, Q1 et Q3 utilisent les observations strictement antérieures dans une fenêtre de cinq minutes. Le score est la distance au bord le plus proche de l’intervalle interquartile lorsque la valeur en sort, divisée par `max(Q3 − Q1, 0,01)`. Ce plancher correspond au pas de l’émulateur et rend le score défini quand la fenêtre est constante. Les candidats sont **1,5, 2, 2,5, 3 et 4**.
- **Isolation Forest.** Un modèle par station et par grandeur permet de traiter les deux formats de publication. Les six variables sont la mesure courante, la moyenne et l’écart-type historiques, la différence à la mesure précédente, l’écart à la moyenne et la longueur de la série identique. Un modèle utilise 100 arbres, au plus 256 observations par arbre, la graine 42 et un seul processus. L’ajustement reçoit 7 180 vecteurs normaux par modèle. Aucune transformation supplémentaire n’est apprise. Le score vaut `-score_samples`. `contamination="auto"` ne fixe pas le seuil opérationnel de R5.
- **Historique.** Les deux méthodes attendent 20 mesures antérieures valides du champ. Un écart supérieur à neuf secondes entre observations du champ réinitialise son historique. Les valeurs `null` sont ignorées et une mesure hors des limites physiques ne participe pas aux caractéristiques. Une série de valeurs identiques reste bornée par les cinq minutes de mémoire. En cas de plusieurs champs au-dessus du seuil, la plus grande valeur du ratio score/seuil détermine l’unique alerte par événement et par détecteur.
- **Calibration.** Les 1 440 scores normaux réservés par modèle donnent les quantiles candidats **0,95, 0,975, 0,99, 0,995 et 0,999**. Pour une configuration candidate, le niveau de quantile est commun et sa valeur observée est propre à chaque modèle. Le quantile 0,999 dépend de très peu de scores de queue malgré cet effectif. La validation maximise le F1 par intervalle, puis minimise les fausses alertes brutes, puis préfère le seuil ou quantile le plus haut. La configuration finale est **k = 3** et **q = 0,999**. Le modèle et les seuils sont figés avant le test.

## Lecture des résultats

L’[analyse rédigée](ANALYSE.md) détaille les résultats de test et la préparation à l’oral. Le [notebook](analyse_r5.ipynb) relit les sorties calculées et permet de refaire les tableaux sans réentraîner les modèles.

| Fichier dans `ml/results/` | Contenu |
|---|---|
| `comparaison.csv` | Précision, rappel, F1, comptes et partition pour les niveaux intervalle et événement |
| `calibration.csv`, `seuils_foret.csv`, `effectifs_foret.csv` | Grilles, scores de validation et effectifs par modèle |
| `intervalles.csv`, `par_type.csv` | Première alerte appariée, délais signés et rappel par type |
| `alertes.csv`, `post_absence.csv`, `changement_reel.csv` | Alertes horodatées, fausses alertes brutes et analyses de contrôle |
| `absences.csv`, `absences_detail.csv` | Évaluation séparée des alarmes de fraîcheur |
| `configuration.json`, `isolation_forest.joblib` | Paramètres figés et forêt entraînée pour l’inférence locale |
| `*.png` | Chronologie de test, comparaison et matrices de confusion, rappel et contrôle négatif |

Une alerte de valeur peut correspondre à un intervalle positif de même station et même champ, à dix secondes près, dans la même partition. Les alertes de même méthode, station, champ et partition forment un épisode tant que l’écart successif ne dépasse pas `max(10 s, 2 × cadence du champ)`. La cadence contractuelle de 3 s donne ici un seuil de 10 s. Un appariement déterministe maximise le nombre de correspondances un-à-un. Un épisode doit contenir une alerte admissible pour être associé. Les épisodes supplémentaires admissibles pour un intervalle déjà retrouvé sont redondants. Un épisode sans alerte admissible est un faux positif. Une alerte individuelle hors de toute fenêtre positive élargie reste une fausse alerte brute, même dans un épisode apparié. Les dénominateurs nuls donnent une métrique égale à zéro.

Au niveau événement, les positifs sont les UUID concernés par les anomalies de valeur. Une alerte rend l’événement positif. La tolérance de dix secondes s’applique uniquement à l’évaluation par intervalle. Les absences et le changement réel sont exclus du rappel des anomalies de valeur. Les faux positifs restent globaux, et le détail par type donne le rappel et le délai des correspondances observées.

Un minuteur distinct déclare une absence à **dernière réception + 9 s** si aucun message n’arrive d’ici là. Le script simule ce délai avec les horodatages du jeu, et mesure les alarmes déclenchées dans les fenêtres d’absence. R6 peut mettre en œuvre la fraîcheur sur les réceptions en temps réel. Les alertes de valeur dans les cinq minutes qui suivent une absence sont aussi comptées à part. Elles restent incluses dans les faux positifs globaux lorsque l’appariement les classe ainsi.

## Intégration R4 · Marouane

Après l’évaluation, le point d’entrée proposé est `from ml.detection import detecter`. Il charge au démarrage le k figé de `ml/results/configuration.json`. Sans fichier étalonné au démarrage, ce point d’entrée reste inactif. Pour obtenir une erreur explicite de configuration au lancement, sélectionner une autre méthode ou pointer vers des résultats dédiés, utilisez la fabrique suivante.

```python
from ml.detection import load_detector

detecter = load_detector("statistique")  # ou "isolation_forest"
alerte = detecter(mesure_clean, historique_station)
```

Passez les messages `environment.clean` déjà acceptés et les messages précédemment reçus de la même station dans la fenêtre. Pour traiter un événement en retard, transmettez les messages disponibles précédant sa date d’événement. Les messages postérieurs à cette date sont filtrés pour éviter les fuites. L’ordre hors ligne ne reproduit pas les retards réseau. Les objets passés sont conservés sans mutation. Un score suffisant produit les six champs du contrat R5, sinon la fonction renvoie `None`. R4 compose `alert_id` avec `event_id:detector` et ajoute `schema_version`, `event_id`, `station_id`, `timestamp_utc` et `detected_ts_utc` avant la publication dans `environment.alerts`.

La forêt est chargée une fois au démarrage via `load_detector`. Utilisez uniquement l’artefact produit localement par cette chaîne d’entraînement. Les deux méthodes ont passé un test de cohérence hors ligne/temps réel. Le raccordement au consommateur Kafka est fait par R4 dans `streaming/alertes.py`. Les mesures déjà `suspect` passent aussi dans le détecteur et peuvent déclencher une alerte (décision d’équipe du 15/12/2026).

## Intégration R6 · Kenza

Après l’ingestion du jeu synthétique dans l’espace de travail du DAG, lancez une tâche finie depuis la racine du dépôt avec l’interpréteur Python 3.12 de R5. Par exemple, la commande suivante peut fonctionner dans un `BashOperator` avec un dossier de sortie propre à l’exécution.

```bash
ml/.venv/bin/python -m ml.evaluate \
  --measurements datasets/measurements_labeled.csv \
  --ground-truth datasets/ground_truth.csv \
  --output-dir "${R5_OUTPUT_DIR:?Définir le dossier de résultats}" --no-figures
```

Le script termine avec un code non nul à la suite d’une erreur de lecture ou d’un contrat incompatible. Une tâche suivante peut lire `comparaison.csv` avec `partition=test` pour le rapport principal. Les écritures remplacent les sorties portant le même nom. Utilisez des dossiers distincts pour des exécutions concurrentes. Pour le flux live sans vérité terrain, publiez des indicateurs de fraîcheur ou de fréquence d’alertes. Les scores supervisés sont calculables après labellisation. Le DAG et le raccordement live restent à vérifier par R6.

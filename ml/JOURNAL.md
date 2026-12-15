# Journal R5 · branche `r5/mathilde-anomaly-detection`

| Phase | État | Modifications et vérification |
|---|---|---|
| 0 · Inventaire | Vérifié | Le dépôt part de `6c11ca4`. `ml/` et `datasets/` contenaient seulement des fichiers de maintien de dossier. Le firmware MQTT R1 et l’interface proposée par R4 existaient déjà. Les règles de pression R4 ont été vérifiées par appel direct à la validation. Le sujet du professeur, fourni à part, confirme M6 et L2. |
| 1 · Jeu de données | Testé | `protocol.py`, `inject_anomalies.py` et les deux CSV sous `datasets/`. La reproduction avec la graine 42 donne 56 630 mesures et 42 lignes de vérité terrain. Le calendrier vérifie l’étanchéité des partitions, les récupérations et la couverture de chaque type. |
| 2 · Modèles et calibration | Testé | `detection.py`, `evaluate.py` et `metrics.py`. IQR et six modèles Isolation Forest utilisent l’historique causal. Les seuils figés ont été sauvegardés avant le calcul des scores du test. L’inférence locale des deux méthodes a été comparée aux alertes du calcul hors ligne. |
| 3 · Analyse | Testé | CSV, configuration et modèle dans `results/`. Cinq figures générées par `figures.py` et vérifiées visuellement. Les cinq cellules du notebook `analyse_r5.ipynb` ont été exécutées. Le README contient les interfaces R4 et R6 et `ANALYSE.md` contient les résultats et les notes pour l’oral. |
| 4 · Vérification locale | Testé | Trois fichiers sous `ml/tests/`. Les exécutions couvrent la reproductibilité, les schémas, l’historique, les seuils, l’évaluation et la cohérence avec les interfaces. Un fichier de vérité de mauvais format a donné le code de sortie 1 sans créer de résultats. |
| 5 · Revue d’équipe et démonstration | En attente | Reproduction indépendante par Yahia. Raccordement Kafka et publication de l’alerte par R4. Exécution du DAG réel et politique de fraîcheur par R6. Campagne de résilience intégrée d’au moins 20 minutes. |

## Registre de vérification

Commandes exécutées depuis la racine d’EcoStream avec Python 3.12.4 ARM64 et les versions dans `ml/requirements.txt`.

```bash
ml/.venv/bin/python -B -m ml.inject_anomalies
ml/.venv/bin/python -B -m ml.evaluate
ml/.venv/bin/python -B -m pytest -q -p no:cacheprovider -m 'not integration' ml/tests tests
```

La commande de tests finale a donné **88 tests réussis, dont 25 R5, et un module d’intégration Kafka ignoré**. Aucun échec dans cette exécution. La vérification inclut les tests R3/R4 existants. Une relance avec `--output-dir` dans un dossier temporaire a donné des fichiers identiques octet pour octet pour les deux CSV de données et les 18 sorties d’évaluation, machine et versions de bibliothèques identiques. La commande R6 avec `--no-figures` a également produit le même CSV de comparaison sans images. Les validations de données et le test de publication vérifient qu’un contrat invalide ou un rendu interrompu préserve la dernière sortie disponible.

Le premier lancement du notebook a été bloqué par le refus local d’ouverture du port de boucle locale. Il a été relancé sur le noyau Jupyter Anaconda disponible pour la lecture des résultats, puis ses cinq cellules ont terminé. Les calculs de génération, d’entraînement et d’évaluation ont été exécutés avec Python 3.12 dans `ml/.venv`.

## Décisions et limites ouvertes

- Le simulateur Python de R1 n’était pas dans le dépôt. Le générateur hors ligne de R5 reprend le format v1.1, la cadence et les plages vérifiées, avec des tendances lentes et du bruit.
- Les dépendances de R5 sont épinglées sous `ml/` pour respecter le périmètre d’écriture approuvé. Le rapprochement avec le fichier commun de l’équipe reste à convenir. Mise à jour du 15/12/2026 : `ml/requirements.txt` est supprimé, les mêmes versions sont dans le `requirements.txt` commun (avec pytest 9.2.0).
- Le plus grand rapport score/seuil sélectionne un champ par détecteur, conformément à l’identité de l’alerte R4. Les mesures suspectes acceptées participent à l’évaluation. La publication live de ces alertes reste à décider avec Marouane.
- Aucun changement au protocole de sélection n’a été décidé à partir des résultats du test. La méthode IQR est le point d’entrée proposé par défaut, et les deux méthodes sont accessibles.
- Codex a assisté la mise en œuvre, l’exécution et la rédaction. Le sujet fourni ne précise pas les règles d’usage de l’IA générative. Les modalités de déclaration restent à vérifier auprès de l’équipe pédagogique.

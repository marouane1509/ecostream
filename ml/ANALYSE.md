# Analyse R5 · Détection d’anomalies sur données EcoStream

## Résultats sur le jeu de test

Les 12 heures de simulation donnent **56 630 événements** dont 42 495 pour `station01` et 14 135 pour `station02`. R4 classe 34 événements comme suspects. Le test contient **15 intervalles d’anomalies de valeur**, **5 absences** et **1 changement environnemental synchronisé**, représenté par 2 intervalles de station. Les 10 955 événements reçus sur le test comprennent 1 190 événements annotés positifs pour les anomalies de valeur.

| Méthode | Précision par intervalle | Rappel | F1 | Intervalles détectés | Épisodes FP | Fausses alertes brutes |
|---|---:|---:|---:|---:|---:|---:|
| IQR glissant | 68,75 % | 73,33 % | **0,710** | 11 sur 15 | 5 | 187 |
| Isolation Forest | 8,96 % | 80,00 % | **0,161** | 12 sur 15 | 122 | 186 |

| Méthode | Précision par événement | Rappel | F1 | VP | FP | FN | VN |
|---|---:|---:|---:|---:|---:|---:|---:|
| IQR glissant | 7,27 % | 1,34 % | **0,023** | 16 | 204 | 1 174 | 9 561 |
| Isolation Forest | 70,85 % | 38,40 % | **0,498** | 457 | 188 | 733 | 9 577 |

L’IQR produit surtout quelques longues séquences de fausses alertes, tandis que les fausses alertes de la forêt sont réparties dans davantage d’épisodes. Leur nombre brut est presque le même. La différence de F1 par intervalle tient surtout aux 122 épisodes faux positifs de la forêt contre 5 pour l’IQR. La forêt garde l’avantage par événement, car elle couvre davantage de points à l’intérieur des pannes. Elle émet aussi 31 épisodes redondants au test. Ce sont des épisodes supplémentaires qui signalent un incident déjà retrouvé.

| Type | IQR glissant | Isolation Forest |
|---|---|---|
| Pic | 5/5, délai médian 0 s | 3/5, délai médian 0 s |
| Dérive | 1/5, délai 65 s | 5/5, délai médian 96 s |
| Valeur figée | 5/5, délai médian 300 s | 4/5, délai médian 2 s |

L’IQR détecte immédiatement les pics qui sortent de la distribution locale. Pendant une dérive lente, les quartiles suivent souvent le décalage. Pour les cinq gels retrouvés par l’IQR, la première alerte arrive à la fin de l’intervalle ou une à deux secondes après. Quand le bruit reprend, l’IQR de la fenêtre encore figée reste très petit. La tolérance d’appariement de dix secondes crédite cet effet de sortie de panne au niveau intervalle. Elle explique une partie de l’écart entre le bon rappel par intervalle et le faible rappel par événement. La forêt utilise l’écart-type historique et la longueur de la répétition. Elle a alerté avant la reprise dans quatre gels et a manqué un gel de pression.

Le minuteur d’absence retrouve **5/5 absences** sur le test, avec **0 fausse alerte** et un délai médian de **8 s**. La forêt a en outre généré **10 alertes après reprise**, toutes fausses, contre zéro pour l’IQR. Une coupure efface l’historique continu du champ. À la fin du redémarrage, la première fenêtre disponible ne contient encore que 20 mesures et peut avoir une moyenne ou une variance inhabituelle. La discontinuité de collecte réduit temporairement la fiabilité des caractéristiques historiques.

Le contrôle négatif dure **420 s**. IQR a produit **1 alerte** et **1 épisode faux positif** dans cette période. La forêt en a produit **22** et **14 épisodes faux positifs**. Ces alertes sont incluses dans les faux positifs du test. La température des deux stations monte puis redescend de façon synchronisée, ce qui suffit parfois à surprendre une méthode locale. Les détecteurs n’utilisent aucune caractéristique inter-stations. Deux signaux corrélés peuvent aussi refléter une cause commune instrumentale, comme un changement d’alimentation. La corrélation seule ne permet donc pas d’établir une cause environnementale.

## Calibration et limites

L’IQR est une référence simple et robuste aux valeurs extrêmes isolées. Isolation Forest adapte sa notion de rareté à plusieurs propriétés de la série et peut réagir à une combinaison inhabituelle. L’ordre chronologique reproduit le cas d’un modèle appliqué à des mesures arrivant après son apprentissage. Une coupure aléatoire placerait des points voisins dans plusieurs jeux et rendrait la comparaison optimiste.

La forêt a été ajustée sur le premier segment normal. La calibration utilise un segment normal postérieur et indépendant de l’ajustement. Ses scores estiment le niveau extrême que peut atteindre un fonctionnement ordinaire sur des observations nouvelles. Le quantile 0,999 s’appuie sur environ un à deux scores d’extrémité par modèle avec 1 440 observations, et l’autocorrélation réduit encore le nombre d’observations indépendantes. Les cinq candidats sont conservés. Le jeu de validation choisit `k = 3` et `q = 0,999` selon le F1 par intervalle, puis le compte brut d’erreurs, puis la hauteur du seuil. Réajuster la forêt aurait déplacé la distribution de ses scores et invalidé les seuils dérivés de l’ancienne forêt. Les deux configurations de test sont donc celles qui ont été figées avant le test.

Les cinq minutes de récupération évitent qu’une panne précédente remplisse encore la fenêtre de référence du même capteur au démarrage de la suivante. Elles se terminent dans leur partition pour préserver la séparation et pouvoir observer les reprises. Le calendrier place plusieurs incidents simultanément sur des stations différentes, dont les historiques sont indépendants.

Les scénarios sont synthétiques, avec une cadence fixe et des pannes programmées. Les intervalles par type restent peu nombreux. Ces résultats éclairent les mécanismes de détection et d’évaluation pour ce jeu. Le bruit, l’irrégularité réseau, la calibration physique des capteurs et les horaires observés en production pourraient modifier les résultats. Le contrôle environnemental représente un seul changement synchronisé. La campagne de résilience d’au moins 20 minutes relève de la démonstration de la chaîne intégrée et reste à réaliser.

## Vérification indépendante et préparation à l’oral

Yahia peut relancer les commandes du [README](README.md), puis vérifier les effectifs et les dix candidats dans `effectifs_foret.csv`, `seuils_foret.csv` et `calibration.csv`. Les choix finaux figurent dans `configuration.json`. Les premières alertes appariées dans `intervalles.csv` permettent de contrôler le rappel des gels et leur délai. Le [journal](JOURNAL.md) indique ce qui a été exécuté et les validations encore ouvertes.

- **Comment fonctionne l’IQR ?** Q1 et Q3 délimitent la moitié centrale des observations. On élargit cette plage de k fois leur écart. La référence est construite avec l’historique disponible avant la mesure.
- **Comment fonctionne la forêt ?** Les arbres choisissent des variables et des coupures aléatoires. Un vecteur inhabituel se retrouve généralement isolé après moins de coupures. Le score utilisé augmente avec l’anormalité.
- **Pourquoi plusieurs caractéristiques ?** La valeur seule montre l’amplitude. La différence montre les ruptures, la dispersion et les répétitions aident à voir les gels, et la référence récente contextualise les niveaux.
- **D’où viendrait une fuite ?** D’une fenêtre centrée, d’un modèle ajusté sur la validation ou d’une décision prise à partir du test. Les observations et labels de test sont réservés au calcul des résultats finaux. Les indicateurs de qualité R4 et les labels injectés sont exclus des caractéristiques.
- **Que mesure F1 ?** La précision divise les vrais positifs par les prédictions positives. Le rappel divise les vrais positifs par les positifs réels. F1 est leur moyenne harmonique. L’unité choisie répond soit à la question « cette panne a-t-elle été signalée ? », soit à « quels événements ont déclenché une alerte ? ».
- **Pourquoi séparer épisodes et alertes ?** Un capteur en panne peut déclencher plusieurs alertes. Le regroupement évite de créditer plusieurs fois le même incident. Le compte brut garde une trace de la charge de notifications, y compris les alertes fausses qui appartiennent à un épisode apparié.
- **Comment détecter une absence ?** Le modèle reçoit des valeurs et a besoin d’un événement pour calculer son score. Un minuteur déclenche au bout de trois périodes sans réception. La fenêtre de reprise explique pourquoi les scores juste après une coupure méritent un suivi séparé.

# Guide R5 — Détection d'anomalies par IA (Mathilde)

> Prérequis : avoir fait le guide `00_demarrage_commun.md` (partie **Mac**).
> Tâche du sujet : **M6** — comparer une base statistique robuste (**IQR ou z-score glissant**) avec **Isolation Forest** ;
> mesurer **précision, rappel, F1 et nombre de fausses alertes** sur des anomalies **injectées et étiquetées** ;
> **séparer apprentissage et évaluation dans le temps**. + le jeu de données synthétique étiqueté (livrable L2).
> Tes dossiers : `ml/`, `datasets/` · Branches : `r5/...`
> Légende : ✅ tu dois voir ça · ⚠️ piège fréquent · 🔶 à vérifier · 💡 conseil

---

## ✅ Contrat de données v1.1 — ce que tu dois respecter
> 🆕 **Version 1.1 (2026-12-07, consigne « Phase 01 » du prof)** : tes données suivent les **plages des émulateurs du prof** : température −1 à 15 °C, pression 2 000 à 2 500 hPa (2 à 2,5 bar), humidité 10 à 15 % (section 3). Une valeur hors de ces plages est marquée `suspect` par la validation, mais reste acceptée tant qu'elle est physiquement possible. Pour `station01`, chaque message ne contient qu'**une** grandeur.
Le contrat est validé : lis **`schemas/README.md`, sections 2, 3 et 4**.
- Ton jeu de données suit **exactement** ce format (mêmes 10 champs, mêmes noms, mêmes unités).
- ⚠️ Important pour tes anomalies : une valeur hors des plages **« impossibles »** (ex. 90 °C) est **rejetée par la validation**
  avant d'arriver à l'IA. Tes **pics** et **dérives** doivent donc rester dans des valeurs physiquement possibles
  (ex. un pic à 38 °C dans une salle à 21 °C) : c'est justement le cas difficile que l'IA doit trouver.
- Une **mesure manquante** peut prendre deux formes : un message avec la valeur `null` (→ `quality_flag = "missing"`),
  ou **aucun message** pendant un moment (une absence). Choisis et étiquette clairement dans ta vérité terrain.
- `quality_flag = "suspect"` (niveau 2 du contrat) est une règle simple de seuil, **pas** ton modèle : ça peut servir de point de comparaison.

---

## 📦 Ce que Marouane (R4) a préparé pour toi : le format des alertes (pull request n°3, dans `main`)

**En clair.** Quand une anomalie est trouvée **en temps réel**, le programme de Marouane envoie un message « alerte »
dans le topic Kafka `environment.alerts`. Kenza (R6) les range dans la base et les affiche sur le tableau de bord.
Le contrat fixe maintenant **ce que contient une alerte** : exemple dans `schemas/example_alert_v1.json`,
détail dans `schemas/README.md`, **section 11**.

| Champ | Ce que ça veut dire | Qui le remplit |
|---|---|---|
| `detector` | `"statistique"` (ta méthode A : z-score glissant **ou** IQR) ou `"isolation_forest"` (ta méthode B) | ta fonction |
| `field` | la grandeur en cause (`temperature_c`, `humidity_pct`, `pressure_hpa`), ou `null` si ton modèle regarde plusieurs grandeurs à la fois (cas normal d'Isolation Forest) | ta fonction |
| `value` | la valeur en cause (`null` si `field` est `null`) | ta fonction |
| `score` | le score d'anomalie (ex. le z-score en valeur absolue, ou le score d'Isolation Forest) | ta fonction |
| `threshold` | le seuil au-delà duquel tu lèves l'alerte | ta fonction |
| `message` | une phrase courte en français (200 caractères max), affichée sur le tableau de bord | ta fonction (ou Marouane) |
| `alert_id`, `event_id`, `station_id`, `timestamp_utc`, `detected_ts_utc` | l'identité de la mesure et l'heure de détection | Marouane |

**À quoi ça te sert.**
- Tu sais **exactement ce que ta fonction de détection doit rendre** à Marouane (étape 7) : pour chaque anomalie trouvée,
  `detector`, `field`, `value`, `score`, `threshold` (et si tu veux `message`). Il s'occupe du reste.
- Ça ne change **rien** à ton travail sur fichiers (semaines 1 à 3) : ton jeu de données suit toujours le format de mesure
  des sections 2 à 4, et tes métriques se calculent dans ton notebook.
- 💡 Chaque message `environment.clean` contient déjà les **moyennes et écarts-types sur 1 et 5 min** par station
  (section 10). Pour la version temps réel de ta méthode A, ça peut servir. ⚠️ La fenêtre **inclut** la mesure courante :
  à prendre en compte dans ton z-score (à discuter avec Marouane).
- ⚠️ Une **absence de données** ne produit **pas** d'alerte en temps réel (v1) : c'est le panneau « fraîcheur » de Kenza qui la montre.
  Dans ton évaluation sur fichiers, tu la traites à part (voir étape 2).

---

## 0. Ta mission en une phrase
Créer des données avec des « pannes » volontaires dont on connaît la position exacte, puis comparer deux méthodes
pour les retrouver, et dire **chiffres à l'appui** laquelle est la meilleure.

## 1. Pourquoi ce rôle est confortable sur ton Mac 8 Go
- Tu travailles surtout sur des **fichiers** (CSV) avec **pandas** et **scikit-learn**, dans des notebooks Jupyter.
- Pas de matériel à brancher, pas besoin de faire tourner Kafka + Airflow + PostgreSQL en permanence.
- Tu ne lances Docker qu'à l'intégration, et seulement le service utile (profil prévu par Asmae).

## 2. Spécial Mac : ton installation
| Étape | Commande (Terminal ou terminal de VS Code) |
|---|---|
| Vérifier Python | `python3 --version` → 3.12.x |
| Créer l'environnement | `python3 -m venv .venv` |
| L'activer | `source .venv/bin/activate` |
| Installer | `pip install -r requirements.txt` (ou, en attendant : `pip install pandas numpy scikit-learn matplotlib jupyter`) |
- Dans VS Code, ouvre un fichier `.ipynb`, clique en haut à droite sur **Select Kernel** → choisis l'environnement `.venv`.
- ⚠️ Docker Desktop : dans **Settings → Resources**, limite la mémoire pour garder ton Mac fluide, et ne lance pas Airflow chez toi.
- 🔶 Note ta puce (menu  → À propos de ce Mac) et dis-la à Asmae : ça compte pour les images Docker.

## 3. Les notions à comprendre (avant de coder)
| Notion | En clair |
|---|---|
| **Anomalie injectée** | Une erreur que **tu** ajoutes volontairement dans des données propres. |
| **Vérité terrain** | Le fichier qui dit où sont ces anomalies (le « corrigé »). Le sujet exige qu'il soit **séparé** des données. |
| **Précision** | Parmi les alertes levées, combien étaient de vraies anomalies ? (beaucoup de fausses alertes → précision basse) |
| **Rappel** | Parmi les vraies anomalies, combien ont été trouvées ? |
| **F1** | La moyenne « équilibrée » des deux (moyenne harmonique). |
| **Fausse alerte** | Alerte levée alors que tout était normal (faux positif). Le sujet demande de les **compter**. |
| **z-score glissant** | Écart d'une valeur à la moyenne des N dernières, divisé par leur écart-type. Au-delà de ~3 → suspect. |
| **IQR** | Écart entre le 1ᵉʳ et le 3ᵉ quartile ; une valeur loin en dehors de [Q1 − 1,5×IQR ; Q3 + 1,5×IQR] est suspecte. |
| **Isolation Forest** | Modèle qui isole les points « faciles à séparer » du reste : ce sont les anomalies probables. |
| **Découpage temporel** | On apprend sur le **début** de la série, on évalue sur la **fin**. Jamais de mélange aléatoire (sinon le modèle « voit le futur » : fuite de données). |

---

## Semaine 1-2 — Le jeu de données étiqueté

### Étape 1 — Données propres
- Avec Samir (R1) : utilise son simulateur en **mode fichier** (même format que le contrat JSON) pour générer
  plusieurs heures de mesures pour 2 stations, une mesure toutes les 2-5 s.
- 💡 Rends la série réaliste : petite variation lente (ex. la température monte un peu dans la journée) + bruit.
- **Graine aléatoire fixée** partout → même fichier à chaque exécution.

### Étape 2 — Injecter les 4 types d'anomalies demandés par le sujet
| Type | Comment l'injecter (idée) |
|---|---|
| **Pic** | Une ou quelques valeurs soudain très hautes/basses (ex. +8 °C pendant 1 mesure). |
| **Dérive** | Une valeur qui s'écarte lentement (ex. +0,05 °C à chaque mesure pendant 10 min). |
| **Valeurs figées** | La même valeur exactement répétée pendant plusieurs minutes (capteur bloqué). |
| **Absence de données** | Supprimer toutes les mesures d'une station pendant quelques minutes. |
- Script : `ml/inject_anomalies.py` → produit `datasets/measurements_labeled.csv` (les mesures) **et**
  `datasets/ground_truth.csv` (pour chaque anomalie : station, début, fin, type).
- ⚠️ Une **absence** de données n'est pas une valeur anormale : un modèle qui regarde des valeurs ne peut pas la « voir ».
  Elle se détecte par un **trou de temps** entre deux mesures. Traite-la à part et explique-le dans le rapport.

---

## Semaine 3 — Les deux méthodes et leur comparaison

### Étape 3 — Découper dans le temps
Exemple : les **70 % premiers** (en temps) pour l'apprentissage, les **30 % derniers** pour l'évaluation. Écris la date de coupure.

### Étape 4 — Méthode A : base statistique (z-score glissant **ou** IQR)
- Par station, avec pandas : `rolling(...)` pour moyenne et écart-type sur une fenêtre (ex. 1 min) → z-score → seuil.
- Choisis le seuil sur la partie apprentissage, **puis** applique-le tel quel sur la partie évaluation.

### Étape 5 — Méthode B : Isolation Forest
- `from sklearn.ensemble import IsolationForest`
- Caractéristiques (features) proposées : valeurs brutes + moyenne et écart-type glissants + différence avec la mesure précédente
  (la différence aide beaucoup pour les pics ; l'écart-type nul aide pour les valeurs figées).
- `IsolationForest(random_state=42, ...)` : **graine fixée**. Le paramètre `contamination` = proportion d'anomalies attendue : 🔶 lis sa doc et justifie ta valeur.
- Entraîne sur la partie apprentissage uniquement, prédis sur la partie évaluation.

### Étape 6 — Les métriques
- `from sklearn.metrics import precision_score, recall_score, f1_score, confusion_matrix`
- Pour chaque méthode, sur la **partie évaluation** : précision, rappel, F1, **nombre de fausses alertes**,
  et 💡 le détail **par type d'anomalie** (une méthode peut être bonne sur les pics et nulle sur la dérive : c'est très intéressant à l'oral).
- Un tableau final `ml/results/comparaison.csv` + 1 ou 2 graphiques (série + anomalies réelles + alertes).
- ⚠️ Tous les chiffres du rapport doivent venir de ces fichiers, générés par ton code.

### Étape 7 — Livrer le détecteur aux autres
- **À Marouane (R4)** : une fonction simple à appeler dans le consommateur temps réel, `detecter(mesure, historique_station) → alerte ou None`.
  Les entrées et la sortie exactes sont décrites juste en dessous (🆕 « L'interface de `detecter` »).

#### 🆕 L'interface de `detecter` (2026-12-10) — 🔶 proposée par Marouane, à valider avec lui avant de coder

Fichier : **`ml/detection.py`**. Le consommateur de Marouane l'utilise avec `from ml.detection import detecter`,
et l'appelle **une fois pour chaque mesure acceptée**, dès qu'elle arrive.

```python
def detecter(mesure, historique_station):
    ...
    return None   # mesure normale
    # ou, si c'est une anomalie :
    return {
        "detector": "statistique",          # ou "isolation_forest"
        "field": "temperature_c",           # ou "humidity_pct", "pressure_hpa", ou None
        "value": 13.9,                      # mesure[field], ou None si field est None
        "score": 4.6,
        "threshold": 3.0,
        "message": "Température inhabituelle à station01 : 13.9 °C (z-score 4.6, seuil 3.0)",  # ou None
    }
```

**Ce que tu reçois**

| Paramètre | Contenu |
|---|---|
| `mesure` | un `dict` Python : **un message `environment.clean`** déjà validé (format de `schemas/example_clean_v1.json`, contrat section 10). Tu y trouves les valeurs, `quality_flag`, `suspect_fields`, `window_1min` et `window_5min`. |
| `historique_station` | une `list` de `dict` au **même format** : les messages **précédents** de la **même station** sur les **5 dernières minutes**, du plus ancien au plus récent. Elle **ne contient pas** `mesure`. Elle est **vide** au démarrage du consommateur. |

**Ce que tu renvoies**
- `None` si la mesure est normale ;
- sinon **un** `dict` avec exactement les 6 clés de l'exemple : `detector`, `field`, `value`, `score`, `threshold`, `message`.
  `score` et `threshold` sont des nombres. Si `message` vaut `None`, Marouane écrit une phrase standard.
- Marouane ajoute le reste (`alert_id`, `event_id`, `station_id`, `timestamp_utc`, `detected_ts_utc`, `schema_version`),
  vérifie l'alerte avec `schemas/alert_v1.schema.json` et la publie dans `environment.alerts`.

**Les règles pour que ça marche en temps réel**
1. ⚠️ **`station01` = 3 ESP32, une grandeur chacun** : dans un message de `station01`, **une seule** des 3 grandeurs a une valeur,
   les 2 autres valent `null`. Pour une grandeur, ne garde dans `historique_station` que les messages où elle n'est pas `null`.
   `station02` (le simulateur) a les 3 grandeurs dans chaque message. Un modèle qui regarde les 3 grandeurs à la fois
   (Isolation Forest sur 3 colonnes) ne peut donc servir qu'à `station02` : pour `station01`, il faut travailler grandeur par grandeur.
2. **Rapide** : la fonction est appelée à chaque mesure. Pas de lecture de fichier, pas de réseau, pas d'entraînement **dans** la fonction.
   Le modèle est entraîné à l'avance ; s'il faut le charger, on le charge **une seule fois**, quand le module est importé.
3. **Ne modifie pas** `mesure` ni `historique_station` : Marouane les réutilise après l'appel.
4. **Ne plante pas** : historique trop court, valeur `null`… → renvoie `None`.
   (Marouane attrape quand même les erreurs et les journalise, sans arrêter le consommateur.)
5. **Une alerte au plus par mesure** : en temps réel, on fait tourner **une** méthode (🔶 la meilleure de ta comparaison, à décider ensemble).
6. 🔶 À décider ensemble : une mesure déjà marquée `quality_flag = "suspect"` (hors des plages normales du prof) doit-elle aussi lever une alerte ?

**Tester ta fonction sans Kafka** (depuis le dossier `ecostream`) :
```python
import json
from ml.detection import detecter

mesure = json.load(open("schemas/example_clean_v1.json", encoding="utf-8"))
print(detecter(mesure, []))   # historique vide : doit renvoyer None, sans erreur
```
- **À Kenza (R6)** : un script d'évaluation lançable par Airflow, ex. `python -m ml.evaluate` qui écrit un fichier de métriques.
- Si tu sauvegardes un modèle entraîné (ex. avec `joblib`) : ⚠️ ne jamais charger un fichier modèle venu d'ailleurs (risque de sécurité) ;
  on ne charge que ceux que **ton** code a produits.

---

## Semaine 4
- Vérifier le détecteur pendant la campagne de 20 min (alertes cohérentes ?).
- Rapport : protocole d'injection, découpage temporel, les deux méthodes, tableau de résultats, limites
  (données synthétiques, seuils choisis, absences de données).

## Checklist « fini »
- [ ] `datasets/measurements_labeled.csv` + `datasets/ground_truth.csv` reproductibles (graine fixée).
- [ ] 4 types d'anomalies présents et étiquetés.
- [ ] Découpage temporel, aucune fuite de données.
- [ ] Précision, rappel, F1, fausses alertes pour les 2 méthodes, aussi par type d'anomalie.
- [ ] Fonction de détection livrée à R4, script d'évaluation livré à R6.
- [ ] Notebook d'analyse propre + README dans `ml/`.

## Docs officielles
Isolation Forest : https://scikit-learn.org/stable/modules/generated/sklearn.ensemble.IsolationForest.html ·
Métriques : https://scikit-learn.org/stable/modules/model_evaluation.html · pandas rolling : https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.rolling.html

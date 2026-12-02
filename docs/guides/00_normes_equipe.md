# NORMES COMMUNES DE L'ÉQUIPE ECOSTREAM

> Version 1 — 2026-12-02. **À valider par les 6 membres.**
> But : 6 PC différents (5 Windows + 1 Mac 8 Go), mais **un seul environnement** identique pour tous.
> Les points marqués 🔶 sont à décider par le rôle indiqué ; tant que ce n'est pas fait, on ne suppose rien.

---

## 1. Versions identiques pour tout le monde
| Outil | Norme |
|---|---|
| Python | **3.12** sur tous les PC (installé depuis python.org). |
| Bibliothèques Python | Un seul `requirements.txt` à la racine du dépôt, **versions figées avec `==`**. |
| Docker | Docker Desktop à jour sur tous les PC. |
| Images Docker | Tag de version **précis**, jamais `latest` (🔶 versions choisies par R3). |
| Kafka | Mode KRaft (sans ZooKeeper), comme dans le cours. |

Ajouter une bibliothèque = pull request qui modifie `requirements.txt` + **une phrase de justification**
(règle du travail noté : seuls les outils vus en cours, sauf justification acceptée).

## 2. Environnement Python : un `.venv` par PC, jamais commité
| | Windows (PowerShell) | macOS (Terminal) |
|---|---|---|
| Créer | `python -m venv .venv` | `python3 -m venv .venv` |
| Activer | `.venv\Scripts\Activate.ps1` | `source .venv/bin/activate` |
| Installer | `pip install -r requirements.txt` | `pip install -r requirements.txt` |

## 3. Docker Compose : un seul fichier pour tous
- Un seul `docker-compose.yml`, dans `infra/` (maintenu par R3).
- **Ports fixes et identiques sur tous les PC**, listés dans le README.
  PostgreSQL du projet exposé sur le port hôte **5433** (le 5432 est souvent déjà pris par un PostgreSQL installé sur le PC).
- Les services sont groupés pour ne lancer **que ce dont on a besoin** (important pour le Mac 8 Go de Mathilde).
- Sur le Mac : Docker Desktop → Settings → Resources → limiter la mémoire allouée.
- Pendant le développement, Mosquitto tourne aussi dans Docker + simulateur.
  Pour la démo finale, Mosquitto tourne **sur le Raspberry Pi** (obligation du sujet).

## 4. Git et GitHub
- **Personne ne pousse directement sur `main`.** Tout passe par une pull request (PR).
  (La protection automatique de `main` sur un dépôt privé dépend du type de compte GitHub — à vérifier par R3.)
- Une branche par tâche, préfixée par le rôle : `r4/controle-doublons`, `r6/dag-qualite`…
- Message de commit : `[R4] ajoute le contrôle des doublons` (rôle + verbe + quoi).
- Une PR est fusionnée après **1 relecture** d'un autre membre + vérification que ça démarre.
- Avant de commencer à travailler : `git pull` sur `main`, puis repartir de `main` à jour.
- Jamais de `git push --force` sur `main`.
- Petites PR fréquentes plutôt qu'une énorme PR à la fin.

## 5. Chaque rôle a son dossier
| Rôle | Dossiers « propriétaires » |
|---|---|
| R1 — IoT / ESP32 | `esp32/` |
| R2 — Pi & MQTT | `mqtt-bridge/`, configuration Mosquitto dans `infra/` |
| R3 — Kafka & industrialisation | `infra/`, `README.md`, `requirements.txt`, `.env.example`, `.gitignore` |
| R4 — Qualité & streaming | `streaming/`, `schemas/` |
| R5 — IA | `ml/`, `datasets/` |
| R6 — Stockage, dashboard & Airflow | `database/`, `dashboard/`, `airflow/` |
| Tous | `tests/`, `docs/` (chacun sa partie) |

On peut modifier le dossier d'un autre rôle, mais **par PR relue par le propriétaire**.

## 6. Le contrat de données JSON (la règle la plus importante)
- Écrit **ensemble** au début, dans `schemas/`, à partir de la section 3 du sujet
  (`event_id`, `schema_version`, `station_id`, `timestamp_utc`, `temperature_c`, `humidity_pct`,
  `pressure_hpa`, `pm25_ugm3`, `source`, `quality_flag`).
- Tout changement = PR relue par **toute l'équipe** + nouvelle valeur de `schema_version`.
- Le simulateur et l'ESP32 réel envoient **exactement** le même format.

## 7. Règles de code
- Dates et heures : **UTC, format ISO 8601** partout. Temps de l'événement et temps d'ingestion séparés.
- Unités dans le nom des champs (`_c`, `_pct`, `_hpa`, `_ugm3`), comme dans le contrat.
- **Chemins relatifs uniquement** (jamais `C:\Users\...` ni `/Users/...`).
- Aucune adresse IP, aucun mot de passe, aucun port en dur : tout vient du fichier `.env`.
- Ajouter une variable dans `.env` = l'ajouter aussi dans `.env.example` avec une valeur d'exemple.
- Noms Python en `snake_case`. Commentaires en français. Scripts courts lancés avec `python -m ...` (style du cours).
- Fichiers en UTF-8. Fins de ligne gérées par un `.gitattributes` (🔶 à ajouter par R3) pour éviter
  les scripts qui plantent dans Docker à cause des fins de ligne Windows.
- Requêtes SQL **paramétrées**, jamais de concaténation de chaînes.
- Graines aléatoires fixées (simulateur, Isolation Forest) pour que les résultats soient reproductibles.

## 8. Secrets
- Jamais de mot de passe, clé ou identifiant Wi-Fi dans Git, dans une capture d'écran ou dans un log.
- `.env` (local, ignoré) / `.env.example` (commité, valeurs factices).
- ESP32 : `secrets.h` ignoré par Git, `secrets.example.h` commité.

## 9. Tests
- Chaque module livré avec au moins un test (M10 l'exige).
- 🔶 Outil de test à choisir par R3 : `unittest` (inclus dans Python, rien à installer) ou `pytest` (à justifier).

## 10. « Fini », ça veut dire
Une tâche est terminée seulement si :
1. le code est sur `main` via une PR relue ;
2. il démarre sur un PC Windows **et** sur le Mac de Mathilde ;
3. le README explique comment le lancer ;
4. il y a un test qui passe ;
5. aucun secret n'a été commité.

## 11. Chiffres du rapport
Tout chiffre écrit dans le rapport (latence, débit, F1…) doit venir d'une **exécution réelle**
sauvegardée (fichier de mesures, sortie de terminal, notebook). Pas de chiffre « estimé ».

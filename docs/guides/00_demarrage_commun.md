# Guide 00 — Démarrage commun (à lire par TOUS en premier)

> Pour qui : les 6 membres, Windows ou Mac. Aucune expérience préalable supposée.
> Durée : environ 1 h 30 la première fois (surtout des téléchargements).
> Légende : ✅ = tu dois voir ça · ⚠️ = piège fréquent · 🔶 = à vérifier sur ta machine

---

## 1. Le projet en 2 minutes

On construit une **chaîne temps réel** : des capteurs mesurent l'air (température, humidité, pression),
les mesures voyagent de machine en machine, sont nettoyées, analysées par une IA, stockées, puis affichées.

```
 [ESP32 + capteur BME280]  ou  [simulateur Python]        ← R1 Samir
          │  Wi-Fi, protocole MQTT, message JSON
          ▼
 [Raspberry Pi : Mosquitto (MQTT) + pont MQTT→Kafka]      ← R2 Yahia
          ▼
 [Kafka : topic environment.raw]                           ← R3 Asmae
          ▼
 [Consommateur Python : validation, doublons, fenêtres]    ← R4 Marouane
          │        └── appelle le détecteur d'anomalies    ← R5 Mathilde
          ▼
 [Kafka : environment.clean + environment.alerts]
          ▼
 [PostgreSQL → Dashboard]  +  [Airflow : bilan quotidien]  ← R6 Kenza
```

**Mots à connaître** (tu les entendras tout le temps) :
| Mot | En une phrase |
|---|---|
| **MQTT** | Protocole léger pour envoyer des petits messages depuis des objets connectés. |
| **Broker** | Le « bureau de poste » : il reçoit les messages et les redistribue (Mosquitto pour MQTT, Kafka pour Kafka). |
| **Topic** | Le nom d'une « boîte aux lettres » (ex. `env/stations/station01/measurements` ou `environment.raw`). |
| **Kafka** | Un broker qui **garde** les messages sur disque : on peut les relire (rejouer) plus tard. |
| **Partition / offset** | Un topic Kafka est découpé en partitions ; l'offset est le numéro d'un message dans sa partition. |
| **Producteur / consommateur** | Le programme qui écrit dans un topic / celui qui lit. |
| **Docker** | Lance des logiciels (Kafka, PostgreSQL…) dans des « boîtes » identiques sur tous les PC. |
| **Docker Compose** | Un fichier qui décrit toutes les boîtes à lancer ensemble, avec une seule commande. |
| **Airflow / DAG** | Airflow lance des tâches planifiées ; un DAG est la liste des tâches et leur ordre. |
| **Git / GitHub** | Git garde l'historique du code ; GitHub héberge le dépôt partagé de l'équipe. |

---

## 2. Installer les outils (une seule fois)

### 2.1 Git
- **Windows** : https://git-scm.com → *Download for Windows* → installer en laissant les options par défaut.
- **Mac** : ouvre l'app **Terminal** (Cmd + Espace, tape `Terminal`), tape `git --version`.
  Si Git n'est pas là, macOS propose d'installer les « outils de ligne de commande » → accepte.
- ✅ Vérifie : `git --version` affiche un numéro de version.

Puis dis à Git qui tu es (remplace par tes infos, l'e-mail = celui de ton compte GitHub) :
```
git config --global user.name "Prénom Nom"
git config --global user.email "ton.email@exemple.com"
```

### 2.2 Compte GitHub
- https://github.com → *Sign up*. Envoie ton **nom d'utilisateur GitHub** à Marouane (propriétaire du dépôt) pour qu'il t'invite.
- Tu recevras un e-mail d'invitation → clique **Accept invitation**.

### 2.3 Visual Studio Code (l'éditeur)
- https://code.visualstudio.com → télécharge et installe.
- Dans VS Code, clique sur l'icône **Extensions** (4 petits carrés, barre de gauche), installe **Python** (Microsoft)
  et **Jupyter** (Microsoft).

### 2.4 Python 3.12 (la même version pour toute l'équipe)
- https://www.python.org/downloads/ → choisis une version **3.12.x**.
- ⚠️ **Windows** : sur le premier écran de l'installateur, coche **« Add python.exe to PATH »** avant de cliquer *Install Now*.
- ✅ Vérifie :
  - Windows (PowerShell) : `python --version` → `Python 3.12.x`
  - Mac (Terminal) : `python3 --version` → `Python 3.12.x`
- ⚠️ Sur Mac, la commande est **`python3`** (pas `python`).

### 2.5 Docker Desktop
- https://www.docker.com/products/docker-desktop/
- **Windows** : Docker Desktop utilise **WSL 2**. Si l'installateur le demande, accepte et redémarre.
- **Mac** : choisis la bonne version : **Apple Silicon** (puce M1/M2/M3…) ou **Intel**.
  Pour savoir : menu  → *À propos de ce Mac* → ligne **Puce** ou **Processeur**.
- Lance Docker Desktop. ✅ L'icône de baleine apparaît (barre des tâches Windows / barre de menu Mac),
  et `docker --version` puis `docker compose version` affichent un numéro.
- ⚠️ **Docker Desktop doit être ouvert** avant toute commande `docker`. Sinon : erreur « cannot connect to the Docker daemon ».

---

## 3. Récupérer le projet sur ton PC

1. Sur GitHub, ouvre le dépôt `ecostream` → bouton vert **Code** → onglet **HTTPS** → copie l'adresse.
2. Choisis où ranger le projet, par exemple `Documents` :
   - Windows : ouvre PowerShell, tape `cd $HOME\Documents`
   - Mac : ouvre Terminal, tape `cd ~/Documents`
3. Tape `git clone ` puis colle l'adresse, Entrée. Une fenêtre de connexion GitHub peut s'ouvrir : connecte-toi.
4. Dans VS Code : **Fichier → Ouvrir le dossier…** → choisis `ecostream`.
5. Ouvre le terminal intégré de VS Code : menu **Terminal → Nouveau terminal**.
   C'est là que tu taperas les commandes à partir de maintenant.

---

## 4. L'environnement Python du projet (`.venv`)

Un environnement virtuel = une copie de Python **réservée au projet**, pour que tout le monde ait les mêmes bibliothèques.

| | Windows (PowerShell) | Mac (Terminal) |
|---|---|---|
| Créer (une fois) | `python -m venv .venv` | `python3 -m venv .venv` |
| Activer (à chaque nouveau terminal) | `.venv\Scripts\Activate.ps1` | `source .venv/bin/activate` |
| Installer les bibliothèques | `pip install -r requirements.txt` | `pip install -r requirements.txt` |

✅ Quand c'est activé, `(.venv)` apparaît au début de la ligne du terminal.
⚠️ Windows : si PowerShell refuse d'exécuter `Activate.ps1` (message sur les « scripts désactivés »),
note le message exact et demande de l'aide avant de changer quoi que ce soit dans la sécurité Windows.
⚠️ Le `requirements.txt` sera créé par Asmae (R3). Tant qu'il n'existe pas, saute la 3ᵉ ligne.

---

## 5. Le fichier `.env` (tes réglages et mots de passe locaux)

- `.env.example` (dans Git) = le **modèle**, avec de fausses valeurs.
- `.env` (jamais dans Git) = **ta** copie, avec les vraies valeurs.

Créer ta copie :
- Windows : `Copy-Item .env.example .env`
- Mac : `cp .env.example .env`

Puis ouvre `.env` dans VS Code et remplis les valeurs que l'équipe te donne (par message privé, **jamais** dans Git).

---

## 6. Travailler avec Git au quotidien (la routine)

Règle d'or : **personne ne travaille directement sur `main`**.

**Avant de commencer une tâche :**
```
git switch main
git pull
git switch -c r4/nom-de-la-tache
```
(remplace `r4` par ton rôle et `nom-de-la-tache` par quelque chose de court, ex. `r1/firmware-wifi`)

**Pendant que tu travailles (souvent) :**
```
git status
git add chemin/du/fichier
git commit -m "[R4] ajoute le contrôle des doublons"
```

**Quand c'est prêt à être relu :**
```
git push -u origin r4/nom-de-la-tache
```
Puis sur GitHub, un bandeau jaune **Compare & pull request** apparaît → clique → décris ce que tu as fait
et **comment le tester** → *Create pull request*. Un camarade relit, puis on fusionne.

⚠️ `git status` avant chaque commit : vérifie qu'aucun `.env`, mot de passe ou gros fichier inutile n'est dedans.

---

## 7. Docker Compose au quotidien

Le fichier sera dans `infra/` (préparé par Asmae, R3). Les commandes de base :
| Commande | Effet |
|---|---|
| `docker compose -f infra/docker-compose.yml up -d` | Démarre les services en arrière-plan |
| `docker compose -f infra/docker-compose.yml ps` | Liste les services et leur état |
| `docker compose -f infra/docker-compose.yml logs -f kafka` | Affiche les journaux d'un service (Ctrl + C pour sortir) |
| `docker compose -f infra/docker-compose.yml down` | Arrête tout |

🔶 Les noms exacts des services et la façon de ne lancer qu'une partie d'entre eux seront écrits dans le README par Asmae.

---

## 8. Le contrat de données (v1.1)

> v1.0 validée par toute l'équipe le 2026-12-02 ; **v1.1** le 2026-12-07 (consigne « Phase 01 » du prof : 3 ESP32 = 1 station, une grandeur par ESP32, pression en bar). Le détail est en tête de `schemas/README.md`.

Le **contrat** fixe le format exact d'un message de mesure (les 10 champs, leurs unités, les valeurs acceptées).
Tout le monde s'appuie dessus : stations, pont, consommateur, IA, base de données.

| Fichier | Contenu |
|---|---|
| `schemas/README.md` | Le protocole complet, en français : **à lire par tous** |
| `schemas/measurement_v1.schema.json` | Le même contrat au format JSON Schema (lisible par un programme) |
| `schemas/example_measurement_v1.json` | Un exemple de message valide |

Pour le récupérer (ou toute autre nouveauté de l'équipe) :
```
git switch main
git pull
```
⚠️ Le contrat ne se modifie **jamais** sans une pull request validée par les 6 membres (et une nouvelle `schema_version`).

## 9. Les règles de l'équipe

Lis **`00_normes_equipe.md`** (même dossier). Les 3 plus importantes :
1. Le **contrat JSON** ne change jamais sans l'accord de toute l'équipe.
2. **Aucun secret** dans Git.
3. Une tâche est « finie » quand elle tourne sur un PC Windows **et** sur le Mac de Mathilde.

## 10. Quand tu bloques
1. Lis le message d'erreur **en entier** (souvent la réponse est dedans).
2. Note : ta commande exacte, le message exact, ton système (Windows/Mac).
3. Demande à l'équipe ou à un assistant IA avec ces 3 infos.
4. Quand c'est résolu, explique la solution dans la description de ta pull request, pour les autres.

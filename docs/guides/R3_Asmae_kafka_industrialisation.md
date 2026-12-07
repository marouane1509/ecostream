# Guide R3 — Kafka & industrialisation (Asmae)

> Prérequis : avoir fait le guide `00_demarrage_commun.md`.
> Tâches du sujet : **M3** — déployer Kafka KRaft, créer les topics `environment.raw`, `environment.clean`,
> `environment.alerts`, démontrer le **rejeu** d'événements ; **M10** — configuration reproductible, scripts d'installation,
> tests, politique des secrets, documentation, démo ; + pilotage de **M9** (campagne de mesures).
> Tes fichiers : `infra/`, `README.md`, `requirements.txt`, `.env.example`, `.gitignore`, `.gitattributes` · Branches : `r3/...`
> Légende : ✅ tu dois voir ça · ⚠️ piège fréquent · 🔶 à vérifier · 💡 conseil

---

## ✅ Contrat de données v1.1 — ce qui te concerne
> 🆕 **Version 1.1 (2026-12-07, consigne « Phase 01 » du prof)** : rien ne change pour Kafka (mêmes topics, même clé). Pour les tests, `schemas/example_measurement_v1.json` est maintenant un message de l'ESP1 (température seule).
Le contrat est validé (`schemas/README.md`, section 1) :
- `environment.raw` reçoit des messages au format du contrat, **clé = `station_id`** → avec 2 stations, 2 partitions suffisent
  (chaque station garde l'ordre de ses messages dans sa partition) ;
- chaque message porte un en-tête Kafka `ingestion_ts_utc` (ajouté par le pont de Yahia) : utile pour mesurer la latence en M9 ;
- pour le test d'intégration et les démos, tu peux produire `schemas/example_measurement_v1.json` dans `environment.raw`
  (⚠️ en changeant `event_id` à chaque envoi, sinon les envois suivants sont comptés comme doublons).

---

## 0. Ta mission en une phrase
Faire en sorte que **n'importe quel membre** lance tout le projet sur son PC avec quelques commandes,
et que Kafka (le « tuyau central ») fonctionne et sache **rejouer** les messages.

## 1. Ce que tu vas apprendre
- Docker Compose : décrire plusieurs services, leurs ports, leurs volumes.
- Kafka en mode **KRaft** (sans ZooKeeper) : broker, topics, partitions, offsets, consumer groups.
- Le **rejeu** : relire des messages déjà consommés.
- Rendre un projet reproductible : versions figées, `.env`, README.

## 2. Ce dont tu as besoin
Docker Desktop lancé · ton PC · le dépôt cloné. Pas de matériel.

---

## Semaine 1 — Kafka qui tourne en local

### Étape 1 — Lire avant d'écrire (30 min, indispensable)
- Le quickstart officiel : https://kafka.apache.org/quickstart/ (partie Docker).
- La page de l'image Docker officielle **`apache/kafka`** (Docker Hub) et ses exemples de configuration.
- Le labo **FleetPulse** du cours (chapitre 2) : il contient très probablement un Compose Kafka déjà vu en cours → **repars de celui-là** si possible.
- 🔶 Choisis une **version précise** de l'image (ex. le cours cite Kafka 4.x) et note-la ; jamais `latest`.

### Étape 2 — Premier `infra/docker-compose.yml` avec Kafka seul
- Un service `kafka`, image `apache/kafka:<version>`, port `9092:9092`.
- Lance : `docker compose -f infra/docker-compose.yml up -d` puis `... ps`.
  ✅ Le service est `running` (ou `healthy`).
- `docker compose -f infra/docker-compose.yml logs -f kafka` : ✅ pas d'erreur en boucle.
- ⚠️ Piège n°1 de Kafka en Docker : l'**adresse annoncée** (`advertised.listeners`). Par défaut le broker annonce `localhost:9092` :
  ça marche depuis ton PC, mais **pas depuis le Raspberry Pi** (pour lui, « localhost » c'est lui-même).
  Pour que le pont de Yahia s'y connecte, il faudra annoncer l'**adresse IP de la machine** qui héberge Kafka.
  Suis les exemples « multiple listeners » de la doc de l'image `apache/kafka` ; ne devine pas les noms de variables.
- ⚠️ Ne lance jamais deux Kafka sur le même port 9092 en même temps (ex. celui du TP du cours et celui du projet).

### Étape 3 — Créer les 3 topics avec un script réutilisable
Les outils Kafka sont dans le conteneur, dans `/opt/kafka/bin/` (image `apache/kafka`) :
```
docker compose -f infra/docker-compose.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic environment.raw --partitions 2 --replication-factor 1
```
- Répète pour `environment.clean` et `environment.alerts`.
- `--partitions 2` : 💡 une par station logique (la clé `station_id` décide de la partition).
- `--replication-factor 1` : OK en **labo** (un seul broker) ; à signaler dans le rapport comme non adapté à la production.
- `--if-not-exists` : relancer le script ne casse rien (script **idempotent**).
- Mets ces commandes dans `infra/create_topics.sh` (+ une version PowerShell `infra/create_topics.ps1` pour Windows si besoin).
✅ Vérifie : `... kafka-topics.sh --bootstrap-server localhost:9092 --list` affiche les 3 topics ;
`... --describe --topic environment.raw` montre 2 partitions.

### Étape 4 — Tester à la main (producteur / consommateur console)
- Écrire : `kafka-console-producer.sh --bootstrap-server localhost:9092 --topic environment.raw` puis tape des lignes.
- Lire depuis le début : `kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic environment.raw --from-beginning`.
✅ Tu relis tout ce qui a été écrit, même après coup : c'est ça, la mémoire de Kafka.

### Étape 5 — Ajouter Mosquitto et PostgreSQL pour le développement
- **Mosquitto (image `eclipse-mosquitto`, version précise)** : sert à ceux qui n'ont pas le Pi sous la main.
  ⚠️ En version 2.x il n'accepte que les connexions locales **sans fichier de config** : monte le fichier de config
  `infra/mosquitto/` préparé avec Yahia. Le vrai broker du rendu final reste celui du Pi.
- **PostgreSQL (image `postgres`, version précise)** : port hôte **5433** → port conteneur 5432
  (5432 est souvent déjà pris sur les PC). Identifiants lus depuis `.env`. Volume pour garder les données. (Kenza, R6, l'utilise.)
- 💡 Utilise les **profils** Docker Compose (doc officielle Docker : « profiles ») pour pouvoir lancer seulement une partie :
  important pour le Mac 8 Go de Mathilde. Exemple d'usage visé : un profil « ia » = Kafka seul.

---

## Semaine 2 — Le rejeu (exigé par M3) et l'industrialisation

### Le rejeu : 3 façons de le démontrer
1. **Console** : `kafka-console-consumer.sh ... --from-beginning` (le plus simple à montrer en soutenance).
2. **Nouveau groupe** : un consommateur Python avec un `group.id` **nouveau** et `auto.offset.reset=earliest`
   relit tout depuis le début. Script proposé : `infra/replay.py` (ou `tools/`), paramètres : topic, groupe, date de début.
3. **Remise à zéro d'un groupe existant** :
   `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group <groupe> --topic environment.raw --reset-offsets --to-earliest --execute`
   ⚠️ Le groupe doit être **arrêté** (aucun consommateur actif) pour que ça marche.
✅ Démo : arrêter le consommateur de Marouane (R4), réinitialiser, relancer → il retraite tout l'historique.
⚠️ Rejouer = retraiter des messages déjà traités → l'aval doit être **idempotent** (doublons ignorés). Vois-le avec R4 et R6.

### Les fichiers de reproductibilité (M10)
| Fichier | Contenu |
|---|---|
| `requirements.txt` | Toutes les bibliothèques Python de l'équipe, **versions figées avec `==`** (vérifiées par `pip show <lib>`). |
| `.env.example` | Chaque variable utilisée par quelqu'un, avec une valeur factice et un commentaire. |
| `.gitattributes` | Fins de ligne : forcer **LF** pour `*.sh`, `*.py`, `*.yml`, `*.yaml`, `*.conf` (sinon les scripts plantent dans Docker/Linux). |
| `README.md` | « Démarrer en 10 minutes » : prérequis, cloner, `.env`, `docker compose up`, créer les topics, lancer chaque module, ports utilisés. |
| `docs/securite.md` | Politique des secrets : `.env`, `secrets.h`, mots de passe Mosquitto, ce qui ne va jamais dans Git. |

### Tests (M10)
- 🔶 Choisis l'outil : `unittest` (inclus dans Python) ou `pytest` (à ajouter au `requirements.txt` avec une phrase de justification).
- Dossier `tests/` ; une commande unique documentée dans le README pour tout lancer.
- Un test d'**intégration** simple : produire 1 message dans `environment.raw` → vérifier qu'il ressort dans `environment.clean`.

### Administration GitHub
- Marouane est propriétaire du dépôt (c'est lui qui gère les réglages GitHub). Toi, tu veilles à ce que personne ne pousse sur `main` directement.
  🔶 La protection automatique de branche sur un dépôt **privé** dépend du type de compte GitHub (gratuit / Pro / Student) : à vérifier avec Marouane dans *Settings → Branches*.

---

## Semaine 3 — Où héberger Kafka pour la démo ? (question ouverte de l'équipe)
Le sujet : Kafka **sur le Pi si les ressources le permettent**, sinon sur une **machine Linux distincte**, avec **justification
et consommation mémoire documentées**.
1. Avec Yahia : essayer Kafka sur le Pi (Docker ou installation directe), mesurer `free -h` et `docker stats` sur le Pi.
2. Comparer avec Kafka sur un PC.
3. Décider, écrire la justification **avec les chiffres mesurés** dans `docs/`.

## Semaine 4 — Pilote de la campagne M9
- Campagne d'**au moins 20 minutes**, 2 stations.
- Mesures : débit (messages/s), latence **acquisition → dashboard** (médiane et **p95**, pas seulement la moyenne),
  pertes apparentes (trous dans la série), doublons, temps de récupération après **coupure Wi-Fi** et **redémarrage du broker**.
- Méthode : chaque message a son `timestamp_utc` (acquisition) ; il faut l'heure d'arrivée en base/dashboard pour calculer la latence.
  ⚠️ Les horloges des machines doivent être synchronisées (NTP), sinon la latence est fausse : à écrire dans le rapport.
- Tous les chiffres du rapport viennent de fichiers de mesures sauvegardés.

## Checklist « fini »
- [ ] `docker compose up` démarre Kafka (+ Mosquitto dev, PostgreSQL) sur Windows **et** sur le Mac de Mathilde.
- [ ] Script de création des 3 topics, relançable sans erreur.
- [ ] Démo de rejeu prête (commande + explication).
- [ ] `requirements.txt` figé, `.env.example` complet, `.gitattributes`, README « démarrer en 10 min » testé par quelqu'un d'autre.
- [ ] Choix de l'hébergement de Kafka justifié avec des mesures.

## Docs officielles
Kafka : https://kafka.apache.org/quickstart/ · Docker Compose : https://docs.docker.com/compose/ ·
Image Mosquitto : page `eclipse-mosquitto` sur Docker Hub · Image PostgreSQL : page `postgres` sur Docker Hub

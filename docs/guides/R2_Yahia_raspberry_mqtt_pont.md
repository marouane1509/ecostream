# Guide R2 — Raspberry Pi, Mosquitto & pont MQTT → Kafka (Yahia)

> Prérequis : avoir fait le guide `00_demarrage_commun.md`.
> Tâches du sujet : **M2** — installer, configurer et tester Mosquitto (topics `env/stations/+/measurements`),
> authentification, service automatique et journalisation ; **M3 (partie pont)** — coder le pont MQTT → Kafka.
> Contrainte du sujet : **Mosquitto doit tourner sur le Raspberry Pi 4.**
> Ton dossier : `mqtt-bridge/` + la config Mosquitto dans `infra/` · Branches : `r2/...`
> Légende : ✅ tu dois voir ça · ⚠️ piège fréquent · 🔶 à vérifier · 💡 conseil

---

## ✅ Contrat de données v1.1 — ce que tu dois respecter
> 🆕 **Version 1.1 (2026-12-07, consigne « Phase 01 » du prof)** : rien ne change pour le pont. Les 3 ESP32 de `station01` publient sur le même topic `env/stations/station01/measurements`.
Le contrat est validé : lis **`schemas/README.md`, section 1 (Transport)**. Pour le pont MQTT → Kafka :
- abonnement MQTT : `env/stations/+/measurements`, QoS 1 ;
- topic Kafka : `environment.raw` ;
- **clé Kafka = `station_id`** (tirée du topic MQTT ; elle doit être égale au `station_id` du JSON, le consommateur le vérifie) ;
- valeur Kafka = le JSON reçu **sans aucune modification** (le nettoyage est fait par Marouane, R4) ;
- en-tête (header) Kafka **`ingestion_ts_utc`** = heure d'arrivée dans le pont, en UTC ISO 8601. Jamais ajoutée dans le JSON.

---

## 🆕 Phase 01 (2026-12-09) : le pont est la pièce qui manque — tu peux le coder sur ton PC dès maintenant

### Où en est la chaîne
```
ESP32 de station01 ──MQTT──▶ Mosquitto ──▶ [ TON PONT ] ──▶ Kafka environment.raw ──▶ consommateur R4 ──▶ environment.clean
      ✅ (PR n°14)            ✅ (infra/)      ❌ à faire           ✅ (Asmae)               ✅ (PR n°13)
```
- Les ESP32 publient déjà des messages v1.1 en **QoS 1** sur `env/stations/station01/measurements`
  (`esp32/emulateur_mqtt/`, testé le 2026-12-09 : un message toutes les 3 s, conforme au contrat).
- Le dossier `mqtt-bridge/` est encore vide : sans le pont, ces messages n'arrivent pas dans Kafka.
- **Pas besoin du Raspberry Pi pour coder et tester le pont.** Tout tourne sur un PC : le Mosquitto de
  développement d'Asmae (Docker, port 1883, connexions sans mot de passe), Kafka (`localhost:9092`) et le consommateur
  de Marouane. Le même code ira ensuite sur le Pi : seules les valeurs du `.env` changeront.

### Préparer ton PC (une fois)
Terminal de VS Code, dossier `ecostream`, Docker Desktop lancé :
1. `git switch main` puis `git pull`.
2. Environnement Python de l'équipe (guide 00, section 4) : `.venv\Scripts\Activate.ps1`, puis
   `python -m pip install -r requirements.txt`. `paho-mqtt` (2.2.0) et `confluent-kafka` (2.16.2) y sont déjà, versions figées.
3. `copy .env.example .env` (si tu n'as pas encore de `.env`). Pour le Mosquitto de développement, mets dans **`.env`** :
   `MQTT_HOST=localhost`, `MQTT_PORT=1883`, et laisse `MQTT_USER=` et `MQTT_PASSWORD=` **vides**.
   Ton pont n'envoie un identifiant que si `MQTT_USER` est rempli (ce sera le cas sur le Pi, qui refuse les anonymes).
4. Démarrer Kafka + Mosquitto, puis créer les topics :
   ```
   docker compose --env-file .env -f infra/docker-compose.yml --profile mqtt up -d
   powershell -ExecutionPolicy Bypass -File infra\create_topics.ps1
   ```

### Réglages : reprends les noms déjà présents dans `.env.example`
`MQTT_HOST`, `MQTT_PORT`, `MQTT_USER`, `MQTT_PASSWORD`, `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC_RAW`.
Lis-les avec `os.environ.get("NOM", valeur_par_défaut)`, comme Asmae dans `infra/produce_example.py`
et Marouane dans `streaming/consumer.py`. Ne mets jamais d'adresse ni de mot de passe en dur dans le code.

### Ce que le consommateur de Marouane vérifie sur chaque message du pont
| Ce que tu envoies dans `environment.raw` | Sinon |
|---|---|
| **Clé** = le `station_id` pris dans le topic MQTT (`env/stations/station01/measurements` → `station01`) | Message rejeté `station_incoherente` (clé absente ou différente du JSON) |
| **Valeur** = les octets du message MQTT **tels quels** (`message.payload`), sans les décoder ni les modifier | Le contrôle qualité est faussé |
| **En-tête** `ingestion_ts_utc` = heure d'arrivée dans le pont, UTC, ISO 8601, ex. `2026-12-09T10:14:09.123Z` | En-tête absent ou illisible → `ingestion_ts_utc` vaut `null` dans `environment.clean` |
💡 Les doublons de QoS 1 (même `event_id` reçu deux fois) : **ne les filtre pas** dans le pont, le consommateur s'en charge.

### Tester ton pont de bout en bout (3 terminaux + 1 ESP32)
1. Terminal 1 : ton pont (`python mqtt-bridge/<ton_fichier>.py`).
2. Terminal 2 : le consommateur de Marouane, `python -m streaming.consumer`.
3. Une source de messages : **ton ESP3** avec l'**étape 7** de ton guide P01, en mettant dans son `secrets.h`
   l'adresse IPv4 de ton PC (`ipconfig`) et le même Wi-Fi que ton PC (partage de connexion 2,4 GHz).
4. ✅ Toutes les minutes, le terminal 2 affiche `bilan : reçus=N, acceptés=N, rejetés={}` avec N qui augmente.
   Une ligne `rejet station_incoherente` veut dire que la clé Kafka est fausse ; voir le tableau ci-dessus.
5. Pour relire directement ce que ton pont a écrit : terminal 3, `python infra/replay.py` (script d'Asmae).

---

## 0. Ta mission en une phrase
Faire du Raspberry Pi le **point d'entrée** du système : il reçoit les messages MQTT des stations (Mosquitto),
puis les transfère dans Kafka (le pont).

## 1. Ce que tu vas apprendre
- Installer un système Linux sur un Raspberry Pi et le piloter **à distance** (SSH), sans écran.
- Les commandes Linux de base : `sudo`, `apt`, `nano`, `systemctl`, `journalctl`.
- Configurer un broker MQTT sécurisé (utilisateurs + mots de passe).
- Écrire un programme Python qui lit MQTT et écrit dans Kafka.

## 2. Ton matériel
Raspberry Pi 4 · alimentation **USB-C officielle** (⚠️ une alimentation faible provoque des plantages aléatoires) ·
carte **microSD** (16 Go ou plus) · lecteur de carte microSD pour ton PC · le même réseau Wi-Fi que l'ESP32 et les PC.

---

## Semaine 1 — Le Raspberry Pi prêt et Mosquitto sécurisé

### Étape 1 — Installer le système sur la carte microSD (depuis ton PC)
1. Télécharge **Raspberry Pi Imager** : https://www.raspberrypi.com/software/ → installe → lance.
2. **Choisir le modèle** : Raspberry Pi 4.
3. **Choisir l'OS** : *Raspberry Pi OS (other)* → **Raspberry Pi OS Lite (64-bit)** (sans bureau : plus léger, idéal pour un serveur).
4. **Choisir le stockage** : ta carte microSD. ⚠️ Vérifie bien que ce n'est pas un autre disque : il sera effacé.
5. Quand Imager propose de **personnaliser les réglages** de l'OS, remplis :
   - nom d'hôte : `ecostream-pi`
   - nom d'utilisateur + mot de passe (note-les dans ton gestionnaire de mots de passe, **pas dans Git**)
   - Wi-Fi : nom du réseau, mot de passe, pays **FR**
   - **activer SSH** (authentification par mot de passe pour commencer)
6. Écris la carte, attends la fin, éjecte-la.
🔶 L'emplacement exact de l'écran de personnalisation change selon la version d'Imager : suis les écrans.

### Étape 2 — Premier démarrage et connexion SSH
1. Mets la carte dans le Pi, branche l'alimentation. Attends **2 à 3 minutes** (premier démarrage plus long).
2. Sur ton PC (PowerShell ou Terminal) :
   ```
   ssh ton_utilisateur@ecostream-pi.local
   ```
3. Première connexion : question sur l'empreinte (« fingerprint ») → tape `yes`. Puis ton mot de passe (rien ne s'affiche quand tu tapes, c'est normal).
   ✅ L'invite devient `ton_utilisateur@ecostream-pi:~ $` : tu es **sur le Pi**.
   ⚠️ « Could not resolve hostname » : le nom `.local` ne marche pas sur certains réseaux. Trouve l'**adresse IP** du Pi
   (page d'administration de la box ou liste des appareils du partage de connexion) et fais `ssh ton_utilisateur@192.168.x.y`.
4. Mets le système à jour :
   ```
   sudo apt update
   sudo apt full-upgrade -y
   ```
   (`sudo` = exécuter en administrateur ; `apt` = installateur de logiciels de Linux)

### Étape 3 — Installer Mosquitto
```
sudo apt install -y mosquitto mosquitto-clients
sudo systemctl enable mosquitto
sudo systemctl status mosquitto
```
✅ `active (running)` en vert. (Touche `q` pour sortir de l'affichage.)
- `enable` = **démarrage automatique** au boot (exigé par M2).
- ⚠️ Par défaut, Mosquitto 2.x n'accepte que les connexions venant **du Pi lui-même**. Il faut le configurer (étape 4).

### Étape 4 — Configuration : écoute réseau + authentification
1. Regarde la config principale : `cat /etc/mosquitto/mosquitto.conf`.
   🔶 Sur Raspberry Pi OS, elle contient normalement une ligne `include_dir /etc/mosquitto/conf.d` et une ligne `log_dest file ...` :
   vérifie-le, ça veut dire que tu peux ajouter ta config dans un fichier séparé et que les logs vont dans un fichier.
2. Crée ton fichier de config :
   ```
   sudo nano /etc/mosquitto/conf.d/ecostream.conf
   ```
   Contenu (chaque ligne expliquée) :
   ```
   # Écouter sur le port MQTT standard, sur toutes les interfaces réseau
   listener 1883
   # Refuser les clients sans identifiant
   allow_anonymous false
   # Fichier des utilisateurs/mots de passe (chiffrés)
   password_file /etc/mosquitto/passwd
   ```
   Enregistrer dans nano : **Ctrl + O**, Entrée, puis **Ctrl + X**.
3. Crée les utilisateurs (un par station + un pour le pont) :
   ```
   sudo mosquitto_passwd -c /etc/mosquitto/passwd station01
   sudo mosquitto_passwd /etc/mosquitto/passwd station02
   sudo mosquitto_passwd /etc/mosquitto/passwd bridge
   ```
   ⚠️ `-c` **crée** (et écrase) le fichier : uniquement pour le **premier** utilisateur.
4. Redémarre et vérifie :
   ```
   sudo systemctl restart mosquitto
   sudo systemctl status mosquitto
   ```
   ⚠️ S'il ne démarre pas : `sudo journalctl -u mosquitto -n 50` montre l'erreur (souvent une faute de frappe dans le fichier,
   ou un avertissement sur les **permissions** du fichier `passwd` → lis le message, il dit quoi faire).
5. Dans le dépôt : copie ton `ecostream.conf` dans `infra/mosquitto/` (sans aucun mot de passe : le fichier `passwd` ne va **jamais** dans Git).

### Étape 5 — Tester (2 fenêtres SSH ouvertes sur le Pi)
Fenêtre A — écouter tout ce qui arrive sur les topics des stations :
```
mosquitto_sub -h localhost -t 'env/stations/+/measurements' -u bridge -P 'motdepasse' -v
```
Fenêtre B — publier un message de test :
```
mosquitto_pub -h localhost -t 'env/stations/test/measurements' -u station01 -P 'motdepasse' -q 1 -m '{"test": 1}'
```
✅ Le message apparaît dans la fenêtre A. (`+` = « n'importe quelle station » ; `-q 1` = QoS 1)
✅ Test de sécurité : refais la commande B **sans** `-u`/`-P` → elle doit être **refusée**.
✅ Test démarrage automatique : `sudo reboot`, reconnecte-toi en SSH, `systemctl status mosquitto` → `active (running)`.
⚠️ Taper un mot de passe dans une commande le laisse dans l'historique du terminal : OK pour un test de labo, à ne pas faire en vrai.

### Étape 6 — Journalisation
- Logs de Mosquitto : `sudo tail -f /var/log/mosquitto/mosquitto.log` (🔶 chemin selon la config vue à l'étape 4.1)
  et `sudo journalctl -u mosquitto -f`.
- ✅ Tu dois y voir les connexions des stations et les refus d'accès. Garde des captures pour le rapport.

### Étape 7 — Donner les infos aux autres
Adresse du Pi, port 1883, identifiants de chaque station → envoyés en **message privé** à Samir (R1), jamais dans Git.

---

## Semaine 1-2 — Le pont MQTT → Kafka (`mqtt-bridge/`)

### Où tourne-t-il ?
Sur le Pi (comme le schéma du sujet). Il doit pouvoir joindre **Kafka** : soit sur le Pi, soit sur un PC.
🔶 Ce choix (question ouverte de l'équipe) se décide avec Asmae (R3), mesures de mémoire à l'appui (`free -h` sur le Pi).

### Préparer Python sur le Pi
```
sudo apt install -y python3-venv
python3 -m venv ~/ecostream-venv
source ~/ecostream-venv/bin/activate
pip install -r requirements.txt     # depuis le dossier ecostream cloné sur le Pi : versions figées de l'équipe
```
⚠️ Ne fais pas `pip install` en dehors d'un environnement virtuel : Raspberry Pi OS récent le refuse
(« externally-managed-environment »), c'est normal.
🔶 Vérifie que `confluent-kafka` 2.16.2 s'installe bien sur le Pi (architecture ARM64) ; sinon, préviens Asmae avant de changer la version.

### Ce que le pont doit faire (logique, à coder étape par étape)
1. Lire la config depuis `.env` : adresse MQTT, identifiants `bridge`, adresse Kafka (`bootstrap.servers`).
2. Créer un **producteur Kafka** (`confluent_kafka.Producer`) avec `acks=all` et `enable.idempotence=true`
   (le broker confirme l'écriture ; pas de doublon créé par les tentatives du producteur).
3. Créer un client MQTT (`paho-mqtt` 2.x : `mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)`),
   s'abonner à `env/stations/+/measurements` en **QoS 1**.
4. À chaque message reçu (`on_message`) :
   - **ne pas modifier** le contenu (le nettoyage, c'est le travail de R4) ;
   - envoyer dans le topic `environment.raw` avec la **clé = `station_id`** (tirée du topic MQTT) →
     tous les messages d'une station vont dans la même partition, donc **restent dans l'ordre** ;
   - ajouter l'**heure d'ingestion** (UTC) dans l'en-tête (header) Kafka nommé **`ingestion_ts_utc`** (nom fixé par le contrat), sans toucher au JSON :
     le sujet demande de garder séparés le temps de l'événement et le temps d'ingestion ;
   - appeler `producer.poll(0)` régulièrement pour recevoir les accusés de réception ; compter les erreurs.
5. À l'arrêt (Ctrl + C) : `producer.flush()` pour ne perdre aucun message en attente.
6. Reconnexion : `paho-mqtt` se reconnecte automatiquement une fois connecté via `loop_forever()` ;
   journalise chaque déconnexion/reconnexion (utile pour M9).
7. Journaliser toutes les N secondes : nb de messages reçus, envoyés, en erreur.

✅ Test : simulateur de Samir → Mosquitto → pont → lecture de `environment.raw` avec la commande de lecture qu'Asmae te donnera.
💡 Ensuite, fais-en un **service systemd** (comme Mosquitto) pour qu'il redémarre tout seul : demande de l'aide pour le fichier `.service`.

---

## Semaines 3 et 4
- S3 : tests de résilience avec Asmae : redémarrer Mosquitto (`sudo systemctl restart mosquitto`) pendant que tout tourne →
  combien de messages perdus ? dupliqués ? temps de reprise ?
- S4 : campagne de 20 min (M9), coupure Wi-Fi.
- Rapport : ta partie = installation du Pi, sécurité MQTT (auth, refus anonymes), service automatique, logs, pont, QoS 1 et doublons.

## Tes interfaces avec les autres
| Avec | Quoi |
|---|---|
| Samir (R1) | Adresse du Pi, port, identifiants des stations. |
| Asmae (R3) | Adresse de Kafka accessible depuis le Pi ; nom exact du topic `environment.raw`. |
| Marouane (R4) | Il lit `environment.raw` : clé `station_id` et en-tête `ingestion_ts_utc`, comme fixé par le contrat (v1.1). Préviens-le si quelque chose change. |

## Checklist « fini »
- [ ] Mosquitto démarre seul au boot, refuse les anonymes, logs consultables.
- [ ] `mosquitto_sub` sur `env/stations/+/measurements` reçoit les 2 stations.
- [ ] Le pont écrit dans `environment.raw` avec clé = `station_id`, sans perte au redémarrage du pont (flush).
- [ ] `infra/mosquitto/ecostream.conf` dans Git, **sans** le fichier `passwd`.
- [ ] README dans `mqtt-bridge/` : installation sur le Pi, variables du `.env`, lancement, service.

## Docs officielles
Mosquitto : https://mosquitto.org/documentation/ · Raspberry Pi : https://www.raspberrypi.com/documentation/ ·
paho-mqtt : https://eclipse.dev/paho/files/paho.mqtt.python/html/ · confluent-kafka : https://docs.confluent.io/kafka-clients/python/current/overview.html

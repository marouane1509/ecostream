# R2 — Raspberry Pi, Mosquitto et pont MQTT → Kafka

Le Raspberry Pi 4 héberge Mosquitto et le pont Python. L’ESP3 physique produit une humidité synthétique pour `station01`. Le simulateur publie les mesures de `station02`. Le pont reçoit `env/stations/+/measurements` en QoS 1 et écrit les mêmes octets dans `environment.raw`, avec `station_id` comme clé et `ingestion_ts_utc` dans les en-têtes Kafka.

## Installer sur un nouveau Pi de test

Les fichiers Python sont les versions vérifiées sur le Pi d’EcoStream. Les unités systemd et le fichier Mosquitto fournis sont des modèles d’installation reproductible sous `/opt/ecostream` et le compte de service `ecostream`. Le Pi de la démonstration utilise déjà ses unités et son environnement virtuel sous le compte `ecogroup`. Utilisez ce script sur un Pi sans installation EcoStream existante.

Lancez le script depuis la racine du dépôt sur Raspberry Pi OS.

```bash
sudo sh infra/install-r2.sh
```

Le script installe Mosquitto et l’environnement Python épinglé, puis prépare les fichiers de configuration. En cas d’échec avant la fin, corrigez la cause et relancez le même script. Il préserve les fichiers de réglage déjà saisis pendant cette installation.

1. Éditez `/etc/ecostream/bridge.env` et `/etc/ecostream/simulator.env` avec `sudoedit`. Renseignez les vrais identifiants MQTT. Dans le fichier du pont, remplacez `KAFKA_BOOTSTRAP_SERVERS` par l’adresse et le port annoncés par le broker Kafka KRaft.
2. Sur un nouveau Pi où le fichier de mots de passe n’existe pas encore, créez les comptes ci-dessous. Les mots de passe se saisissent à l’invite. Pour ajouter un compte à un fichier existant, utilisez `mosquitto_passwd` sans `-c`.

   ```bash
   sudo mosquitto_passwd -c /etc/mosquitto/ecostream.passwd bridge
   sudo mosquitto_passwd /etc/mosquitto/ecostream.passwd simulator
   sudo mosquitto_passwd /etc/mosquitto/ecostream.passwd station01
   sudo chown root:mosquitto /etc/mosquitto/ecostream.passwd
   sudo chmod 640 /etc/mosquitto/ecostream.passwd
   ```

3. Vérifiez que Kafka est joignable depuis le Pi et que `environment.raw` a été créé par les scripts Kafka de l’équipe. Chargez la configuration Mosquitto du Pi de test, puis activez les deux services.

   ```bash
   sudo systemctl enable mosquitto
   sudo systemctl restart mosquitto
   sudo systemctl enable --now ecostream-bridge ecostream-simulator
   systemctl is-active mosquitto ecostream-bridge ecostream-simulator
   systemctl is-enabled mosquitto ecostream-bridge ecostream-simulator
   ```

4. Sur le poste de développement ESP3, préparez un `secrets.h` local à partir de `esp32/emulateur_mqtt/secrets.example.h`. Pour l’ESP3, réglez `GRANDEUR=3`, l’adresse du Pi et le compte MQTT de `station01`. Le profil du simulateur `SIM_STATIONS=station02` laisse `station01` à la carte physique.

## Vérifier et relire le flux

```bash
journalctl -u mosquitto -u ecostream-bridge -u ecostream-simulator -n 40 --no-pager
python3 -B -m unittest discover -s tests -p test_r2_ingestion.py -v
```

L’intégration peut aussi être contrôlée avec un consommateur de vérification depuis la racine du dépôt. Remplacez l’adresse d’exemple par le listener Kafka annoncé sur le réseau de démo.

```bash
PYTHONPATH=. python3 tests/verify_r2_kafka.py --bootstrap kafka-host.example:9094
```

Sous PowerShell, utilisez `$env:PYTHONPATH = '.'` puis lancez le même script avec `python`. Le consommateur n’envoie aucun message et ne valide aucune position Kafka.

Les tests unitaires isolent les clients réseau. Ils vérifient la reprise après un échec de livraison, la conservation de la clé, des octets et de l’en-tête, ainsi que l’émission MQTT v1.1 en QoS 1 lorsque seule `station02` est activée.

Pour contrôler l’intégration, abonnez un client MQTT authentifié à `env/stations/+/measurements` et lancez la lecture de `environment.raw` depuis un groupe d’audit distinct, sans réinitialiser les groupes existants. Comparez les `event_id`, les octets et la clé de station entre les deux flux. Les preuves déjà obtenues figurent dans [le dossier de mesures](../docs/mesures/r2-2026-12-15/rapport-r2-20min.md) et dans [la vérification de l’ESP3 physique](../docs/mesures/r2-2026-12-15/verification-esp3.md).

## Exploitation et limites

- Configurez `SIM_STATIONS=station02` pour la démo physique. Le programme conserve le profil à trois stations comme valeur de secours si la variable manque. Toute modification du profil passe par un redémarrage planifié du seul simulateur.
- Le tampon du pont conserve son premier message jusqu’à confirmation Kafka, puis envoie le suivant. Une erreur de livraison déclenche une nouvelle tentative avec le même contenu et le même horodatage d’ingestion.
- Le tampon est en mémoire. Un arrêt brutal ou sa saturation peut entraîner des pertes. Une retransmission peut produire des doublons que le consommateur traite par `event_id`.
- Les fichiers `*.env`, `secrets.h`, les fichiers de mots de passe, les images de l’ESP32 contenant les identifiants et les sauvegardes flash restent hors Git. Les fichiers d’exemple sont destinés à Git.
- L’essai nominal de 20 minutes couvre MQTT → Kafka et la validation R4 des trames. La reprise après coupure et la latence jusqu’au tableau de bord restent à mesurer.

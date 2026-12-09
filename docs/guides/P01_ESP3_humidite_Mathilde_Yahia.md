# Phase 01 — ESP3 : émulateur de humidité (Mathilde + Yahia)

> Consigne « Phase 01 » du professeur : **3 ESP32 forment une seule station, `station01`**.
> Chaque ESP32 **émule** (invente au hasard, dans une plage donnée) **une seule** grandeur.
> Votre binôme s'occupe de l'**ESP3** : **humidité**, plage **10 à 15 %**, champ du contrat `humidity_pct`.
> Contrat de données : `schemas/README.md` (version 1.1), sections 2 et 3.
> Légende : ✅ vous devez voir ça · ⚠️ piège fréquent · 🔶 à vérifier · 💡 conseil

| ESP32 | Grandeur | Plage normale (prof) | Binôme |
|---|---|---|---|
| ESP1 | température | −1 à 15 °C | Asmae + Kenza |
| ESP2 | pression | 2 à 2,5 bar (2 000 à 2 500 hPa) | Samir + Marouane |
| ESP3 | humidité | 10 à 15 % | Mathilde + Yahia |

---

## Qui fait quoi dans le binôme
- **Chacun peut installer Arduino IDE et programmer l'ESP32 sur son propre PC** : le programme est dans Git
  (`esp32/`), donc n'importe quel PC qui a fait les étapes 0 à 2 peut le téléverser. Il suffit de brancher l'ESP32 sur ce PC.
- Un seul PC à la fois est branché à l'ESP32. 💡 Faites les étapes 0 à 2 **sur les deux PC en même temps**,
  puis branchez l'ESP32 sur l'un, et changez de PC à l'étape suivante : vous saurez faire tous les deux.
- Quand l'un tape, l'autre lit le guide et vérifie les ✅.
- ⚠️ **Mathilde a un Mac** : Arduino IDE existe sur Mac, ça fonctionne aussi. Si le port n'apparaît pas sur le Mac
  (pilote USB), faites les étapes 3 à 5 sur le PC de Yahia : le résultat est le même.

---

## Étape 0 — Récupérer le projet à jour (sur chaque PC)
Dans le terminal de VS Code, dossier `ecostream` :
```
git switch main
git pull
```
✅ Les dossiers `esp32/bonjour/` et `esp32/emulateur/` existent.

## Étape 1 — Installer Arduino IDE 2
1. Ouvrez **https://www.arduino.cc/en/software**.
2. Dans **Arduino IDE 2.x**, choisissez votre système : **Windows** (`.exe`, « Win 10 and newer, 64 bits »)
   ou **macOS** (puce Apple ou Intel, selon le Mac).
3. Si le site propose un don : **« Just Download »**.
4. Installez avec les options par défaut. ⚠️ Windows : s'il propose d'installer des **pilotes USB**, acceptez.
5. Lancez **Arduino IDE**. ⚠️ Si Windows demande l'accès au réseau : **Autoriser**.
✅ Une fenêtre s'ouvre avec un programme vide (`void setup()` et `void loop()`).

## Étape 2 — Ajouter les cartes ESP32
1. Menu **File → Preferences** (macOS : **Arduino IDE → Settings**).
2. Dans **« Additional boards manager URLs »**, collez :
   `https://espressif.github.io/arduino-esp32/package_esp32_index.json`
   🔶 Adresse officielle d'Espressif (doc « Arduino core for ESP32 », page *Installing*) ; vérifiez-la si Arduino affiche une erreur.
3. **OK**.
4. Menu **Tools → Board → Boards Manager**, tapez `esp32`, installez **« esp32 by Espressif Systems »**.
   ⚠️ Gros téléchargement : plusieurs minutes sur le Wi-Fi de l'école.
✅ « INSTALLED » s'affiche sous « esp32 by Espressif Systems ».

## Étape 3 — Brancher l'ESP32 et choisir le port
1. Branchez l'ESP3 au PC avec le câble USB du kit.
2. **Windows** : clic droit sur **Démarrer → Gestionnaire de périphériques → Ports (COM et LPT)**.
   ✅ Une ligne du type « Silicon Labs CP210x … (COM3) » ou « USB-SERIAL CH340 (COM4) ».
   **macOS** : le port apparaît directement dans Arduino (étape 3.4), sous un nom du type `/dev/cu.usbserial-…`,
   `/dev/cu.SLAB_USBtoUART` ou `/dev/cu.wchusbserial…` 🔶.
   ⚠️ Rien n'apparaît : changez de câble (certains ne font que charger). Sinon, regardez la petite puce près du port USB
   de la carte (**CP2102** ou **CH340**) et installez le pilote du fabricant (Silicon Labs ou WCH).
3. Dans Arduino : **Tools → Board → esp32 → ESP32S3 Dev Module**.
   ⚠️ Les cartes du kit sont des **ESP32-S3**, pas des ESP32 classiques (vérifié sur l'ESP2 le 2026-12-07).
   Avec « ESP32 Dev Module », le téléversement échoue avec `This chip is ESP32-S3, not ESP32`.
4. **Tools → Port** → choisissez le port vu au point 2.
5. **Tools → USB CDC On Boot → Enabled**.
   Pourquoi : sur la prise USB « native » de la S3, sans cette option, les messages de la carte n'arrivent pas au PC
   et le moniteur série reste vide. À vérifier dans **chaque** fenêtre d'Arduino (chaque programme ouvert).
✅ En bas à droite d'Arduino : « ESP32S3 Dev Module on COMx » (ou le nom du port sur Mac).

## Étape 4 — Premier programme : « Bonjour »
1. **File → Open** → ouvrez `ecostream/esp32/bonjour/bonjour.ino`.
2. Cliquez sur la **flèche →** (Upload / Téléverser) en haut à gauche.
   ⚠️ Si ça reste bloqué sur `Connecting....` : **maintenez le bouton BOOT** de la carte jusqu'à ce que le pourcentage avance.
   ✅ En bas : `Hard resetting via RTS pin...` (le téléversement est fini).
3. **Tools → Serial Monitor**, réglez la vitesse sur **115200 baud** (à droite de l'onglet).
   ⚠️ Pas le **Serial Plotter** (icône en forme de courbe juste à côté) : il dessine des courbes et n'affiche pas le texte.
✅ `Bonjour EcoStream` s'affiche chaque seconde. La carte, le câble et le port fonctionnent.

## Étape 5 — L'émulateur de humidité
1. **File → Open** → ouvrez `ecostream/esp32/emulateur/emulateur.ino`.
2. Arduino ouvre une nouvelle fenêtre : revérifiez **ESP32S3 Dev Module**, le port et **USB CDC On Boot → Enabled** (étape 3).
3. Ligne `#define GRANDEUR 1` : mettez **`3`** pour l'ESP3 (humidité). Enregistrez (**Ctrl + S**, ou **Cmd + S** sur Mac).
4. Téléversez (flèche →), puis ouvrez le **Serial Monitor** à **115200 baud**.
✅ Toutes les 3 secondes, une ligne du type :
```
humidity_pct = 12.64
```
✅ Vérifiez sur une dizaine de lignes que chaque valeur est **entre 10.00 et 15.00**.
⚠️ **Ne commitez pas** le changement de `GRANDEUR` : chaque binôme a sa valeur, Git n'en garde qu'une.
Si `git status` montre `esp32/emulateur/emulateur.ino` modifié, laissez-le hors de vos `git add`.
💡 Testé le 2026-12-07 sur l'ESP2 (ESP32-S3) avec `GRANDEUR 2` : valeurs entre 2000 et 2500 hPa. Si une erreur s'affiche, envoyez une capture.

## Étape 6 — Montrer que ça marche
Envoyez sur le groupe une **capture du Serial Monitor** de l'étape 5. Quand les 3 binômes ont la leur,
les 3 émulateurs de `station01` fonctionnent.

## Étape 7 — Envoyer les mesures en MQTT
Programme : `esp32/emulateur_mqtt/`. Testé le 2026-12-09 sur l'ESP2 : un message toutes les 3 s, reçu par le broker
et conforme au contrat v1.1.
L'ESP32 se connecte au Wi-Fi, prend l'heure exacte par NTP, fabrique le message JSON v1.1 (seul `humidity_pct` est rempli,
les autres mesures à `null`) et le publie en **QoS 1** sur `env/stations/station01/measurements`.

⚠️ **Un seul broker pour les 3 ESP32.** Les 3 binômes envoient vers **le même PC**, celui qui fait tourner Mosquitto.
Mettez-vous d'accord avant de commencer : quel PC héberge le broker, et quel Wi-Fi.

### 7.1 Le Wi-Fi
- Le Wi-Fi de l'école demande le compte personnel de l'élève : **ne mettez pas votre compte d'école dans l'ESP32**
  (le mot de passe serait écrit en clair sur une carte qui passe de main en main).
- Utilisez un **partage de connexion** de téléphone en **2,4 GHz** : iPhone → « Maximiser la compatibilité » ;
  Android → bande 2,4 GHz. 🔶 Vérifiez combien d'appareils il accepte (PC du broker + 3 ESP32 = 4).
- **Le PC du broker et les ESP32 doivent être connectés à ce même partage.**
- ⚠️ Le nom du Wi-Fi respecte les majuscules (`Marouane` ≠ `MAROUANE`). Nom exact : sur le PC connecté,
  `netsh wlan show interfaces` → ligne `SSID`.

### 7.2 La bibliothèque MQTT (une fois par PC qui programme)
Arduino → icône des livres (**Library Manager**) → cherchez `MQTT Gaehwiler` → installez **« MQTT » by Joel Gaehwiler**,
version **2.6.0** (celle testée). ⚠️ Pas « PubSubClient » : elle ne sait pas publier en QoS 1.

### 7.3 Le broker (seulement sur le PC qui l'héberge)
Docker Desktop lancé, terminal dans le dossier `ecostream`, fichier `.env` créé une fois (`copy .env.example .env`) :
```
docker compose --env-file .env -f infra/docker-compose.yml --profile mqtt up -d
```
✅ `Container ecostream-mosquitto Started`.
Adresse de ce PC : `ipconfig` → « Carte réseau sans fil Wi-Fi » → **Adresse IPv4** (avec un partage d'iPhone : `172.20.10.x`).

### 7.4 Vos réglages : `secrets.h`
```
copy esp32\emulateur_mqtt\secrets.example.h esp32\emulateur_mqtt\secrets.h
```
Puis dans Arduino, **File → Open** → `esp32/emulateur_mqtt/emulateur_mqtt.ino`, onglet **`secrets.h`** :
- `#define GRANDEUR 3` (ESP3, humidité) ;
- `WIFI_SSID` et `WIFI_PASSWORD` : le partage de connexion ;
- `MQTT_HOST` : l'adresse IPv4 du PC du broker (7.3) ;
- `MQTT_USER` et `MQTT_PASSWORD` : laissez `""`.
⚠️ Écrivez-les dans **`secrets.h`**, jamais dans `secrets.example.h` (lui part sur GitHub). `secrets.h` est ignoré par Git.
💡 VS Code souligne parfois `secrets.h` en rouge : il ne connaît pas Arduino, ce n'est pas une vraie erreur.

### 7.5 Téléverser et vérifier
1. **ESP32S3 Dev Module**, le port, **USB CDC On Boot → Enabled** ; téléversez ; **Serial Monitor** à 115200 baud.
✅ Dans le Serial Monitor :
```
Wi-Fi OK, adresse de la carte : …
Heure OK : 2026-…Z
MQTT OK
envoyé : {"event_id":"…","schema_version":"1.1","station_id":"station01",…}
```
2. Sur le PC du broker, écoutez ce qui arrive (c'est le « PC : lecture des données reçues » du prof) :
```
docker exec -it ecostream-mosquitto mosquitto_sub -t "env/stations/+/measurements" -q 1 -v
```
✅ Une ligne toutes les 3 s : `env/stations/station01/measurements {… "humidity_pct":… }`.
Quand les 3 ESP32 tournent, les 3 grandeurs arrivent sur ce même topic.

## La suite
Le pont MQTT → Kafka de Yahia (R2) enverra ces messages dans `environment.raw`, où le consommateur de Marouane (R4)
les valide et calcule les fenêtres 1 min / 5 min.

## Si ça bloque
| Symptôme | Que faire |
|---|---|
| Aucun port dans **Tools → Port** | Autre câble USB ; pilote CP210x ou CH340 (étape 3) |
| `This chip is ESP32-S3, not ESP32` | Carte **ESP32S3 Dev Module** (étape 3.3) |
| Téléversement OK mais moniteur vide | **USB CDC On Boot → Enabled**, re-téléverser ; vérifier que c'est le Serial Monitor et pas le Plotter |
| `Connecting....` puis échec | Maintenir **BOOT** pendant le téléversement |
| Caractères bizarres dans le Serial Monitor | Vitesse du moniteur ≠ **115200 baud** |
| « esp32 » introuvable dans Boards Manager | Vérifier l'adresse de l'étape 2, puis relancer Arduino IDE |
| Une erreur rouge à la compilation | Capture d'écran sur le groupe |
| `secrets.h: No such file or directory` | Étape 7.4 : copier `secrets.example.h` en `secrets.h` |
| `Wi-Fi : connexion à …` puis des points sans fin | Nom exact et mot de passe du Wi-Fi ; partage en 2,4 GHz |
| `Heure : attente du serveur NTP` sans fin | Le Wi-Fi n'a pas accès à Internet |
| `MQTT : échec` | `MQTT_HOST` = IPv4 du PC du broker ; même Wi-Fi ; Mosquitto lancé (`docker ps`) ; pare-feu Windows, port 1883 |

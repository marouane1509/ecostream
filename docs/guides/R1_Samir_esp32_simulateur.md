# Guide R1 — ESP32 & simulateur (Samir)

> Prérequis : avoir fait le guide `00_demarrage_commun.md`.
> Tâche du sujet : **M1** — firmware ESP32 ou générateur ; émission toutes les 2 à 5 s ;
> reconnexion Wi-Fi/MQTT ; deux stations logiques ; message JSON valide.
> Ton dossier : `esp32/` · Branches : `r1/...`
> Légende : ✅ tu dois voir ça · ⚠️ piège fréquent · 🔶 à vérifier · 💡 conseil

---

## ✅ Contrat de données v1.1 — ce que tu dois respecter
> 🆕 **Version 1.1 (2026-12-07, consigne « Phase 01 » du prof)** : `station01` = **3 ESP32**, chacun émule **une seule** grandeur. Lis **`schemas/README.md`** (sections 2 à 6) et regarde `schemas/example_measurement_v1.json` (un message de l'ESP1).

| ESP32 | Grandeur émulée | Plage normale (prof) | Champ renseigné (les 3 autres mesures à `null`) |
|---|---|---|---|
| ESP1 | température | −1 à 15 °C | `temperature_c` |
| ESP2 | pression | 2 à 2,5 bar | `pressure_hpa` = bar × 1000 (2 000 à 2 500) |
| ESP3 | humidité | 10 à 15 % | `humidity_pct` |

Pour les 3 ESP32 **et** le simulateur :
- les **10 champs toujours présents**, même si une mesure a échoué (elle vaut alors `null`) ; aucun champ en plus ;
- `schema_version` = `"1.1"` ; `station_id` = `"station01"` (les 3 ESP32, même topic `env/stations/station01/measurements`) / `"station02"` (simulateur, les 3 grandeurs dans chaque message) ;
- `timestamp_utc` en UTC : `2026-12-02T14:03:05Z` (ESP32) ; côté Python, `datetime.now(timezone.utc).isoformat()` (qui finit par `+00:00`) est accepté ;
- `pm25_ugm3` = `null` (pas de capteur de particules) ; `source` = `"synthetic"` (les ESP32 **émulent** leurs valeurs, comme le simulateur) ; `quality_flag` = toujours `"ok"` ;
- `event_id` créé **une seule fois par mesure** : si le message est renvoyé, il garde le même identifiant (sinon les doublons ne sont plus détectables) ;
- les valeurs émulées restent dans les **plages normales** ci-dessus (sinon `suspect`), et jamais hors des plages « impossibles » (section 3), sinon le message est rejeté.

---

## 0. Ta mission en une phrase
Faire naître les données : une **vraie station** (ESP32 + capteur) et une **station simulée** (script Python),
qui envoient toutes les deux le **même** message JSON au broker MQTT.

## 1. Ce que tu vas apprendre
- Programmer une carte **ESP32** (petit ordinateur avec Wi-Fi) avec l'Arduino IDE.
- Brancher un capteur **BME280** en **I²C** (2 fils de données : SDA et SCL).
- Publier un message **MQTT** et gérer les coupures (reconnexion).
- Écrire un simulateur Python avec `paho-mqtt`.

## 2. Ton matériel
| Élément | Remarque |
|---|---|
| Carte ESP32 (type « DevKit ») | |
| Module BME280 | ⚠️ certains modules vendus « BME280 » sont des **BMP280** (pas d'humidité). On le verra au test. |
| 4 fils Dupont + breadboard | |
| Câble USB **de données** | ⚠️ certains câbles ne font que charger : si le PC ne voit rien, change de câble. |

---

## Semaine 1 — Faire parler l'ESP32

### Étape 1 — Installer Arduino IDE 2
1. https://www.arduino.cc/en/software → télécharge **Arduino IDE 2.x** pour ton système → installe.
2. Ouvre-le. Menu **Fichier → Préférences**.
3. Dans **« URL de gestionnaire de cartes supplémentaires »**, colle l'URL indiquée dans la doc officielle Espressif
   (page *Installing* de « Arduino core for ESP32 »).
   🔶 À la date d'écriture : `https://espressif.github.io/arduino-esp32/package_esp32_index.json` — vérifie sur la doc.
4. Menu **Outils → Carte → Gestionnaire de cartes**, cherche `esp32`, installe **« esp32 by Espressif Systems »**.

### Étape 2 — Brancher l'ESP32 et le reconnaître
1. Branche l'ESP32 en USB.
2. **Windows** : clic droit sur le bouton Démarrer → **Gestionnaire de périphériques** → déplie **Ports (COM et LPT)**.
   ✅ Une ligne du type « Silicon Labs CP210x … (COM3) » ou « USB-SERIAL CH340 (COM4) » apparaît.
   ⚠️ Rien n'apparaît ? Regarde la puce écrite près du port USB de la carte (CP2102 ou CH340) et installe
   le pilote correspondant depuis le site du fabricant (Silicon Labs ou WCH). Ou change de câble.
3. Dans Arduino IDE : **Outils → Carte → esp32 → ESP32S3 Dev Module** (les cartes du kit sont des ESP32-S3), **Outils → Port → COMx**, puis **Outils → USB CDC On Boot → Enabled** (sinon le moniteur série reste vide).

### Étape 3 — Premier programme : « Bonjour »
1. Écris un programme qui, dans `setup()`, démarre la liaison série à **115200** bauds et affiche un texte toutes les secondes dans `loop()`.
2. Clique sur la **flèche →** (Téléverser).
   ⚠️ Si ça reste bloqué sur `Connecting....`, maintiens le bouton **BOOT** de la carte appuyé jusqu'à ce que le téléversement démarre.
3. Ouvre **Outils → Moniteur série**, règle-le sur **115200**.
   ✅ Ton texte s'affiche chaque seconde.

### Étape 4 — Brancher le BME280 (ESP32 débranché !)
| BME280 | ESP32 (DevKit classique) |
|---|---|
| VCC / VIN | **3V3** (pas 5V) |
| GND | GND |
| SDA | GPIO **21** |
| SCL | GPIO **22** |
🔶 21/22 sont les broches I²C par défaut des ESP32 « DevKit » classiques ; vérifie le schéma de ta carte.

### Étape 5 — Lire le capteur
1. **Outils → Gérer les bibliothèques**, cherche **Adafruit BME280 Library**, installe (accepte **« Installer tout »** pour les dépendances).
2. **Fichier → Exemples → Adafruit BME280 Library → bme280test** → téléverse → moniteur série.
   ✅ Température, pression, humidité s'affichent.
   ⚠️ « Could not find a valid BME280 sensor » : l'adresse I²C est souvent **0x76** au lieu de 0x77 → modifie
   l'appel `bme.begin()` en `bme.begin(0x76)`. Vérifie aussi les fils.
   ⚠️ Si l'exemple affiche un identifiant de capteur indiquant un **BMP280**, tu n'auras pas l'humidité : préviens l'équipe.

### Étape 6 — Se connecter au Wi-Fi
- Utilise la bibliothèque `WiFi.h` (fournie avec la carte) : `WiFi.begin(ssid, motdepasse)` puis attendre `WL_CONNECTED`.
- ⚠️ L'ESP32 ne fonctionne qu'en **Wi-Fi 2,4 GHz**, et pas avec les Wi-Fi d'école à page de connexion ou à identifiant
  personnel. 💡 Pour les tests : partage de connexion d'un téléphone réglé en 2,4 GHz.
- **Secrets** : mets SSID, mot de passe Wi-Fi et identifiants MQTT dans `esp32/<ton_projet>/secrets.h`
  (ignoré par Git) et commite un `secrets.example.h` avec de fausses valeurs.

### Étape 7 — Mettre l'heure (indispensable pour `timestamp_utc`)
- L'ESP32 ne connaît pas l'heure au démarrage. Synchronise-la par **NTP** avec `configTime(0, 0, "pool.ntp.org")`
  (0 = UTC), puis lis l'heure avec `getLocalTime(...)`.
- Format attendu : **ISO 8601 en UTC**, ex. `2026-12-02T14:03:05Z`.

### Étape 8 — Publier en MQTT
- Le sujet parle de **QoS 1** (le message est redélivré tant que le broker n'a pas confirmé → doublons possibles).
  💡 Choisis une bibliothèque MQTT Arduino qui sait **publier en QoS 1**.
  🔶 La très connue `PubSubClient` ne publie qu'en QoS 0 (vérifie dans sa doc) ; la bibliothèque **« MQTT » de Joël Gähwiler**
  indique supporter QoS 0, 1 et 2 — vérifie dans sa documentation avant de choisir, et note ton choix dans ta PR.
- Topic : `env/stations/<station_id>/measurements` (ex. `env/stations/station01/measurements`).
- Pour fabriquer le JSON proprement : bibliothèque **ArduinoJson** (Benoît Blanchon).
- Le message doit contenir **tous** les champs du contrat (section 3 du sujet, fichier dans `schemas/`) :
  `event_id` (UUID unique), `schema_version`, `station_id`, `timestamp_utc`, `temperature_c`, `humidity_pct`,
  `pressure_hpa`, `pm25_ugm3` (null si pas de capteur), `source` = `"sensor"`, `quality_flag`.
- `event_id` : un UUID v4 généré à chaque mesure (16 octets aléatoires avec `esp_random()`, mis au format UUID).
- Envoi **toutes les 2 à 5 s** (💡 3 s).

### Étape 9 — La reconnexion (exigée par M1)
Dans `loop()`, à chaque tour :
1. si le Wi-Fi est perdu → relancer la connexion **sans bloquer** indéfiniment ;
2. si MQTT est déconnecté → retenter toutes les quelques secondes ;
3. sinon → publier si l'intervalle est écoulé.
💡 N'utilise pas de longues boucles `while` bloquantes : sinon l'ESP32 « gèle » pendant une coupure.
✅ Test : coupe le partage de connexion 30 s, rallume → les messages reprennent tout seuls.

**Tester la réception** : avec Yahia (R2), qui lance `mosquitto_sub` sur le Pi, ou en local avec le Mosquitto Docker
d'Asmae + l'application **MQTT Explorer** (https://mqtt-explorer.com).

---

## Semaine 1 (suite) — Le simulateur Python (2ᵉ station logique)

Fichier proposé : `esp32/simulator/simulator.py`, lancé avec `python -m esp32.simulator.simulator` (🔶 à ajuster selon la structure).

Ce qu'il doit faire :
1. Lire l'adresse du broker, le port, l'utilisateur et le mot de passe depuis `.env` (jamais en dur).
2. Se connecter avec `paho-mqtt`. ⚠️ En version 2.x de paho-mqtt, on crée le client avec
   `mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)` ; les exemples anciens d'Internet sont en version 1.
3. Toutes les 3 s : fabriquer un message au **même format** que l'ESP32 avec `source = "synthetic"`,
   `station_id = "station02"`, `event_id = str(uuid.uuid4())`, horodatage UTC
   (`datetime.now(timezone.utc).isoformat()`).
4. Valeurs réalistes : une base (ex. 21 °C, 45 %, 1013 hPa) + un petit bruit aléatoire.
   **Graine aléatoire fixée** (`random.seed(42)`) pour pouvoir rejouer exactement la même série.
5. Publier en **QoS 1** sur `env/stations/station02/measurements`.
6. Gérer Ctrl + C proprement (déconnexion).

💡 Garde une option pour lancer **plusieurs stations simulées** : tout le monde l'utilisera pour développer sans matériel.
💡 Mathilde (R5) aura besoin d'une série longue et reproductible : prévois de pouvoir écrire les messages dans un **fichier CSV/JSON**
au lieu de les publier (mode « hors ligne »). Mettez-vous d'accord ensemble.

---

## Semaines 2 à 4
- S2 : faire tourner ESP32 + simulateur en continu vers le Pi ; corriger ce que R4 signale comme invalide.
- S3 : aider Mathilde à générer le jeu de données avec anomalies.
- S4 : campagne de 20 min (M9) : l'ESP32 doit tenir 20 min, et survivre à une coupure Wi-Fi.
- Rapport : ta partie = matériel, câblage (photo), firmware, reconnexion, **limites du capteur**
  (précision du BME280 : 🔶 à lire dans la fiche technique Bosch, lien dans le sujet).

## Tes interfaces avec les autres
| Avec | Quoi |
|---|---|
| Toute l'équipe | Le contrat JSON (`schemas/`) : tu l'appliques à la lettre. |
| Yahia (R2) | Adresse du Pi, port MQTT, identifiants de tes stations. |
| Mathilde (R5) | Le simulateur en mode fichier pour le jeu de données. |

## Checklist « fini »
- [ ] L'ESP32 publie un JSON valide toutes les 2-5 s, avec heure UTC correcte.
- [ ] Il se reconnecte seul après une coupure Wi-Fi et après un redémarrage du broker.
- [ ] Le simulateur publie le même format pour une 2ᵉ station.
- [ ] Les messages de l'ESP32 et du simulateur respectent le contrat v1.1 (`schemas/`) : comparés à `example_measurement_v1.json`.
- [ ] Aucun secret dans Git (`secrets.h` ignoré, `secrets.example.h` commité).
- [ ] Un README dans `esp32/` : câblage, bibliothèques et versions, comment téléverser, comment lancer le simulateur.

## Docs officielles
- Arduino core ESP32 (Espressif) : https://docs.espressif.com/projects/arduino-esp32/en/latest/
- BME280 (Bosch) : lien dans le sujet, section 9 · paho-mqtt : https://eclipse.dev/paho/files/paho.mqtt.python/html/

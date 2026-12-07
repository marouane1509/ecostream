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

## La suite (pas encore à faire)
Pour que l'ESP32 envoie ses mesures au lieu de les afficher, viendront dans l'ordre :
**Wi-Fi** (⚠️ 2,4 GHz uniquement) → **heure par NTP** (pour `timestamp_utc`) → **message JSON du contrat v1.1**
(une seule mesure renseignée, les autres à `null`) → **publication MQTT** vers le broker de la phase 1
(« PC : lecture des données reçues » sur le tableau du prof). Le broker n'est pas encore choisi : ce guide sera complété.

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

// Réglages propres à UNE carte ESP32 (modèle).
// 1. Copier ce fichier en "secrets.h", dans ce même dossier.
// 2. Remplir secrets.h. Il n'est JAMAIS commité (.gitignore : esp32/**/secrets.h) : il contient le mot de passe Wi-Fi.

// Quelle grandeur cette carte émule (même numérotation que esp32/emulateur) :
//   1 = ESP1, température   2 = ESP2, pression   3 = ESP3, humidité
#define GRANDEUR 1

// Wi-Fi (2,4 GHz uniquement : l'ESP32 ne voit pas le 5 GHz)
#define WIFI_SSID     "nom_du_wifi"
#define WIFI_PASSWORD "mot_de_passe_du_wifi"

// Broker MQTT : adresse IPv4 du PC qui fait tourner Mosquitto (commande ipconfig sur ce PC).
// Ce PC doit être connecté au MÊME Wi-Fi que l'ESP32.
#define MQTT_HOST "192.168.1.20"
#define MQTT_PORT 1883

// Laisser vide pour le Mosquitto de développement (infra/, connexions anonymes).
// À remplir pour le broker du Raspberry Pi, qui exige un compte (guide R2).
#define MQTT_USER     ""
#define MQTT_PASSWORD ""

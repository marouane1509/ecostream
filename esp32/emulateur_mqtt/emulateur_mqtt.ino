// EcoStream - Phase 01 : émulateur d'une grandeur de station01, envoyée en MQTT (tâche M1).
// Même principe que esp32/emulateur, mais au lieu d'afficher la valeur, la carte :
//   1. se connecte au Wi-Fi,
//   2. récupère l'heure exacte par NTP (pour timestamp_utc),
//   3. fabrique un message JSON du contrat v1.1 (schemas/README.md, section 2),
//   4. le publie en QoS 1 sur env/stations/station01/measurements.
//
// Avant de téléverser : copier secrets.example.h en secrets.h et le remplir (GRANDEUR, Wi-Fi, broker).
// Bibliothèque à installer : « MQTT » de Joel Gaehwiler (gestionnaire de bibliothèques d'Arduino IDE).
// Carte : ESP32S3 Dev Module, avec Tools -> USB CDC On Boot -> Enabled.

#include <WiFi.h>
#include <MQTT.h>
#include <time.h>
#include "secrets.h"

#define STATION_ID "station01"
const char TOPIC[] = "env/stations/" STATION_ID "/measurements";
const unsigned long PERIODE_MS = 3000;  // une mesure toutes les 3 s (le sujet demande 2 à 5 s)

WiFiClient reseau;
MQTTClient client(512);  // 512 octets : assez pour un message JSON (environ 260 octets)

char message[400];            // dernier message fabriqué
bool enAttente = false;       // true tant que ce message n'a pas été confirmé par le broker
unsigned long dernierEssai = 0;

// ---------------------------------------------------------------- la mesure émulée
float valeurEmulee() {
  float hasard = random(0, 10001) / 10000.0;  // nombre entre 0 et 1
  if (GRANDEUR == 1) return -1.0 + hasard * 16.0;     // température : -1 à 15 °C
  if (GRANDEUR == 2) return 2000.0 + hasard * 500.0;  // pression : 2000 à 2500 hPa (2 à 2,5 bar)
  return 10.0 + hasard * 5.0;                         // humidité : 10 à 15 %
}

const char* nomGrandeur() {
  if (GRANDEUR == 1) return "temperature_c";
  if (GRANDEUR == 2) return "pressure_hpa";
  return "humidity_pct";
}

// ---------------------------------------------------------------- les champs du message
// event_id : UUID version 4 (16 octets au hasard), créé UNE fois par mesure.
void nouvelEventId(char* sortie) {
  uint8_t o[16];
  for (int i = 0; i < 16; i += 4) {
    uint32_t r = esp_random();
    memcpy(o + i, &r, 4);
  }
  o[6] = (o[6] & 0x0F) | 0x40;  // version 4
  o[8] = (o[8] & 0x3F) | 0x80;  // variante RFC 4122
  snprintf(sortie, 37, "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
           o[0], o[1], o[2], o[3], o[4], o[5], o[6], o[7], o[8], o[9], o[10], o[11], o[12], o[13], o[14], o[15]);
}

// timestamp_utc : l'heure actuelle en UTC, ex. 2026-12-07T17:05:03Z
void heureUtc(char* sortie) {
  time_t maintenant = time(nullptr);
  struct tm utc;
  gmtime_r(&maintenant, &utc);
  strftime(sortie, 21, "%Y-%m-%dT%H:%M:%SZ", &utc);
}

// Fabrique le message JSON v1.1 : les 10 champs, seule la grandeur de cette carte est renseignée.
void fabriquerMessage() {
  char eventId[37], horodatage[21], valeur[16];
  nouvelEventId(eventId);
  heureUtc(horodatage);
  snprintf(valeur, sizeof(valeur), "%.2f", valeurEmulee());
  snprintf(message, sizeof(message),
           "{\"event_id\":\"%s\",\"schema_version\":\"1.1\",\"station_id\":\"%s\",\"timestamp_utc\":\"%s\","
           "\"temperature_c\":%s,\"humidity_pct\":%s,\"pressure_hpa\":%s,\"pm25_ugm3\":null,"
           "\"source\":\"synthetic\",\"quality_flag\":\"ok\"}",
           eventId, STATION_ID, horodatage,
           GRANDEUR == 1 ? valeur : "null",
           GRANDEUR == 3 ? valeur : "null",
           GRANDEUR == 2 ? valeur : "null");
}

// ---------------------------------------------------------------- les connexions
void connecterWifi() {
  Serial.print("Wi-Fi : connexion à ");
  Serial.println(WIFI_SSID);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  while (WiFi.status() != WL_CONNECTED) {
    Serial.print(".");
    delay(500);
  }
  Serial.print("\nWi-Fi OK, adresse de la carte : ");
  Serial.println(WiFi.localIP());
}

void synchroniserHeure() {
  configTime(0, 0, "pool.ntp.org", "time.google.com");  // 0, 0 : on veut l'heure UTC
  Serial.print("Heure : attente du serveur NTP");
  while (time(nullptr) < 1700000000) {  // tant que l'horloge n'est pas au moins en novembre 2023
    Serial.print(".");
    delay(500);
  }
  char horodatage[21];
  heureUtc(horodatage);
  Serial.print("\nHeure OK : ");
  Serial.println(horodatage);
}

bool connecterMqtt() {
  char identifiant[40];  // un identifiant différent par carte, sinon le broker déconnecte l'autre
  snprintf(identifiant, sizeof(identifiant), "%s-%s", STATION_ID, nomGrandeur());
  Serial.print("MQTT : connexion à ");
  Serial.print(MQTT_HOST);
  Serial.print(":");
  Serial.println(MQTT_PORT);
  bool ok = (strlen(MQTT_USER) == 0) ? client.connect(identifiant)
                                     : client.connect(identifiant, MQTT_USER, MQTT_PASSWORD);
  if (ok) {
    Serial.println("MQTT OK");
  } else {
    Serial.print("MQTT : échec (erreur ");
    Serial.print(client.lastError());
    Serial.print(", code retour ");
    Serial.print(client.returnCode());
    Serial.println("), nouvel essai dans 3 s");
  }
  return ok;
}

// ---------------------------------------------------------------- programme
void setup() {
  Serial.begin(115200);
  delay(1000);  // laisse le temps au moniteur série de se connecter
  connecterWifi();
  synchroniserHeure();
  client.begin(MQTT_HOST, MQTT_PORT, reseau);
}

void loop() {
  client.loop();  // entretient la connexion MQTT
  if (millis() - dernierEssai < PERIODE_MS) return;
  dernierEssai = millis();

  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("Wi-Fi perdu, reconnexion automatique en cours...");
    return;
  }
  if (!client.connected() && !connecterMqtt()) return;

  // Une nouvelle mesure seulement si la précédente a été confirmée.
  // Sinon on renvoie LE MÊME message (même event_id) : le consommateur reconnaîtra un éventuel doublon.
  if (!enAttente) {
    fabriquerMessage();
    enAttente = true;
  }
  if (client.publish(TOPIC, message, false, 1)) {  // false = pas de message « retenu », 1 = QoS 1
    Serial.print("envoyé : ");
    Serial.println(message);
    enAttente = false;
  } else {
    Serial.print("envoi non confirmé (erreur ");
    Serial.print(client.lastError());
    Serial.println("), nouvel essai dans 3 s avec le même event_id");
  }
}

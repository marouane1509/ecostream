// EcoStream - Phase 01 : émulateur d'une grandeur (station01).
// Le même programme sert aux 3 ESP32 : on change seulement la ligne GRANDEUR.
//   1 = ESP1, température (-1 à 15 °C)
//   2 = ESP2, pression (2 à 2,5 bar = 2000 à 2500 hPa)
//   3 = ESP3, humidité (10 à 15 %)
// Plages données par le professeur ; voir schemas/README.md, sections 2 et 3 (contrat v1.1).
//
// Étape actuelle : la valeur est seulement affichée dans le moniteur série (115200 bauds).
// Étapes suivantes (Wi-Fi, heure, message JSON, MQTT) : ajoutées quand le broker de la phase 1 sera choisi.

#define GRANDEUR 1  // <- mettre 1, 2 ou 3 selon votre ESP32

const unsigned long PERIODE_MS = 3000;  // une mesure toutes les 3 s (le sujet demande 2 à 5 s)

// Tire une valeur au hasard dans la plage normale de la grandeur choisie.
float valeurEmulee() {
  float hasard = random(0, 10001) / 10000.0;  // nombre entre 0 et 1
  if (GRANDEUR == 1) {
    return -1.0 + hasard * 16.0;              // température : -1 à 15 °C
  }
  if (GRANDEUR == 2) {
    return 2000.0 + hasard * 500.0;           // pression : 2000 à 2500 hPa (2 à 2,5 bar)
  }
  return 10.0 + hasard * 5.0;                 // humidité : 10 à 15 %
}

const char* nomGrandeur() {
  if (GRANDEUR == 1) return "temperature_c";
  if (GRANDEUR == 2) return "pressure_hpa";
  return "humidity_pct";
}

void setup() {
  Serial.begin(115200);
}

void loop() {
  Serial.print(nomGrandeur());
  Serial.print(" = ");
  Serial.println(valeurEmulee());
  delay(PERIODE_MS);
}

// EcoStream - Phase 01, test de la carte ESP32.
// Si "Bonjour EcoStream" s'affiche chaque seconde dans le moniteur série (115200 bauds),
// la carte, le câble, le port et le téléversement fonctionnent.

void setup() {
  Serial.begin(115200);  // vitesse de la liaison avec le PC
}

void loop() {
  Serial.println("Bonjour EcoStream");
  delay(1000);           // attendre 1 seconde
}

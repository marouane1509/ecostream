# R2 → Kafka

Sur le réseau de démonstration du 15 décembre 2026, le bootstrap Kafka est `10.26.164.46:9094`. Pour un autre réseau, vérifiez la configuration du listener externe avec l’équipe Kafka.

Le pont produit dans `environment.raw`. La clé Kafka est `station_id`. La valeur est le JSON original de l’émetteur MQTT, conservé octet pour octet. L’en-tête Kafka `ingestion_ts_utc` horodate la réception par le pont. Le champ `timestamp_utc` reste l’heure de la mesure. L’identifiant `event_id` permet au consommateur de dédupliquer les retransmissions.

La configuration testée utilise un ESP3 physique sous `station01`, avec humidité synthétique et une publication nominale toutes les 3 secondes. Le Raspberry Pi simule `station02` toutes les 5 secondes. L’adresse de départ Kafka doit être choisie pour le réseau de déploiement. Elle doit également être annoncée par le listener Kafka externe et accessible depuis le Pi et les consommateurs.

- [Installation et vérification](../mqtt-bridge/README.md)
- [Contrat de données v1.1](../schemas/README.md)
- [Exemple de trame ESP3](schema_v1.1_sample.json)
- [Preuve du test physique](mesures/r2-2026-12-15/verification-esp3.md)
- [Mesures de l’essai de 20 minutes](mesures/r2-2026-12-15/rapport-r2-20min.md)

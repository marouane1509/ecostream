# Interface Edge -> Kafka (EcoStream)

- **Bootstrap server (réseau local) :** `10.209.214.46:9094`
- **Topic d'entrée :** `environment.raw`
- **Clé de partitionnement :** `station_id` (`station01`, `station02`, `station03`)
- **Format :** JSON UTF-8 (`schema_version: "1.1"`)

## Règles de qualité à prévoir côté consommation
- `pm25_ugm3` peut être `null` (capteur absent ou muet) ou présenter des pics aberrants (`> 100 µg/m³`).
- `timestamp_utc` est toujours au format ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`).

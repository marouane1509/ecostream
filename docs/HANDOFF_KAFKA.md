# Interface Edge -> Kafka (EcoStream)

- **Bootstrap server (réseau local) :** `10.26.164.46:9094`
- **Topic d'entrée :** `environment.raw`
- **Clé de partitionnement :** `station_id` (`station01`, `station02`, `station03`)
- **Format :** JSON UTF-8 (`schema_version: "1.1"`, conforme à `schemas/measurement_v1.schema.json` et `streaming/validation.py`)

## Champs obligatoires (10 clés exactes)
`event_id`, `schema_version`, `station_id`, `timestamp_utc`, `temperature_c`, `humidity_pct`, `pressure_hpa`, `pm25_ugm3`, `source` (`"synthetic"` | `"sensor"`), `quality_flag` (`"ok"` | `"missing"` | `"suspect"`).

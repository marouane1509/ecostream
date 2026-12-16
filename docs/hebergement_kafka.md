# Où tourne Kafka : Raspberry Pi ou PC ?

Choix de l'équipe : **Kafka tourne sur un PC**. Le Raspberry Pi garde Mosquitto, le pont MQTT → Kafka
et le simulateur station02. Cette page donne les mesures de mémoire qui appuient ce choix.

## Mesures

### Raspberry Pi (16/12/2026, services en marche)

Relevé par SSH (`docs/mesures/pi-2026-12-16/`) :

| Information | Valeur |
|---|---|
| Modèle (`/proc/device-tree/model`) | Raspberry Pi 4 Model B Rev 1.5 |
| Mémoire totale (`free -h`) | 3,7 Gi (modèle 4 Go) |
| Mémoire utilisée, tout le système | 389 Mi |
| Mémoire disponible | 3,3 Gi |
| Swap | 2,0 Gi, non utilisé |

Mémoire de chaque service du Pi (`ps`, mémoire résidente) :

| Service | Mémoire |
|---|---|
| Pont `bridge.py` | 32,5 Mo |
| Simulateur `simulator.py` | 22,2 Mo |
| Mosquitto | 7,8 Mo |
| **Total** | **62,5 Mo** |

### Kafka sur PC

| Mesure | Mémoire de Kafka | Mémoire du PC | Source |
|---|---|---|---|
| Au repos (07/12) | 572,1 MiB | 7,579 GiB | `docs/mesures/2026-12-07_memoire_pc_repos.txt` |
| Pendant la campagne M9 (16/12) | 696,3 MiB (8,83 %) | 7,698 GiB | `docs/mesures/m9-2026-12-16/` |

Le tas Java de Kafka est fixé à 512 Mo (`KAFKA_HEAP_OPTS` dans `infra/docker-compose.yml`).
La mémoire totale du conteneur est plus grande : 572 à 696 MiB d'après les mesures.

## Ce que montrent les chiffres

- **La mémoire seule ne bloque pas.** Kafka (572 à 696 MiB) tiendrait dans les 3,3 Gi disponibles
  du Pi : environ 20 % de sa mémoire.
- **Les services du Pi sont légers** : 62,5 Mo à eux trois.

## Pourquoi Kafka reste sur le PC

1. **Stockage.** Kafka écrit en continu ses journaux sur disque et les garde 7 jours
   (`KAFKA_LOG_RETENTION_HOURS: 168`). Sur le Pi, ce disque est une carte microSD : plus lente
   et qui s'use avec les écritures.
2. **Séparation des rôles.** Le Pi est la passerelle terrain. Si Kafka était dessus, une panne du Pi
   arrêterait à la fois le broker MQTT et le journal Kafka. Avec Kafka sur le PC, le pont du Pi garde
   les messages en attente quand Kafka est injoignable, pour les renvoyer ensuite
   (le 16/12 à 17:48, 62 messages en attente sur le Pi ; reprise couverte par les tests
   unitaires du pont, voir `mqtt-bridge/README.md`). Ce tampon est en mémoire : un arrêt brutal du Pi le perd.
3. **Proximité des consommateurs.** Le consommateur, le sink, PostgreSQL, Grafana et Airflow tournent
   sur le PC : ils lisent Kafka sans passer par le réseau Wi-Fi.
4. **Marge sur le PC.** Kafka y prend moins de 10 % de la mémoire.

## Limites

- La mémoire de Kafka n'a pas été mesurée sur le Pi lui-même : Kafka n'y a jamais tourné.
- Les mesures du Pi ont été prises pendant que le pont ne joignait pas Kafka (réseau de démonstration
  absent) : sa file d'attente grandit avec le temps et sa mémoire aussi.

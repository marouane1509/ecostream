# Démo de rejeu Kafka (M3) – fiche soutenance

**Idée à faire passer :** Kafka garde les messages après leur lecture (7 jours ici). Un consommateur peut donc les **relire** pour retraiter l'historique : correction d'un bug, nouveau modèle d'IA, base de données reconstruite.

## Préparation (avant la soutenance)

```bash
docker compose --env-file .env -f infra/docker-compose.yml up -d
bash infra/create_topics.sh
python infra/produce_example.py --count 20 --interval 0.5     # de l'historique à relire
```

## Démo 1 – Console : relire depuis le début (30 s)

```bash
docker exec ecostream-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic environment.raw --from-beginning --max-messages 5
```

**À dire :** « Ces messages ont déjà été lus, et pourtant Kafka me les redonne : il ne les efface pas quand on les lit. »

## Démo 2 – Nouveau groupe Python, avec un bilan (1 min)

```bash
python infra/replay.py --quiet
python infra/replay.py --from 2026-12-07T13:00:00Z --quiet    # seulement depuis une heure donnée
```

**À dire :** « Un nouveau groupe de consommateurs commence au début. Le bilan compte les messages par station et les doublons d'`event_id`. » Ces doublons sont normaux avec MQTT QoS 1, et c'est l'aval qui les ignore.

## Démo 3 – Remettre à zéro le consommateur de Marouane (2 min, la plus convaincante)

1. **Arrêter** le consommateur de R4 (Ctrl+C). Kafka refuse la remise à zéro si un consommateur du groupe est actif.
2. Lister les groupes et simuler la remise à zéro :
   ```bash
   bash infra/reset_offsets.sh                                   # liste les groupes
   bash infra/reset_offsets.sh <groupe_R4> environment.raw       # simulation
   ```
3. Appliquer :
   ```bash
   bash infra/reset_offsets.sh <groupe_R4> environment.raw --execute
   ```
4. **Relancer** le consommateur de R4 : il retraite tout l'historique.
5. Montrer que la base et `environment.clean` **n'ont pas de doublons** : l'aval est idempotent grâce à `event_id`.

**À dire :** « Rejouer, c'est retraiter des messages déjà traités. Ça n'est sûr que si chaque étape ignore ce qu'elle a déjà vu, d'où l'`event_id` unique dans le contrat. »

## Points à vérifier avec l'équipe avant la soutenance

- [ ] Nom exact du `group.id` du consommateur de Marouane (R4).
- [ ] Le consommateur de R4 ignore bien les `event_id` déjà vus (sinon la démo 3 crée des doublons).
- [ ] La table de Kenza (R6) a une contrainte d'unicité sur `event_id` (par exemple `ON CONFLICT DO NOTHING`).

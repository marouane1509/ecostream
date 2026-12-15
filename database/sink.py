import json
import os

import psycopg
from confluent_kafka import Consumer, KafkaException
from dotenv import load_dotenv
from psycopg.types.json import Jsonb


def insert_measurement(conn, event):
    """Insère une mesure et indique si une ligne a été ajoutée."""
    with conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO measurements (
                event_id, station_id, timestamp_utc, ingestion_ts_utc,
                processed_ts_utc, temperature_c, humidity_pct,
                pressure_hpa, pm25_ugm3, source, quality_flag,
                suspect_fields
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (
                event["event_id"],
                event["station_id"],
                event["timestamp_utc"],
                event.get("ingestion_ts_utc"),
                event["processed_ts_utc"],
                event.get("temperature_c"),
                event.get("humidity_pct"),
                event.get("pressure_hpa"),
                event.get("pm25_ugm3"),
                event["source"],
                event["quality_flag"],
                event.get("suspect_fields") or [],
            ),
        )
        return cursor.rowcount == 1


def insert_window_stats(conn, event, window):
    with conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO window_stats (
                station_id,
                window_end_utc,
                window_size_seconds,
                stats
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (
                station_id,
                window_end_utc,
                window_size_seconds
            )
            DO UPDATE SET stats = EXCLUDED.stats
            """,
            (
                event["station_id"],
                event["timestamp_utc"],
                window["duration_s"],
                Jsonb(window),
            ),
        )


def insert_alert(conn, alert):
    """Insère une alerte en évitant les doublons."""
    with conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO alerts (
                alert_id,
                station_id,
                timestamp_utc,
                details
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (alert_id) DO NOTHING
            """,
            (
                alert["alert_id"],
                alert["station_id"],
                alert["timestamp_utc"],
                Jsonb(alert),
            ),
        )
        return cursor.rowcount == 1


def insert_reject(conn, reject):
    """Insère un message rejeté par R4 en évitant les doublons (reject_id = topic:partition:offset)."""
    with conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO rejects (
                reject_id,
                code,
                station_id,
                rejected_ts_utc
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (reject_id) DO NOTHING
            """,
            (
                reject["reject_id"],
                reject["code"],
                reject["station_id"],
                reject["rejected_ts_utc"],
            ),
        )
        return cursor.rowcount == 1


def main():
    load_dotenv()

    topic_clean = os.getenv(
        "KAFKA_TOPIC_CLEAN", "environment.clean"
    )
    topic_alerts = os.getenv(
        "KAFKA_TOPIC_ALERTS", "environment.alerts"
    )
    topic_rejects = os.getenv(
        "KAFKA_TOPIC_REJECTS", "environment.rejects"
    )

    consumer = Consumer({
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP", "localhost:9092"
        ),
        "group.id": "ecostream-storage",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    consumer.subscribe([topic_clean, topic_alerts, topic_rejects])

    try:
        with psycopg.connect(
            host=os.getenv("POSTGRES_HOST"),
            port=os.getenv("POSTGRES_PORT"),
            dbname=os.getenv("POSTGRES_DB"),
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD"),
        ) as conn:
            print("Connexion PostgreSQL réussie")
            print("En écoute :", topic_clean, topic_alerts, topic_rejects)

            while True:
                msg = consumer.poll(1.0)

                if msg is None:
                    continue

                if msg.error():
                    raise KafkaException(msg.error())

                try:
                    event = json.loads(msg.value().decode("utf-8"))

                    if msg.topic() == topic_clean:
                        inserted = insert_measurement(conn, event)

                        if inserted:
                            insert_window_stats(
                                conn, event, event["window_1min"]
                            )
                            insert_window_stats(
                                conn, event, event["window_5min"]
                            )

                        identifier = event["event_id"]
                        category = "Mesure"

                    elif msg.topic() == topic_alerts:
                        inserted = insert_alert(conn, event)
                        identifier = event["alert_id"]
                        category = "Alerte"

                    elif msg.topic() == topic_rejects:
                        inserted = insert_reject(conn, event)
                        identifier = event["reject_id"]
                        category = "Rejet"

                    else:
                        raise ValueError(
                            f"Topic inattendu : {msg.topic()}"
                        )

                except (
                    UnicodeDecodeError,
                    json.JSONDecodeError,
                    KeyError,
                    TypeError,
                    ValueError,
                    psycopg.DataError,
                    psycopg.IntegrityError,
                ) as exc:
                    conn.rollback()
                    print(
                        f"Message invalide ignoré "
                        f"({msg.topic()}, offset {msg.offset()}) : {exc}"
                    )
                    inserted = None

                else:
                    # La mesure et ses fenêtres sont validées ensemble.
                    conn.commit()

                # Confirmer aussi un message invalide évite de le relire
                # indéfiniment au prochain démarrage.
                offsets = consumer.commit(
                    message=msg,
                    asynchronous=False,
                )

                for offset in offsets or []:
                    if offset.error:
                        raise KafkaException(offset.error)

                if inserted is True:
                    print(category, "insérée :", identifier)
                elif inserted is False:
                    print("Doublon ignoré :", identifier)

    except KeyboardInterrupt:
        print("Arrêt du consommateur")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()

from datetime import datetime, timezone
from getpass import getpass
from uuid import uuid4

import psycopg

from database.sink import insert_measurement


with psycopg.connect(
    host="localhost",
    port=5433,
    dbname=input("Nom de la base : "),
    user=input("Utilisateur PostgreSQL : "),
    password=getpass("Mot de passe PostgreSQL : "),
) as conn:
    now = datetime.now(timezone.utc)

    # Une seule mesure, avec un identifiant unique généré une seule fois.
    event = {
        "event_id": uuid4(),
        "station_id": "station_test",
        "timestamp_utc": now,
        "processed_ts_utc": now,
        "temperature_c": 22.5,
        "source": "synthetic",
        "quality_flag": "ok",
    }

    print("Première insertion :", insert_measurement(conn, event))
    print("Rejeu de la mesure :", insert_measurement(conn, event))

    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT COUNT(*) FROM measurements WHERE event_id = %s",
            (event["event_id"],),
        )
        print("Nombre de lignes pour cet événement :", cursor.fetchone()[0])

    conn.rollback()
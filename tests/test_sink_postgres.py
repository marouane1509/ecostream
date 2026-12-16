"""Test d'intégration du sink PostgreSQL (M7) : une mesure rejouée n'est stockée qu'une fois.

Ignoré automatiquement si PostgreSQL n'est pas joignable. Lit la connexion dans `.env`
(POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD).
Rien n'est gardé dans la base : la transaction est annulée à la fin.

Lancer :  python -m pytest -m integration -v
"""
import os
from datetime import datetime, timezone
from uuid import uuid4

import pytest

pytestmark = pytest.mark.integration
psycopg = pytest.importorskip("psycopg")
dotenv = pytest.importorskip("dotenv")

from database.sink import insert_measurement  # noqa: E402

dotenv.load_dotenv()


@pytest.fixture
def conn():
    try:
        connexion = psycopg.connect(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=os.getenv("POSTGRES_PORT", "5433"),
            dbname=os.getenv("POSTGRES_DB"),
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD"),
            connect_timeout=3,
        )
    except psycopg.OperationalError as erreur:
        pytest.skip("PostgreSQL non joignable : %s" % erreur)
    try:
        yield connexion
    finally:
        connexion.rollback()
        connexion.close()


def test_mesure_rejouee_stockee_une_seule_fois(conn):
    maintenant = datetime.now(timezone.utc)
    mesure = {
        "event_id": uuid4(),
        "station_id": "station_test",
        "timestamp_utc": maintenant,
        "processed_ts_utc": maintenant,
        "temperature_c": 22.5,
        "source": "synthetic",
        "quality_flag": "ok",
    }

    assert insert_measurement(conn, mesure) is True
    assert insert_measurement(conn, mesure) is False

    with conn.cursor() as curseur:
        curseur.execute("SELECT COUNT(*) FROM measurements WHERE event_id = %s", (mesure["event_id"],))
        assert curseur.fetchone()[0] == 1

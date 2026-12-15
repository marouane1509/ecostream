import json
import pendulum

from pathlib import Path
from datetime import date, timedelta

from airflow.sdk import dag, task, get_current_context
from airflow.exceptions import AirflowSkipException
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.providers.postgres.hooks.postgres import PostgresHook


CONN_ID = "ecostream_postgres"


def get_hook():
    return PostgresHook(postgres_conn_id=CONN_ID)


def get_period():

    context = get_current_context()
    conf = context["dag_run"].conf or {}

    if conf.get("report_date"):
        day = date.fromisoformat(conf["report_date"])

    else:
        start = context.get("data_interval_start")

        if start is None:
            raise ValueError(
                "Preciser report_date pour ce lancement."
            )

        day = start.date()

    start = pendulum.datetime(
        day.year, day.month, day.day, tz="UTC"
    )

    end = start.add(days=1)

    return day, start, end


@dag(
    dag_id="ecostream_daily",
    description="Traitement quotidien des donnees EcoStream",

    start_date=pendulum.datetime(
        2026, 12, 1, tz="UTC"
    ),

    schedule=CronDataIntervalTimetable(
        "0 0 * * *",
        timezone="UTC"
    ),

    catchup=False,
    max_active_runs=1,

    default_args={
        "owner": "Kenza",
        "retries": 2,
        "retry_delay": timedelta(minutes=1)
    },

    tags=["EcoStream", "R6", "Daily"]
)
def ecostream_daily():

    # ==========================================
    # TACHE 1 : CONTROLE DE LA QUALITE
    # ==========================================

    @task
    def controle_qualite():

        day, start, end = get_period()
        hook = get_hook()

        result = hook.get_first(
            """
            SELECT
                COUNT(*),
                EXTRACT(EPOCH FROM (
                    LEAST(%s::timestamptz, NOW())
                    - MAX(timestamp_utc)
                ))
            FROM measurements
            WHERE timestamp_utc >= %s
              AND timestamp_utc < %s;
            """,
            parameters=(end, start, end)
        )

        total, freshness = result

        conf = get_current_context()["dag_run"].conf or {}

        expected = conf.get("expected_counts", {})
        missing_rate = None

        if expected:

            counts = dict(hook.get_records(
                """
                SELECT station_id, COUNT(*)
                FROM measurements
                WHERE timestamp_utc >= %s
                  AND timestamp_utc < %s
                GROUP BY station_id;
                """,
                parameters=(start, end)
            ))

            expected_total = sum(expected.values())

            if expected_total > 0:

                missing = sum(
                    max(n - counts.get(station, 0), 0)
                    for station, n in expected.items()
                )

                missing_rate = 100 * missing / expected_total

        # Rejets et doublons du jour, publiés par le consommateur R4
        # dans environment.rejects et enregistrés par le sink (table rejects).
        duplicate_count, rejected_count = hook.get_first(
            """
            SELECT
                COUNT(*) FILTER (WHERE code = 'doublon'),
                COUNT(*) FILTER (WHERE code <> 'doublon')
            FROM rejects
            WHERE rejected_ts_utc >= %s
              AND rejected_ts_utc < %s;
            """,
            parameters=(start, end)
        )

        hook.run(
            """
            INSERT INTO daily_quality_report (
                report_date,
                missing_rate_pct,
                duplicate_count,
                rejected_count,
                freshness_seconds
            )
            VALUES (%s, %s, %s, %s, %s)

            ON CONFLICT (report_date)
            DO UPDATE SET
                missing_rate_pct = COALESCE(
                    EXCLUDED.missing_rate_pct,
                    daily_quality_report.missing_rate_pct
                ),
                duplicate_count =
                    EXCLUDED.duplicate_count,
                rejected_count =
                    EXCLUDED.rejected_count,
                freshness_seconds =
                    EXCLUDED.freshness_seconds;
            """,
            parameters=(
                day,
                missing_rate,
                duplicate_count,
                rejected_count,
                max(float(freshness), 0)
                if freshness is not None else None
            )
        )

        print(f"Date traitee : {day}")
        print(f"Nombre de mesures : {total}")
        print(f"Taux de donnees manquantes : {missing_rate}")
        print(f"Doublons : {duplicate_count}, rejets : {rejected_count}")
        print(f"Fraicheur : {freshness} secondes")


    # ==========================================
    # TACHE 2 : AGREGATION PAR STATION
    # ==========================================

    @task
    def agregation_stations():

        day, start, end = get_period()
        hook = get_hook()

        conn = hook.get_conn()

        try:

            with conn.cursor() as cursor:

                cursor.execute(
                    """
                    DELETE FROM daily_station_stats
                    WHERE report_date = %s;
                    """,
                    (day,)
                )

                cursor.execute(
                    """
                    INSERT INTO daily_station_stats (
                        station_id,
                        report_date,
                        measurement_count,

                        avg_temperature_c,
                        min_temperature_c,
                        max_temperature_c,

                        avg_humidity_pct,
                        min_humidity_pct,
                        max_humidity_pct,

                        avg_pressure_hpa,
                        min_pressure_hpa,
                        max_pressure_hpa,

                        avg_pm25_ugm3,
                        min_pm25_ugm3,
                        max_pm25_ugm3
                    )

                    SELECT
                        station_id,
                        %s::date,
                        COUNT(*),

                        AVG(temperature_c),
                        MIN(temperature_c),
                        MAX(temperature_c),

                        AVG(humidity_pct),
                        MIN(humidity_pct),
                        MAX(humidity_pct),

                        AVG(pressure_hpa),
                        MIN(pressure_hpa),
                        MAX(pressure_hpa),

                        AVG(pm25_ugm3),
                        MIN(pm25_ugm3),
                        MAX(pm25_ugm3)

                    FROM measurements

                    WHERE timestamp_utc >= %s
                      AND timestamp_utc < %s

                    GROUP BY station_id;
                    """,
                    (day, start, end)
                )

            conn.commit()

        except Exception:

            conn.rollback()
            raise

        finally:

            conn.close()

        print(f"Agregation terminee pour le {day}")


    # ==========================================
    # TACHE 3 : EVALUATION DU MODELE IA
    # ==========================================

    @task
    def evaluation_modele():

        # Integration du script de Mathilde apres fusion R5

        raise AirflowSkipException(
            "Modele IA R5 non disponible dans la branche actuelle."
        )


    # ==========================================
    # TACHE 4 : GENERATION DU RAPPORT
    # ==========================================

    @task(trigger_rule="none_failed")
    def generation_rapport():

        day, _, _ = get_period()
        hook = get_hook()

        stations = hook.get_records(
            """
            SELECT row_to_json(s)
            FROM daily_station_stats s
            WHERE report_date = %s
            ORDER BY station_id;
            """,
            parameters=(day,)
        )

        quality = hook.get_first(
            """
            SELECT row_to_json(q)
            FROM daily_quality_report q
            WHERE report_date = %s;
            """,
            parameters=(day,)
        )

        report = {
            "project": "EcoStream",
            "report_date": str(day),

            "stations": [
                row[0] for row in stations
            ],

            "quality": quality[0] if quality else None,

            "model_evaluation":
                "Non disponible - R5 en attente"
        }

        folder = Path("/opt/airflow/reports")
        folder.mkdir(parents=True, exist_ok=True)

        path = folder / f"rapport_{day}.json"

        path.write_text(
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
                default=str
            ),
            encoding="utf-8"
        )

        print(f"Rapport genere : {path}")


    # ==========================================
    # DEPENDANCES ENTRE LES TACHES
    # ==========================================

    controle_qualite() >> agregation_stations() \
        >> evaluation_modele() >> generation_rapport()


ecostream_daily()
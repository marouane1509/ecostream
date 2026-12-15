import json
import os
import sys
import tempfile
import pendulum

from pathlib import Path
from datetime import date, timedelta

from airflow.sdk import dag, task, get_current_context
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.providers.postgres.hooks.postgres import PostgresHook


CONN_ID = "ecostream_postgres"

# Dépôt EcoStream monté en lecture seule dans le conteneur Airflow (voir airflow/docker-compose.yml) :
# donne accès à ml/ (évaluation de R5) et au jeu synthétique étiqueté de datasets/.
ECOSTREAM_ROOT = Path(os.environ.get("ECOSTREAM_ROOT", "/opt/ecostream"))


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

        # Cadence imposée pour un lancement (conf {"cadence_s": 5}) ; sinon elle est mesurée.
        conf = get_current_context()["dag_run"].conf or {}
        cadence = float(conf["cadence_s"]) if conf.get("cadence_s") else None

        # Taux de données manquantes, calculé sans réglage manuel.
        # Pour chaque station et chaque grandeur qu'elle a envoyée ce jour-là :
        #   cadence  = écart médian entre deux valeurs successives (l'énoncé permet 2 à 5 s,
        #              chaque station a donc la sienne ; la médiane ignore les coupures) ;
        #   attendues = durée entre sa première et sa dernière valeur / cadence + 1 ;
        #   reçues    = valeurs non nulles.
        # (station01 = 3 ESP32 qui envoient chacun une grandeur : on compte donc par grandeur.)
        missing, expected = hook.get_first(
            """
            WITH valeurs AS (
                SELECT m.station_id, v.grandeur, m.timestamp_utc
                FROM measurements m
                CROSS JOIN LATERAL (VALUES
                    ('temperature_c', m.temperature_c),
                    ('humidity_pct',  m.humidity_pct),
                    ('pressure_hpa',  m.pressure_hpa),
                    ('pm25_ugm3',     m.pm25_ugm3)
                ) AS v(grandeur, valeur)
                WHERE m.timestamp_utc >= %s
                  AND m.timestamp_utc < %s
                  AND v.valeur IS NOT NULL
            ),
            ecarts AS (
                SELECT
                    station_id,
                    grandeur,
                    timestamp_utc,
                    EXTRACT(EPOCH FROM timestamp_utc - LAG(timestamp_utc) OVER (
                        PARTITION BY station_id, grandeur ORDER BY timestamp_utc
                    ))::double precision AS ecart_s
                FROM valeurs
            ),
            par_grandeur AS (
                SELECT
                    COUNT(*) AS recues,
                    EXTRACT(EPOCH FROM MAX(timestamp_utc) - MIN(timestamp_utc)) AS duree_s,
                    COALESCE(
                        %s::double precision,
                        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ecart_s)
                            FILTER (WHERE ecart_s > 0)
                    ) AS cadence_s
                FROM ecarts
                GROUP BY station_id, grandeur
            ),
            attendu AS (
                SELECT
                    recues,
                    CASE WHEN cadence_s > 0 THEN ROUND(duree_s / cadence_s::numeric) + 1
                         ELSE recues END AS attendues
                FROM par_grandeur
            )
            SELECT
                COALESCE(SUM(GREATEST(attendues - recues, 0)), 0),
                COALESCE(SUM(attendues), 0)
            FROM attendu;
            """,
            parameters=(start, end, cadence)
        )

        missing_rate = (
            100 * float(missing) / float(expected)
            if expected else None
        )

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

        # 1) Qualité du modèle : l'évaluation de R5 (ml/evaluate.py) est rejouée
        #    sur le jeu synthétique étiqueté (précision, rappel, F1 sur la partition test).
        # 2) Activité du jour : nombre d'alertes publiées par détecteur.

        day, start, end = get_period()
        hook = get_hook()

        if not (ECOSTREAM_ROOT / "ml" / "evaluate.py").is_file():
            raise FileNotFoundError(
                f"ml/evaluate.py introuvable dans {ECOSTREAM_ROOT} : "
                "vérifier le volume du dépôt dans airflow/docker-compose.yml"
            )

        # Ajouté en fin de chemin : le dossier airflow/ du dépôt ne doit pas masquer le paquet Airflow.
        if str(ECOSTREAM_ROOT) not in sys.path:
            sys.path.append(str(ECOSTREAM_ROOT))

        from ml import evaluate

        with tempfile.TemporaryDirectory() as dossier:
            comparaison = evaluate.run(
                ECOSTREAM_ROOT / "datasets" / "measurements_labeled.csv",
                ECOSTREAM_ROOT / "datasets" / "ground_truth.csv",
                Path(dossier) / "resultats",
                figures=False,
            )

        lignes = [r for r in comparaison if r["partition"] == "test"]

        alertes = dict(hook.get_records(
            """
            SELECT details->>'detector', COUNT(*)
            FROM alerts
            WHERE timestamp_utc >= %s
              AND timestamp_utc < %s
            GROUP BY 1;
            """,
            parameters=(start, end)
        ))

        conn = hook.get_conn()

        try:

            with conn.cursor() as cursor:

                # Relancer le DAG pour le même jour remplace ses lignes (idempotence).
                cursor.execute(
                    """
                    DELETE FROM daily_model_evaluation
                    WHERE report_date = %s;
                    """,
                    (day,)
                )

                for r in lignes:
                    cursor.execute(
                        """
                        INSERT INTO daily_model_evaluation (
                            report_date, detector, unit,
                            precision, recall, f1,
                            tp, fp, fn,
                            alerts_count
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                        """,
                        (
                            day, r["detector"], r["unit"],
                            r["precision"], r["recall"], r["f1"],
                            r["tp"], r["fp"], r["fn"],
                            alertes.get(r["detector"], 0),
                        )
                    )

            conn.commit()

        except Exception:
            conn.rollback()
            raise

        finally:
            conn.close()

        for r in lignes:
            print(
                f"{r['detector']} ({r['unit']}) : "
                f"precision={r['precision']}, rappel={r['recall']}, "
                f"F1={r['f1']}, alertes du jour={alertes.get(r['detector'], 0)}"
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

        evaluation = hook.get_records(
            """
            SELECT row_to_json(e)
            FROM daily_model_evaluation e
            WHERE report_date = %s
            ORDER BY detector, unit;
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

            "model_evaluation": [
                row[0] for row in evaluation
            ]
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
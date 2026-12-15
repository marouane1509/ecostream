CREATE TABLE IF NOT EXISTS measurements (
    event_id         UUID PRIMARY KEY,
    station_id       TEXT NOT NULL,
    timestamp_utc    TIMESTAMPTZ NOT NULL,
    ingestion_ts_utc TIMESTAMPTZ,
    processed_ts_utc TIMESTAMPTZ NOT NULL,
    temperature_c    DOUBLE PRECISION,
    humidity_pct     DOUBLE PRECISION,
    pressure_hpa     DOUBLE PRECISION,
    pm25_ugm3        DOUBLE PRECISION,
    source           TEXT NOT NULL,
    quality_flag     TEXT NOT NULL,
    suspect_fields   TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    inserted_at_utc  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_measurements_station_timestamp
    ON measurements (station_id, timestamp_utc);   


CREATE TABLE IF NOT EXISTS window_stats (
    station_id          TEXT        NOT NULL,
    window_end_utc      TIMESTAMPTZ NOT NULL,
    window_size_seconds INTEGER     NOT NULL CHECK (window_size_seconds IN (60, 300)),
    stats               JSONB       NOT NULL,

    PRIMARY KEY (station_id, window_end_utc, window_size_seconds)
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id      TEXT        PRIMARY KEY,
    station_id    TEXT        NOT NULL,
    timestamp_utc TIMESTAMPTZ NOT NULL,
    details       JSONB       NOT NULL DEFAULT '{}'::jsonb
);

-- Agrégats quotidiens par station
CREATE TABLE IF NOT EXISTS daily_station_stats (
    station_id          TEXT             NOT NULL,
    report_date         DATE             NOT NULL,
    measurement_count   BIGINT           NOT NULL CHECK (measurement_count >= 0),

    avg_temperature_c   DOUBLE PRECISION,
    min_temperature_c   DOUBLE PRECISION,
    max_temperature_c   DOUBLE PRECISION,

    avg_humidity_pct    DOUBLE PRECISION,
    min_humidity_pct    DOUBLE PRECISION,
    max_humidity_pct    DOUBLE PRECISION,

    avg_pressure_hpa    DOUBLE PRECISION,
    min_pressure_hpa    DOUBLE PRECISION,
    max_pressure_hpa    DOUBLE PRECISION,

    avg_pm25_ugm3       DOUBLE PRECISION,
    min_pm25_ugm3       DOUBLE PRECISION,
    max_pm25_ugm3       DOUBLE PRECISION,

    PRIMARY KEY (station_id, report_date)
);

-- Bilan qualité quotidien
CREATE TABLE IF NOT EXISTS daily_quality_report (
    report_date        DATE PRIMARY KEY,
    missing_rate_pct   DOUBLE PRECISION CHECK (missing_rate_pct BETWEEN 0 AND 100),
    duplicate_count    BIGINT CHECK (duplicate_count >= 0),
    rejected_count     BIGINT CHECK (rejected_count >= 0),
    freshness_seconds  DOUBLE PRECISION CHECK (freshness_seconds >= 0)
);

                                                                

-- Messages rejetés par le consommateur R4 (topic environment.rejects) :
-- sert à compter les rejets et les doublons du bilan qualité quotidien
CREATE TABLE IF NOT EXISTS rejects (
    reject_id        TEXT        PRIMARY KEY,
    code             TEXT        NOT NULL,
    station_id       TEXT,
    rejected_ts_utc  TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_rejects_rejected_ts
    ON rejects (rejected_ts_utc);

-- Évaluation quotidienne du modèle (DAG Airflow, tâche evaluation_modele) :
-- métriques de R5 rejouées sur le jeu étiqueté (partition test) + alertes du jour
CREATE TABLE IF NOT EXISTS daily_model_evaluation (
    report_date   DATE             NOT NULL,
    detector      TEXT             NOT NULL,
    unit          TEXT             NOT NULL,
    precision     DOUBLE PRECISION,
    recall        DOUBLE PRECISION,
    f1            DOUBLE PRECISION,
    tp            BIGINT,
    fp            BIGINT,
    fn            BIGINT,
    alerts_count  BIGINT           NOT NULL DEFAULT 0 CHECK (alerts_count >= 0),

    PRIMARY KEY (report_date, detector, unit)
);

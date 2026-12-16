-- EcoStream — mesures de la campagne M9 (débit, latence, pertes, doublons, reprise après coupure).
-- À lancer sur la base PostgreSQL après la campagne. Modifier seulement les 2 lignes \set ci-dessous :
-- heure de début et de fin de la campagne (heure de Paris = +01).
\set debut '2026-12-16 16:25:02+01'
\set fin   '2026-12-16 16:45:15+01'

\echo '=== 1. Débit : mesures reçues par station (et par seconde)'
SELECT station_id,
       COUNT(*) AS mesures,
       ROUND((COUNT(*) / EXTRACT(EPOCH FROM (:'fin'::timestamptz - :'debut'::timestamptz)))::numeric, 3)
           AS mesures_par_seconde
FROM measurements
WHERE timestamp_utc >= :'debut' AND timestamp_utc < :'fin'
GROUP BY ROLLUP (station_id)
ORDER BY station_id NULLS LAST;

\echo '=== 2. Latence acquisition -> base lue par le dashboard (secondes) : médiane, p95, max'
\echo '    (timestamp_utc de la station -> inserted_at_utc ; Grafana relit la base toutes les 5 s)'
SELECT station_id,
       ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY lat)::numeric, 3)  AS mediane_s,
       ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY lat)::numeric, 3) AS p95_s,
       ROUND(MAX(lat)::numeric, 3)                                          AS max_s
FROM (
    SELECT station_id, EXTRACT(EPOCH FROM inserted_at_utc - timestamp_utc)::double precision AS lat
    FROM measurements
    WHERE timestamp_utc >= :'debut' AND timestamp_utc < :'fin'
) l
GROUP BY ROLLUP (station_id)
ORDER BY station_id NULLS LAST;

\echo '=== 3. Pertes apparentes : valeurs attendues vs reçues (cadence mesurée, même calcul que le DAG)'
WITH valeurs AS (
    SELECT m.station_id, v.grandeur, m.timestamp_utc
    FROM measurements m
    CROSS JOIN LATERAL (VALUES ('temperature_c', m.temperature_c), ('humidity_pct', m.humidity_pct),
                               ('pressure_hpa', m.pressure_hpa), ('pm25_ugm3', m.pm25_ugm3)) AS v(grandeur, valeur)
    WHERE m.timestamp_utc >= :'debut' AND m.timestamp_utc < :'fin' AND v.valeur IS NOT NULL
),
ecarts AS (
    SELECT station_id, grandeur, timestamp_utc,
           EXTRACT(EPOCH FROM timestamp_utc - LAG(timestamp_utc) OVER (
               PARTITION BY station_id, grandeur ORDER BY timestamp_utc))::double precision AS ecart_s
    FROM valeurs
),
par_grandeur AS (
    SELECT station_id, grandeur, COUNT(*) AS recues,
           EXTRACT(EPOCH FROM MAX(timestamp_utc) - MIN(timestamp_utc)) AS duree_s,
           PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ecart_s) FILTER (WHERE ecart_s > 0) AS cadence_s
    FROM ecarts
    GROUP BY station_id, grandeur
)
SELECT station_id, grandeur, cadence_s, recues,
       CASE WHEN cadence_s > 0 THEN ROUND(duree_s / cadence_s::numeric) + 1 ELSE recues END AS attendues,
       CASE WHEN cadence_s > 0 THEN GREATEST(ROUND(duree_s / cadence_s::numeric) + 1 - recues, 0) ELSE 0 END
           AS manquantes
FROM par_grandeur
ORDER BY station_id, grandeur;

\echo '=== 4. Doublons et rejets publiés par le consommateur pendant la campagne'
SELECT code, COUNT(*) AS nombre
FROM rejects
WHERE rejected_ts_utc >= :'debut' AND rejected_ts_utc < :'fin'
GROUP BY ROLLUP (code)
ORDER BY code NULLS LAST;

\echo '=== 5. Coupures : trous de plus de 2 cadences, par station et par grandeur (reprise et durée sans données)'
WITH valeurs AS (
    SELECT m.station_id, v.grandeur, m.timestamp_utc
    FROM measurements m
    CROSS JOIN LATERAL (VALUES ('temperature_c', m.temperature_c), ('humidity_pct', m.humidity_pct),
                               ('pressure_hpa', m.pressure_hpa), ('pm25_ugm3', m.pm25_ugm3)) AS v(grandeur, valeur)
    WHERE m.timestamp_utc >= :'debut' AND m.timestamp_utc < :'fin' AND v.valeur IS NOT NULL
),
t AS (
    SELECT station_id, grandeur, timestamp_utc,
           LAG(timestamp_utc) OVER (PARTITION BY station_id, grandeur ORDER BY timestamp_utc) AS precedent
    FROM valeurs
),
c AS (
    SELECT station_id, grandeur,
           PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM timestamp_utc - precedent)) AS cadence_s
    FROM t WHERE precedent IS NOT NULL GROUP BY station_id, grandeur
)
SELECT t.station_id, t.grandeur, t.precedent AS derniere_mesure_avant, t.timestamp_utc AS reprise,
       EXTRACT(EPOCH FROM t.timestamp_utc - t.precedent) AS trou_s
FROM t JOIN c USING (station_id, grandeur)
WHERE EXTRACT(EPOCH FROM t.timestamp_utc - t.precedent) > 2 * c.cadence_s
ORDER BY t.timestamp_utc, t.station_id, t.grandeur;

\echo '=== 6. Alertes émises pendant la campagne'
SELECT COUNT(*) AS alertes FROM alerts WHERE timestamp_utc >= :'debut' AND timestamp_utc < :'fin';

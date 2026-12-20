-- Fact table: clean lap-level telemetry with stint lap index and pace delta vs driver session best
WITH base AS (
    SELECT * FROM {{ ref('stg_f1_telemetry') }}
),
driver_best AS (
    SELECT
        session_id,
        driver_code,
        MIN(lap_time_s) AS session_best_lap_s
    FROM base
    GROUP BY 1, 2
)
SELECT
    b.event_id,
    b.session_id,
    b.event_ts,
    b.driver_code,
    b.lap_number,
    b.stint_number,
    b.tire_compound,
    b.speed_kmh,
    b.lap_time_s,
    b.tire_wear,
    ROUND(b.lap_time_s - d.session_best_lap_s, 3) AS delta_to_driver_best_s
FROM base b
JOIN driver_best d
  ON b.session_id = d.session_id
 AND b.driver_code = d.driver_code

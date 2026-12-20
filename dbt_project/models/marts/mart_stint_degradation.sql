-- Gold analytical mart: stint-level tire degradation & pace drop per driver/session
SELECT
    session_id,
    driver_code,
    stint_number,
    tire_compound,
    COUNT(*) AS laps_in_stint,
    ROUND(AVG(lap_time_s), 3) AS avg_lap_time_s,
    ROUND(MIN(lap_time_s), 3) AS best_lap_time_s,
    ROUND(MAX(tire_wear), 3) AS peak_tire_wear,
    ROUND(MAX(lap_time_s) - MIN(lap_time_s), 3) AS stint_pace_drop_s
FROM {{ ref('stg_f1_telemetry') }}
GROUP BY 1, 2, 3, 4

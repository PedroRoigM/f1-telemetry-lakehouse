-- Staging model: read Silver Parquet directly from MinIO/S3 and deduplicate idempotently
WITH raw_silver AS (
    SELECT *
    FROM read_parquet('s3://f1-lakehouse-warehouse/silver/f1_lap_telemetry.parquet')
),
ranked AS (
    SELECT
        event_id,
        session_id,
        CAST(event_ts AS TIMESTAMP) AS event_ts,
        UPPER(driver_code) AS driver_code,
        CAST(lap_number AS INT) AS lap_number,
        CAST(stint_number AS INT) AS stint_number,
        CAST(speed_kmh AS DOUBLE) AS speed_kmh,
        CAST(lap_time_s AS DOUBLE) AS lap_time_s,
        UPPER(tire_compound) AS tire_compound,
        CAST(tire_wear AS DOUBLE) AS tire_wear,
        ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC) AS rn
    FROM raw_silver
)
SELECT
    event_id,
    session_id,
    event_ts,
    driver_code,
    lap_number,
    stint_number,
    speed_kmh,
    lap_time_s,
    tire_compound,
    tire_wear
FROM ranked
WHERE rn = 1

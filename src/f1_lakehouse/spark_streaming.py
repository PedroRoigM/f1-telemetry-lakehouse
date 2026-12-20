"""PySpark Structured Streaming job: Kafka -> Iceberg Bronze & Silver with watermarks."""

from __future__ import annotations

import os


def build_spark_session(app_name: str = "f1-telemetry-lakehouse"):
    """Configure SparkSession with Apache Iceberg REST Catalog + S3/MinIO FileIO."""
    from pyspark.sql import SparkSession

    iceberg_uri = os.getenv("ICEBERG_REST_URI", "http://localhost:8181")
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://localhost:9000")
    aws_key = os.getenv("MINIO_ROOT_USER", "lakehouse")
    aws_secret = os.getenv("MINIO_ROOT_PASSWORD", "lakehouse123")
    aws_region = os.getenv("AWS_REGION", "eu-west-1")

    return (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", iceberg_uri)
        .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lakehouse.s3.endpoint", s3_endpoint)
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config("spark.hadoop.fs.s3a.access.key", aws_key)
        .config("spark.hadoop.fs.s3a.secret.key", aws_secret)
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.region", aws_region)
        .getOrCreate()
    )


def run_streaming_pipeline() -> None:
    """Stream validated F1 telemetry from Kafka into Iceberg Silver with late-event watermarks."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    spark = build_spark_session()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    topic = os.getenv("KAFKA_TOPIC_VALID", "f1.telemetry.raw")

    telemetry_schema = StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("session_id", StringType(), False),
            StructField("event_ts", StringType(), False),
            StructField("driver_code", StringType(), False),
            StructField("lap_number", IntegerType(), False),
            StructField("stint_number", IntegerType(), False),
            StructField("speed_kmh", DoubleType(), False),
            StructField("lap_time_s", DoubleType(), False),
            StructField("tire_compound", StringType(), False),
            StructField("tire_wear", DoubleType(), False),
        ]
    )

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lakehouse.silver.f1_lap_telemetry (
            event_id STRING,
            session_id STRING,
            event_ts TIMESTAMP,
            driver_code STRING,
            lap_number INT,
            stint_number INT,
            speed_kmh DOUBLE,
            lap_time_s DOUBLE,
            tire_compound STRING,
            tire_wear DOUBLE,
            ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (session_id, tire_compound)
        """
    )

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    silver_df = (
        raw_stream.select(
            F.from_json(F.col("value").cast("string"), telemetry_schema).alias("data")
        )
        .select("data.*")
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("ingested_at", F.current_timestamp())
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["event_id", "event_ts"])
    )

    query = (
        silver_df.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", "s3a://f1-lakehouse-checkpoints/silver_f1_telemetry")
        .toTable("lakehouse.silver.f1_lap_telemetry")
    )
    query.awaitTermination()


if __name__ == "__main__":
    run_streaming_pipeline()

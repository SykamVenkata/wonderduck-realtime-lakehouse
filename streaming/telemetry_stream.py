"""
Spark Structured Streaming job: Kafka -> Bronze -> Silver -> Gold (Delta Lake).

Bronze  raw events exactly as received, plus Kafka metadata
Silver  parsed, typed, deduplicated, quality flagged, one row per event
Silver  servo_readings: one row per servo per event (exploded)
Gold    1 minute health aggregates per device, and fall / overheat alerts

Runs locally with Docker Compose and on Databricks with only config changes.
"""

import os

from pyspark.sql import SparkSession, functions as F, types as T

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "robot.telemetry.raw")
LAKE = os.getenv("LAKE_PATH", "/data/lake")
CHECKPOINTS = os.getenv("CHECKPOINT_PATH", "/data/checkpoints")

FALL_ROLL_DEG = 45.0
OVERHEAT_C = 70.0
MAX_VALID_TEMP_C = 120.0

servo_schema = T.StructType([
    T.StructField("id", T.IntegerType()),
    T.StructField("joint", T.StringType()),
    T.StructField("angle_deg", T.DoubleType()),
    T.StructField("load_pct", T.DoubleType()),
    T.StructField("temp_c", T.DoubleType()),
])

event_schema = T.StructType([
    T.StructField("schema_version", T.StringType()),
    T.StructField("event_id", T.StringType()),
    T.StructField("device_id", T.StringType()),
    T.StructField("session_id", T.StringType()),
    T.StructField("seq", T.LongType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("state", T.StringType()),
    T.StructField("battery", T.StructType([
        T.StructField("pct", T.DoubleType()),
        T.StructField("voltage_v", T.DoubleType()),
    ])),
    T.StructField("imu", T.StructType([
        T.StructField("roll_deg", T.DoubleType()),
        T.StructField("pitch_deg", T.DoubleType()),
        T.StructField("yaw_rate_dps", T.DoubleType()),
        T.StructField("accel_x", T.DoubleType()),
        T.StructField("accel_y", T.DoubleType()),
        T.StructField("accel_z", T.DoubleType()),
    ])),
    T.StructField("servos", T.ArrayType(servo_schema)),
])


def spark_session():
    return (
        SparkSession.builder.appName("robostream-telemetry")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # ---------- Bronze: land everything, never drop data ----------
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )
    bronze = raw.select(
        F.col("key").cast("string").alias("device_key"),
        F.col("value").cast("string").alias("payload"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingest_ts"),
    )
    (bronze.writeStream.format("delta")
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze")
        .outputMode("append")
        .start(f"{LAKE}/bronze/telemetry"))

    # ---------- Silver: parse, type, flag quality, dedupe ----------
    parsed = (
        bronze.withColumn("e", F.from_json("payload", event_schema))
        .select("e.*", "kafka_ts", "ingest_ts")
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("max_servo_temp_c", F.array_max(F.transform("servos", lambda s: s["temp_c"])))
        .withColumn(
            "dq_issues",
            F.array_compact(F.array(
                F.when(F.col("event_id").isNull(), F.lit("unparseable")),
                F.when(F.col("imu.roll_deg").isNull(), F.lit("imu_dropout")),
                F.when(F.col("max_servo_temp_c") > MAX_VALID_TEMP_C, F.lit("servo_temp_out_of_range")),
                F.when(F.col("kafka_ts").cast("long") - F.col("event_ts").cast("long") > 5, F.lit("late_arrival")),
            )),
        )
        .withColumn("is_valid", F.size("dq_issues") == 0)
        .withWatermark("event_ts", "1 minute")
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    (parsed.drop("servos").writeStream.format("delta")
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_events")
        .outputMode("append")
        .start(f"{LAKE}/silver/telemetry_events"))

    servo_rows = (
        parsed.select("event_id", "device_id", "event_ts", "state", F.explode("servos").alias("s"))
        .select("event_id", "device_id", "event_ts", "state",
                F.col("s.id").alias("servo_id"), F.col("s.joint").alias("joint"),
                F.col("s.angle_deg").alias("angle_deg"), F.col("s.load_pct").alias("load_pct"),
                F.col("s.temp_c").alias("temp_c"))
        .where(F.col("temp_c") <= MAX_VALID_TEMP_C)
    )
    (servo_rows.writeStream.format("delta")
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_servos")
        .outputMode("append")
        .start(f"{LAKE}/silver/servo_readings"))

    # ---------- Gold: 1 minute device health ----------
    health = (
        parsed.where("is_valid")
        .groupBy(F.window("event_ts", "1 minute"), "device_id")
        .agg(
            F.count("*").alias("events"),
            F.round(F.avg(F.abs("imu.roll_deg")), 2).alias("avg_abs_roll_deg"),
            F.round(F.max("max_servo_temp_c"), 1).alias("max_servo_temp_c"),
            F.round(F.min("battery.pct"), 2).alias("min_battery_pct"),
            F.sum(F.when(F.col("state") == "walking", 1).otherwise(0)).alias("walking_events"),
            F.sum(F.when(F.col("state") == "fallen", 1).otherwise(0)).alias("fallen_events"),
        )
        .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "*")
        .drop("window")
    )
    (health.writeStream.format("delta")
        .option("checkpointLocation", f"{CHECKPOINTS}/gold_health")
        .outputMode("append")
        .start(f"{LAKE}/gold/device_health_1m"))

    # ---------- Gold: alerts ----------
    alerts = (
        parsed.where("is_valid")
        .where((F.abs("imu.roll_deg") > FALL_ROLL_DEG) | (F.col("max_servo_temp_c") > OVERHEAT_C))
        .select(
            "event_id", "device_id", "event_ts", "state",
            F.when(F.abs("imu.roll_deg") > FALL_ROLL_DEG, F.lit("FALL_DETECTED"))
             .otherwise(F.lit("SERVO_OVERHEAT")).alias("alert_type"),
            F.col("imu.roll_deg").alias("roll_deg"),
            "max_servo_temp_c",
        )
    )
    (alerts.writeStream.format("delta")
        .option("checkpointLocation", f"{CHECKPOINTS}/gold_alerts")
        .outputMode("append")
        .start(f"{LAKE}/gold/alerts"))

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

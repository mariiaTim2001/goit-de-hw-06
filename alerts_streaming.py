import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from configs import MY_NAME, TOPIC_ALERTS, TOPIC_SENSORS, spark_kafka_options

BASE_DIR = Path(__file__).resolve().parent
CONDITIONS_PATH = BASE_DIR / "alerts_conditions.csv"
CHECKPOINT_DIR = BASE_DIR / "checkpoints" / "alerts"

WINDOW_DURATION = "1 minute"
SLIDE_DURATION = "30 seconds"
WATERMARK_DELAY = "10 seconds"
UNUSED = -999

STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"

SENSOR_SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("timestamp", StringType()),
])

CONDITIONS_SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("humidity_min", DoubleType()),
    StructField("humidity_max", DoubleType()),
    StructField("temperature_min", DoubleType()),
    StructField("temperature_max", DoubleType()),
    StructField("code", IntegerType()),
    StructField("message", StringType()),
])


def create_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(f"{MY_NAME}_sensor_alerts")
        .master("local[*]")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "localhost")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_sensors(spark: SparkSession) -> DataFrame:
    raw = (
        spark.readStream
        .format("kafka")
        .options(**spark_kafka_options())
        .option("subscribe", TOPIC_SENSORS)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )
    return (
        raw
        .select(F.from_json(F.col("value").cast("string"), SENSOR_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("timestamp", F.to_timestamp("timestamp"))
        .dropna(subset=["timestamp", "temperature", "humidity"])
    )


def average_by_window(sensors: DataFrame) -> DataFrame:
    return (
        sensors
        .withWatermark("timestamp", WATERMARK_DELAY)
        .groupBy(F.window("timestamp", WINDOW_DURATION, SLIDE_DURATION))
        .agg(
            F.avg("temperature").alias("t_avg"),
            F.avg("humidity").alias("h_avg"),
        )
    )


def read_conditions(spark: SparkSession) -> DataFrame:
    return spark.read.csv(str(CONDITIONS_PATH), header=True, schema=CONDITIONS_SCHEMA)


def in_range(value: F.Column, low: F.Column, high: F.Column) -> F.Column:
    """Межа зі значенням -999 не перевіряється."""
    return (
        ((low == UNUSED) | (value >= low))
        & ((high == UNUSED) | (value <= high))
    )


def detect_alerts(averages: DataFrame, conditions: DataFrame) -> DataFrame:
    return (
        averages
        .crossJoin(F.broadcast(conditions))
        .where(
            in_range(F.col("t_avg"), F.col("temperature_min"), F.col("temperature_max"))
            & in_range(F.col("h_avg"), F.col("humidity_min"), F.col("humidity_max"))
        )
        .select(
            "window",
            F.round("t_avg", 2).alias("t_avg"),
            F.round("h_avg", 2).alias("h_avg"),
            F.col("code").cast("string").alias("code"),
            "message",
            F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("timestamp"),
        )
    )


def send_to_kafka(alerts: DataFrame) -> None:
    (
        alerts
        .select(
            F.col("code").alias("key"),
            F.to_json(F.struct(*alerts.columns)).alias("value"),
        )
        .write
        .format("kafka")
        .options(**spark_kafka_options())
        .option("topic", TOPIC_ALERTS)
        .save()
    )


def make_batch_handler(conditions: DataFrame):
    def handle(averages: DataFrame, batch_id: int) -> None:
        averages = averages.persist()
        if averages.isEmpty():
            averages.unpersist()
            return

        print(f"\n=== Batch {batch_id}: average values per window ===")
        (
            averages
            .select("window", F.round("t_avg", 2).alias("t_avg"), F.round("h_avg", 2).alias("h_avg"))
            .orderBy("window")
            .show(truncate=False)
        )

        alerts = detect_alerts(averages, conditions).persist()
        count = alerts.count()
        print(f"=== Batch {batch_id}: {count} alert(s) -> '{TOPIC_ALERTS}' ===")
        if count:
            alerts.orderBy("window", "code").show(truncate=False)
            send_to_kafka(alerts)

        alerts.unpersist()
        averages.unpersist()

    return handle


def main():
    spark = create_spark()

    conditions = read_conditions(spark).cache()
    print(f"Alert conditions from {CONDITIONS_PATH.name}:")
    conditions.show(truncate=False)

    averages = average_by_window(read_sensors(spark))

    query = (
        averages.writeStream
        .outputMode("append")
        .foreachBatch(make_batch_handler(conditions))
        .option("checkpointLocation", str(CHECKPOINT_DIR))
        .trigger(processingTime="10 seconds")
        .start()
    )
    print(f"Streaming '{TOPIC_SENSORS}' -> '{TOPIC_ALERTS}'. Waiting for data...")

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStopped by user.")
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

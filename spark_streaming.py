"""Write each drone_telemetry reading to CSV without aggregation."""

from pathlib import Path

READING_FIELDS = ("timestamp", "height", "pitch", "roll", "yaw", "battery")


def raw_readings(raw):
    """One output row per Kafka message, in the producer’s field order."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StructField, StructType

    schema = StructType([StructField(name, DoubleType(), True) for name in READING_FIELDS])
    return (
        raw.select(F.from_json(F.col("value").cast("string"), schema).alias("reading"))
        .select("reading.*")
        .filter(F.col("timestamp").isNotNull() & ~F.isnan("timestamp"))
    )


def _kafka_source(spark):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "drone_telemetry")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", "1000")
        .option("failOnDataLoss", "true")
        .load()
    )


def _start_csv(frame, name, output, checkpoint):
    return (
        frame.writeStream
        .queryName(name)
        .format("csv")
        .outputMode("append")
        .option("header", "true")
        .option("path", output.as_uri())
        .option("checkpointLocation", checkpoint.as_uri())
        .trigger(processingTime="5 seconds")
        .start()
    )


def main():
    readings_output = Path("telemetry_readings").resolve()
    readings_checkpoint = Path("checkpoints/telemetry_readings").resolve()

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("DroneTelemetryReadings")
        .master("local[2]")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.noDataMicroBatches.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    queries = []
    try:
        queries.append(_start_csv(
            raw_readings(_kafka_source(spark)),
            "drone_readings",
            readings_output,
            readings_checkpoint,
        ))
        print("Reading drone_telemetry from localhost:9092", flush=True)
        print(f"One CSV row per reading (target 2 Hz): {readings_output}", flush=True)
        print("Ctrl+C stops.", flush=True)
        queries[0].awaitTermination()
    except KeyboardInterrupt:
        print("Stopping Spark...")
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()


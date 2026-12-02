"""Aggregate drone_telemetry Kafka JSON into finalized 10-second CSV windows."""

from pathlib import Path


def aggregate_telemetry(raw):
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StructField, StructType

    fields = ("timestamp", "height", "battery", "pitch", "roll", "yaw")
    schema = StructType([StructField(name, DoubleType(), True) for name in fields])
    readings = raw.select(
        F.from_json(F.col("value").cast("string"), schema).alias("reading")
    ).select("reading.*")
    # Producer timestamps are epoch SECONDS, including fractional seconds.
    readings = readings.filter(
        F.col("timestamp").isNotNull()
        & ~F.isnan("timestamp")
        & (F.col("timestamp") > 0)
        & (F.col("timestamp") < 253402300799)
    ).withColumn("event_time", F.col("timestamp").cast("timestamp"))
    for name in fields[1:]:
        readings = readings.withColumn(
            name,
            F.when(
                ~F.isnan(name) & (F.abs(F.col(name)) < float("inf")),
                F.col(name),
            ),
        )
    # Null sensor values are ignored by avg; never replace missing sensors with zero.
    windows = (
        readings.withWatermark("event_time", "10 seconds")
        .groupBy(F.window("event_time", "10 seconds"))
        .agg(
            *[F.avg(name).alias("avg_" + name) for name in fields[1:]],
        )
    )
    # CSV cannot store the nested window struct, so flatten it first.
    return windows.select(
        F.col("window.start").alias("start_time"),
        F.col("window.end").alias("end_time"),
        "avg_height", "avg_battery", "avg_pitch", "avg_roll", "avg_yaw",
    )


def main():
    output = Path("aggregated_telemetry").resolve()
    checkpoint = Path("checkpoints/aggregated_telemetry").resolve()

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("DroneTelemetryAggregation")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.noDataMicroBatches.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "localhost:9092")
            .option("subscribe", "drone_telemetry")
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", "1000")
            .option("failOnDataLoss", "true")
            .load()
        )
        query = (
            aggregate_telemetry(raw).writeStream
            .queryName("drone_10_second_averages")
            .format("csv").outputMode("append")
            .option("header", "true")
            .option("path", output.as_uri())
            .option("checkpointLocation", checkpoint.as_uri())
            .trigger(processingTime="5 seconds")
            .start()
        )
        print("Reading drone_telemetry from localhost:9092", flush=True)
        print(f"CSV: {output}\nCheckpoint: {checkpoint}", flush=True)
        print("Final windows appear after newer events advance the watermark. Ctrl+C stops.", flush=True)
        query.awaitTermination()
    except KeyboardInterrupt:
        print("Stopping Spark...")
    finally:
        if query is not None:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()


## Setup

Use Python 3.10-3.12 and Java 17, with JAVA_HOME set to the Java installation.
Keep these files in the team's project folder.

```sh
python -m pip install -r requirements-spark.txt
```

## Run

Start the team's Kafka broker:

```sh
docker compose up -d
```

Start Spark in another terminal:

```sh
spark-submit --master "local[2]" --driver-memory 1g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 spark_streaming.py
```

First launch downloads the Kafka connector and requires internet access.
Run the team's existing `drone.py` flight workflow to publish real telemetry.

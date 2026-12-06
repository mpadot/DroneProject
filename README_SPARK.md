## Setup

Use Python 3.10-3.12 and Java 17 or newer, with JAVA_HOME set to the Java
installation. The project pins PySpark 4.3.0 and uses its Scala 2.13 Kafka
connector.
Keep these files in the team's project folder.

```sh
python -m pip install -r requirements.txt
```

## Output

Spark writes one CSV row for each Kafka telemetry message to `telemetry_readings/`.
The producer targets 2 readings per second. Spark does not average readings into
10-second windows. Part C combines those rows, checks their cadence and values,
and plots the individual samples.

## Run

Start the team's Kafka broker:

```sh
docker compose up -d
```

Start Spark in another terminal:

```sh
spark-submit --master "local[2]" --driver-memory 1g --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 spark_streaming.py
```

First launch downloads the Kafka connector and requires internet access.
Run the team's existing `drone.py` flight workflow to publish real telemetry.

# End-to-end test

Start Kafka, run Spark and the producer together during a flight, then run Part C.
Run each command on its own line in PowerShell. Replace `<PROJECT_FOLDER>` with
your copy of this repo, for example `C:\Users\you\DroneProject`.

| Setting | Value |
|---|---|
| Kafka broker | `localhost:9092`, started with `docker-compose.yml` (Kafka 3.9.0) |
| Topic | `drone_telemetry` |
| Producer | `drone.py` (real flight) or `kafka_producer.py` |
| Spark job | `spark_streaming.py` (Spark 3.5.8, Scala 2.12) |
| Spark windows | 10 seconds, no overlap, 10-second watermark |
| Spark output | `aggregated_telemetry\` (CSV with headers) |
| Spark checkpoints | `checkpoints\aggregated_telemetry\` |

## One-time setup

1. Install:
   - **Python 3.10 to 3.12.**
   - **Docker Desktop**, for Kafka.
   - **Java 17**, such as Eclipse Temurin 17.
   - **`winutils.exe` and `hadoop.dll` built for Hadoop 3.3**, in a folder such
     as `C:\hadoop\bin`. Spark on Windows needs these to write files. Apache
     does not publish them, so get them from a trusted source, such as your
     course or a teammate's working copy.
2. Create the virtual environment and install the packages, including
   `pyspark`, which provides `spark-submit`:
   ```powershell
   cd "<PROJECT_FOLDER>"
   python -m venv .venv
   .\.venv\Scripts\python.exe -m pip install -r requirements.txt
   ```

## In every new terminal

```powershell
cd "<PROJECT_FOLDER>"
.\.venv\Scripts\Activate.ps1
```
If PowerShell blocks the script, run this, then activate again:
```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
```

## Before each test

1. Clear out the last test. Spark reads every message still in Kafka
   (`startingOffsets` is `earliest`) and adds to the existing output, so old
   flights would mix into this one. Recreating the Kafka container deletes its
   messages:
   ```powershell
   docker compose down
   ```
2. Move the old Spark output and checkpoints aside (nothing is deleted):
   ```powershell
   $stamp = Get-Date -Format "yyyyMMdd_HHmmss"
   if (Test-Path aggregated_telemetry) { Rename-Item aggregated_telemetry "aggregated_telemetry_$stamp" }
   if (Test-Path checkpoints) { Rename-Item checkpoints "checkpoints_$stamp" }
   ```
3. Charge the drone, clear the flight area, and pair the controller.

## Terminal 1: Kafka

1. Start Kafka in the background, then check that `drone-kafka` is running:
   ```powershell
   docker compose up -d
   docker compose ps
   ```
2. Create the topic, so that Spark can subscribe before the first message:
   ```powershell
   docker exec drone-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic drone_telemetry --bootstrap-server localhost:9092
   ```

## Terminal 2: Spark

1. Point Spark at Java and the Hadoop files. Change the paths to match your
   computer:
   ```powershell
   $env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17"
   $env:HADOOP_HOME = "C:\hadoop"
   $env:PATH = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"
   java -version
   ```
   `java -version` must report version 17.
2. Start Spark from the project folder and leave it running. The first run
   downloads the Kafka connector, so it needs internet access:
   ```powershell
   spark-submit --master "local[2]" --driver-memory 1g --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8" spark_streaming.py
   ```
3. Wait until it prints `Reading drone_telemetry from localhost:9092`.

## Terminal 3: producer and flight

1. Check the producer without Kafka or the drone. It should print 4 messages:
   ```powershell
   python kafka_producer.py --simulate --dry-run --seconds 2
   ```
2. Choose **one** way to fly. Both pair with the drone, so do not run both.
   - Full flight program, which publishes while the drone is airborne:
     ```powershell
     python drone.py
     ```
     It must print `Kafka producer ready`. If it prints `Kafka unavailable`,
     the flight will not stream: stop and check Terminal 1.
   - Producer only, streaming for 120 seconds while you fly with the controller:
     ```powershell
     python kafka_producer.py --seconds 120
     ```
3. To test without the drone, send a simulated flight instead:
   ```powershell
   python kafka_producer.py --simulate --seconds 120
   ```

## After the flight

1. Wait about 10 seconds for Spark to write what it can. The **last one or two
   windows will not be written**, because Spark only finishes a window when a
   later reading arrives. This is expected; see `issues.txt`.
2. Press Ctrl+C in Terminal 2 to stop Spark, then stop Kafka:
   ```powershell
   docker compose down
   ```

## Terminal 3: Part C

1. Combine, verify and plot:
   ```powershell
   python part_c/combine_windows.py aggregated_telemetry
   python part_c/verify_windows.py
   python part_c/make_plots.py
   ```
2. Open the five plots:
   ```powershell
   Invoke-Item "part_c\output\plots\combined"
   ```

## The test passes when

- Verification reports `0 FAIL`, and you have read every warning.
- All five plots exist and match what the drone did.
- The windows cover the flight, apart from the last one or two. Verification
  cannot detect windows missing from the start or end of a flight.

A height failure such as `height value(s) outside 0 to 300` usually means `999.9`
readings were averaged in. See `issues.txt`.

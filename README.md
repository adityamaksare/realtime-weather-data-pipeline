# Real-Time Weather Data Pipeline

A production-grade, fault-tolerant streaming data pipeline that ingests real-time weather data from multiple cities, performs data quality validation, aggregates metrics, and detects anomalies using Apache Spark Structured Streaming and Apache Kafka.

## Table of Contents
- [Overview](#overview)
- [Architecture](#architecture)
- [Detailed Pipeline Flow](#detailed-pipeline-flow)
- [Key Features](#key-features)
- [Technology Stack](#technology-stack)
- [System Components](#system-components)
- [Data Flow](#data-flow)
- [Prerequisites](#prerequisites)
- [Installation & Setup](#installation--setup)
- [Usage](#usage)
- [Monitoring](#monitoring)
- [Project Structure](#project-structure)
- [Data Quality & Validation](#data-quality--validation)
- [Future Enhancements](#future-enhancements)

## Overview

This project implements an end-to-end real-time data pipeline that processes weather data with the following capabilities:

- **Real-time Ingestion**: Fetches live weather data from Open-Meteo API for 5 Indian cities every 5 minutes
- **Stream Processing**: Processes data streams using Apache Spark Structured Streaming
- **Data Quality**: Implements validation rules and dead letter queue (DLQ) for invalid records
- **Aggregations**: Computes time-windowed aggregations (5-minute windows with 10-minute watermarks)
- **Anomaly Detection**: Identifies extreme weather conditions in real-time
- **Multi-sink Output**: Writes processed data to both Kafka topics and MongoDB collections
- **Web Interface**: Provides browser-based MongoDB data visualization

## Architecture

```
┌─────────────────┐
│  Open-Meteo API │
└────────┬────────┘
         │
         v
┌─────────────────┐
│  Producer       │ (Python + Kafka Producer)
│  - Fetch weather│
│  - Every 5 min  │
└────────┬────────┘
         │
         v
┌─────────────────────────────────────────────────────┐
│            Apache Kafka Cluster                     │
│  ┌──────────────┐  ┌──────────────┐                │
│  │ raw-weather  │  │clean-weather │                │
│  └──────────────┘  └──────────────┘                │
│  ┌──────────────┐  ┌──────────────┐                │
│  │ weather-dlq  │  │weather-alerts│                │
│  └──────────────┘  └──────────────┘                │
└────────┬────────────────────────────────────────────┘
         │
         v
┌─────────────────────────────────────────────────────┐
│        Apache Spark Structured Streaming            │
│  ┌─────────────────────────────────────────┐        │
│  │ Layer 1: Ingestion & Parsing            │        │
│  │  - Read from Kafka                      │        │
│  │  - JSON deserialization                 │        │
│  └─────────────────────────────────────────┘        │
│  ┌─────────────────────────────────────────┐        │
│  │ Layer 2: Data Quality & Validation      │        │
│  │  - Field validation                     │        │
│  │  - Range checks                         │        │
│  │  - DLQ routing                          │        │
│  └─────────────────────────────────────────┘        │
│  ┌─────────────────────────────────────────┐        │
│  │ Layer 3: Business Logic                 │        │
│  │  - Windowed aggregations                │        │
│  │  - Anomaly detection                    │        │
│  │  - Multi-sink writes                    │        │
│  └─────────────────────────────────────────┘        │
└────────┬────────────────────────────────────────────┘
         │
         v
┌─────────────────────────────────────────────────────┐
│              MongoDB (Persistent Storage)           │
│  Collections:                                       │
│  - latest_weather      (Latest readings)            │
│  - weather_aggregates  (5-min aggregations)         │
│  - weather_dlq         (Invalid records)            │
│  - weather_alerts      (Anomaly detections)         │
└─────────────────────────────────────────────────────┘
         │
         v
┌─────────────────────────────────────────────────────┐
│         Mongo Express (Web UI)                      │
│         http://localhost:8081                       │
└─────────────────────────────────────────────────────┘
```

## Detailed Pipeline Flow

This flowchart shows the complete data flow with all read/write operations:

```
┌──────────────────────────────────────────────────────────────────────┐
│                        PRODUCER SERVICE                              │
│                                                                      │
│  Open-Meteo API                                                      │
│         │                                                            │
│         ├─→ GET /forecast?lat=28.61&lon=77.21 (Delhi)               │
│         ├─→ GET /forecast?lat=19.07&lon=72.87 (Mumbai)              │
│         ├─→ GET /forecast?lat=12.97&lon=77.59 (Bangalore)           │
│         ├─→ GET /forecast?lat=13.08&lon=80.27 (Chennai)             │
│         └─→ GET /forecast?lat=17.38&lon=78.47 (Hyderabad)           │
│                  │                                                   │
│                  v                                                   │
│         ┌─────────────────┐                                          │
│         │ Transform Data  │                                          │
│         │ {city, temp,    │                                          │
│         │  windspeed,     │                                          │
│         │  weathercode,   │                                          │
│         │  event_time}    │                                          │
│         └─────────────────┘                                          │
│                  │                                                   │
│                  v                                                   │
│    [WRITE] KafkaProducer.send()                                      │
│            ↓                                                         │
│    Topic: raw-weather                                                │
│    Key: city_name                                                    │
│    Value: JSON payload                                               │
│    Frequency: Every 5 minutes                                        │
└──────────────────────────────────────────────────────────────────────┘
                   │
                   v
┌──────────────────────────────────────────────────────────────────────┐
│                   SPARK STREAMING - LAYER 1                          │
│                   (Ingestion & Parsing)                              │
│                                                                      │
│    [READ] spark.readStream                                           │
│           .format("kafka")                                           │
│           .option("subscribe", "raw-weather")                        │
│           .option("startingOffsets", "latest")                       │
│           .load()                                                    │
│              │                                                       │
│              v                                                       │
│    ┌──────────────────────┐                                         │
│    │ Parse JSON           │                                         │
│    │ from_json(schema)    │                                         │
│    │                      │                                         │
│    │ Extract fields:      │                                         │
│    │ - city (String)      │                                         │
│    │ - temperature (Dbl)  │                                         │
│    │ - windspeed (Dbl)    │                                         │
│    │ - weathercode (Int)  │                                         │
│    │ - event_time (Str)   │                                         │
│    │ - kafka_timestamp    │                                         │
│    └──────────────────────┘                                         │
│              │                                                       │
│              v                                                       │
│         parsed_stream                                                │
└──────────────────────────────────────────────────────────────────────┘
                   │
                   v
┌──────────────────────────────────────────────────────────────────────┐
│                   SPARK STREAMING - LAYER 2                          │
│                   (Data Quality & Validation)                        │
│                                                                      │
│    ┌────────────────────────────────────┐                           │
│    │  Apply Validation Rules:           │                           │
│    │  ✓ city.isNotNull()                │                           │
│    │  ✓ temperature.isNotNull()         │                           │
│    │  ✓ temperature BETWEEN (-50, 60)   │                           │
│    │  ✓ windspeed.isNotNull()           │                           │
│    │  ✓ windspeed >= 0                  │                           │
│    │  ✓ weathercode.isNotNull()         │                           │
│    └────────────────────────────────────┘                           │
│                   │                                                  │
│         ┌─────────┴─────────┐                                        │
│         v                   v                                        │
│    VALID DATA          INVALID DATA                                  │
│    (filter: validation  (filter: ~validation)                        │
│     condition)          + add error_reason                           │
│         │               + add error_time                             │
│         │                   │                                        │
│         │                   ├─→ [WRITE] writeStream                  │
│         │                   │          .format("kafka")              │
│         │                   │          .option("topic", "weather-dlq")│
│         │                   │          .option("checkpointLocation", │
│         │                   │                  "/checkpoints/dlq")   │
│         │                   │          .start()                      │
│         │                   │                                        │
│         │                   └─→ [WRITE] foreachBatch(write_dlq_to_mongodb)│
│         │                              .option("checkpointLocation", │
│         │                                      "/checkpoints/dlq-mongo")│
│         │                              .start()                      │
│         │                              ↓                             │
│         │                          MongoDB.weather_db.weather_dlq    │
│         │                                                            │
│         v                                                            │
│    valid_stream                                                      │
│         │                                                            │
│         └─→ [WRITE] writeStream                                      │
│                    .format("kafka")                                  │
│                    .option("topic", "clean-weather")                 │
│                    .option("checkpointLocation",                     │
│                            "/checkpoints/clean-weather")             │
│                    .start()                                          │
└──────────────────────────────────────────────────────────────────────┘
                   │
                   v
┌──────────────────────────────────────────────────────────────────────┐
│                   SPARK STREAMING - LAYER 3                          │
│                   (Business Logic Processing)                        │
│                                                                      │
│    [READ] spark.readStream                                           │
│           .format("kafka")                                           │
│           .option("subscribe", "clean-weather")                      │
│           .option("startingOffsets", "latest")                       │
│           .load()                                                    │
│              │                                                       │
│              v                                                       │
│    ┌──────────────────────┐                                         │
│    │ Parse JSON           │                                         │
│    │ from_json(schema)    │                                         │
│    └──────────────────────┘                                         │
│              │                                                       │
│              v                                                       │
│    ┌──────────────────────┐                                         │
│    │ Convert event_time   │                                         │
│    │ to_timestamp()       │                                         │
│    │ → event_ts           │                                         │
│    └──────────────────────┘                                         │
│              │                                                       │
│              v                                                       │
│         clean_with_ts                                                │
│              │                                                       │
│    ┌─────────┼─────────────────────────┐                            │
│    │         │                         │                            │
│    v         v                         v                            │
│ OUTPUT 1  OUTPUT 2                  OUTPUT 3                         │
│                                                                      │
├──────────────────────────────────────────────────────────────────────┤
│ OUTPUT 1: Latest Weather Updates                                     │
│                                                                      │
│    clean_with_ts                                                     │
│         │                                                            │
│         v                                                            │
│    ┌─────────────────────┐                                          │
│    │ Add current_timestamp│                                          │
│    │ as updated_at       │                                          │
│    └─────────────────────┘                                          │
│         │                                                            │
│         v                                                            │
│    [WRITE] foreachBatch(write_latest_to_mongo)                       │
│           .option("checkpointLocation",                              │
│                   "/checkpoints/latest-weather")                     │
│           .start()                                                   │
│              ↓                                                       │
│         MongoDB.weather_db.latest_weather                            │
│         Mode: append                                                 │
│         Fields: city, temperature, windspeed, weathercode,           │
│                 event_time, event_ts, updated_at                     │
│                                                                      │
├──────────────────────────────────────────────────────────────────────┤
│ OUTPUT 2: Windowed Aggregations                                      │
│                                                                      │
│    clean_with_ts                                                     │
│         │                                                            │
│         v                                                            │
│    ┌──────────────────────────┐                                     │
│    │ withWatermark            │                                     │
│    │ ("event_ts", "10 min")   │                                     │
│    └──────────────────────────┘                                     │
│         │                                                            │
│         v                                                            │
│    ┌──────────────────────────┐                                     │
│    │ groupBy(                 │                                     │
│    │   window(event_ts,       │                                     │
│    │          "5 minutes"),    │                                     │
│    │   city                   │                                     │
│    │ )                        │                                     │
│    └──────────────────────────┘                                     │
│         │                                                            │
│         v                                                            │
│    ┌──────────────────────────┐                                     │
│    │ agg(                     │                                     │
│    │   avg(temperature),      │                                     │
│    │   max(temperature),      │                                     │
│    │   min(temperature),      │                                     │
│    │   avg(windspeed),        │                                     │
│    │   count(*)               │                                     │
│    │ )                        │                                     │
│    └──────────────────────────┘                                     │
│         │                                                            │
│         v                                                            │
│    ┌──────────────────────────┐                                     │
│    │ select(                  │                                     │
│    │   city,                  │                                     │
│    │   window.start,          │                                     │
│    │   window.end,            │                                     │
│    │   aggregations...        │                                     │
│    │ )                        │                                     │
│    └──────────────────────────┘                                     │
│         │                                                            │
│         v                                                            │
│    [WRITE] foreachBatch(write_aggregates_to_mongo)                   │
│           .option("checkpointLocation",                              │
│                   "/checkpoints/aggregates")                         │
│           .start()                                                   │
│              ↓                                                       │
│         MongoDB.weather_db.weather_aggregates                        │
│         Mode: append                                                 │
│         Fields: city, window_start, window_end,                      │
│                 avg_temperature, max_temperature,                    │
│                 min_temperature, avg_windspeed,                      │
│                 record_count                                         │
│                                                                      │
├──────────────────────────────────────────────────────────────────────┤
│ OUTPUT 3: Anomaly Detection                                          │
│                                                                      │
│    clean_with_ts                                                     │
│         │                                                            │
│         v                                                            │
│    ┌──────────────────────────┐                                     │
│    │ filter(                  │                                     │
│    │   temperature > 40       │                                     │
│    │   OR                     │                                     │
│    │   temperature < 5        │                                     │
│    │ )                        │                                     │
│    └──────────────────────────┘                                     │
│         │                                                            │
│         v                                                            │
│    ┌──────────────────────────┐                                     │
│    │ withColumn(              │                                     │
│    │   "alert_type",          │                                     │
│    │   CASE                   │                                     │
│    │     WHEN temp > 40       │                                     │
│    │       THEN "extreme_heat"│                                     │
│    │     ELSE "extreme_cold"  │                                     │
│    │ )                        │                                     │
│    └──────────────────────────┘                                     │
│         │                                                            │
│         v                                                            │
│    ┌──────────────────────────┐                                     │
│    │ Add:                     │                                     │
│    │ - detected_at            │                                     │
│    │   (current_timestamp)    │                                     │
│    │ - resolved (false)       │                                     │
│    └──────────────────────────┘                                     │
│         │                                                            │
│         v                                                            │
│    ┌──────────────────────────┐                                     │
│    │ select(                  │                                     │
│    │   city,                  │                                     │
│    │   temperature,           │                                     │
│    │   alert_type,            │                                     │
│    │   detected_at,           │                                     │
│    │   resolved               │                                     │
│    │ )                        │                                     │
│    └──────────────────────────┘                                     │
│         │                                                            │
│         ├─→ [WRITE] writeStream                                      │
│         │          .format("kafka")                                  │
│         │          .option("topic", "weather-alerts")                │
│         │          .option("checkpointLocation",                     │
│         │                  "/checkpoints/alerts-kafka")              │
│         │          .start()                                          │
│         │                                                            │
│         └─→ [WRITE] foreachBatch(write_alerts_to_mongo)              │
│                    .option("checkpointLocation",                     │
│                            "/checkpoints/alerts-mongo")              │
│                    .start()                                          │
│                       ↓                                              │
│                  MongoDB.weather_db.weather_alerts                   │
│                  Mode: append                                        │
│                  Fields: city, temperature, alert_type,              │
│                          detected_at, resolved                       │
└──────────────────────────────────────────────────────────────────────┘
```

### Summary of Read/Write Operations

| Operation | Type | Source/Target | Format | Checkpoint Location |
|-----------|------|---------------|--------|---------------------|
| **Producer Write** | Write | Kafka: `raw-weather` | JSON | N/A |
| **Spark Read #1** | Read | Kafka: `raw-weather` | Kafka Stream | N/A |
| **DLQ Kafka Write** | Write | Kafka: `weather-dlq` | Kafka Stream | `/checkpoints/dlq` |
| **DLQ MongoDB Write** | Write | MongoDB: `weather_dlq` | MongoDB foreachBatch | `/checkpoints/dlq-mongo` |
| **Clean Kafka Write** | Write | Kafka: `clean-weather` | Kafka Stream | `/checkpoints/clean-weather` |
| **Spark Read #2** | Read | Kafka: `clean-weather` | Kafka Stream | N/A |
| **Latest MongoDB Write** | Write | MongoDB: `latest_weather` | MongoDB foreachBatch | `/checkpoints/latest-weather` |
| **Aggregates MongoDB Write** | Write | MongoDB: `weather_aggregates` | MongoDB foreachBatch | `/checkpoints/aggregates` |
| **Alerts Kafka Write** | Write | Kafka: `weather-alerts` | Kafka Stream | `/checkpoints/alerts-kafka` |
| **Alerts MongoDB Write** | Write | MongoDB: `weather_alerts` | MongoDB foreachBatch | `/checkpoints/alerts-mongo` |

**Total Streaming Queries: 7**
- 3 Kafka writes (dlq, clean-weather, alerts)
- 4 MongoDB writes (dlq, latest, aggregates, alerts)

## Key Features

### 1. **Fault-Tolerant Stream Processing**
- Exactly-once semantics using Kafka offsets and Spark checkpointing
- Automatic recovery from failures with checkpoint-based state management
- Graceful handling of late-arriving data using watermarks

### 2. **Data Quality Framework**
- Schema validation for incoming records
- Range validation for temperature (-50°C to 60°C) and windspeed (≥0)
- Dead Letter Queue (DLQ) pattern for invalid records
- Separate Kafka topic and MongoDB collection for failed records

### 3. **Real-Time Aggregations**
- Time-windowed aggregations (5-minute tumbling windows)
- Computes: avg/min/max temperature, avg windspeed, record count
- 10-minute watermark for handling late data
- Per-city aggregation granularity

### 4. **Anomaly Detection**
- Real-time detection of extreme weather conditions
- Alerts for temperatures > 40°C (extreme heat) or < 5°C (extreme cold)
- Alert metadata includes detection timestamp and resolution status
- Dual output: Kafka topic + MongoDB collection

### 5. **Scalable Architecture**
- Containerized microservices using Docker Compose
- Horizontal scalability for Kafka partitions and Spark executors
- Health checks for all critical services
- Isolated network for inter-service communication

## Technology Stack

| Component | Technology | Version | Purpose |
|-----------|------------|---------|---------|
| **Stream Processing** | Apache Spark | 3.5.0 | Structured streaming engine |
| **Message Broker** | Apache Kafka | 7.5.0 | Distributed event streaming |
| **Coordination** | Apache Zookeeper | 7.5.0 | Kafka cluster coordination |
| **Database** | MongoDB | 7.0 | Document-based storage |
| **Web UI** | Mongo Express | Latest | MongoDB web interface |
| **Producer** | Python | 3.11 | Weather data ingestion |
| **Containerization** | Docker Compose | - | Service orchestration |

### Python Libraries
- `pyspark==3.5.0` - Spark Python API
- `kafka-python` - Kafka producer/consumer
- `requests` - HTTP client for API calls
- `pymongo` - MongoDB driver (implicit via Spark connector)

### Spark Packages
- `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0` - Kafka integration
- `org.mongodb.spark:mongo-spark-connector_2.12:10.3.0` - MongoDB integration

## System Components

### 1. Producer Service
- **Language**: Python 3.11
- **Functionality**:
  - Fetches weather data from Open-Meteo API
  - Publishes to Kafka `raw-weather` topic
  - Runs on 5-minute intervals
  - Implements retry logic and error handling
- **Cities Monitored**: Delhi, Mumbai, Bangalore, Chennai, Hyderabad

### 2. Spark Streaming Service
- **Engine**: Apache Spark 3.5.0 (Scala 2.12)
- **Mode**: Cluster mode with local[*] deployment
- **Functionality**:
  - Consumes from Kafka topics
  - Multi-layer stream processing pipeline
  - Stateful aggregations with checkpointing
  - Multi-sink output (Kafka + MongoDB)

### 3. Kafka Cluster
- **Broker**: Single-node Kafka broker
- **Topics**:
  - `raw-weather` - Unprocessed weather data
  - `clean-weather` - Validated data
  - `weather-dlq` - Invalid records
  - `weather-alerts` - Anomaly alerts
- **Configuration**:
  - Auto-create topics enabled
  - Replication factor: 1
  - Log retention: 168 hours (7 days)

### 4. MongoDB
- **Version**: 7.0
- **Database**: `weather_db`
- **Collections**:
  - `latest_weather` - Latest weather readings per city
  - `weather_aggregates` - Time-windowed statistics
  - `weather_dlq` - Data quality failures
  - `weather_alerts` - Anomaly records
- **Features**: Persistent volume, health checks

## Data Flow

### Layer 1: Ingestion & Parsing
```python
raw_stream → parse JSON → extract fields (city, temperature, windspeed, weathercode, event_time)
```

### Layer 2: Data Quality & Validation
```python
Validation Rules:
├─ city.isNotNull()
├─ temperature.isNotNull() AND temperature BETWEEN (-50, 60)
├─ windspeed.isNotNull() AND windspeed >= 0
└─ weathercode.isNotNull()

Valid records   → clean-weather topic → MongoDB.latest_weather
Invalid records → weather-dlq topic   → MongoDB.weather_dlq
```

### Layer 3: Business Logic Processing

#### A. Latest Weather
```python
clean-weather → add updated_at timestamp → MongoDB.latest_weather
```

#### B. Windowed Aggregations
```python
clean-weather
  → watermark(10 minutes)
  → window(5 minutes, tumbling)
  → groupBy(window, city)
  → agg(avg, min, max temperature; avg windspeed; count)
  → MongoDB.weather_aggregates
```

#### C. Anomaly Detection
```python
clean-weather
  → filter(temperature > 40 OR temperature < 5)
  → add alert_type, detected_at, resolved fields
  → weather-alerts topic + MongoDB.weather_alerts
```

## Prerequisites

- Docker Desktop (v20.10+)
- Docker Compose (v2.0+)
- 8GB RAM minimum (16GB recommended)
- Ports available: 2181, 9092, 27017, 8081

## Installation & Setup

### 1. Clone the Repository
```bash
git clone <repository-url>
cd weather-pipeline
```

### 2. Environment Configuration
Create a `.env` file in the project root:
```bash
# Open-Meteo API
WEATHER_API_URL=https://api.open-meteo.com/v1/forecast

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=kafka:9092

# MongoDB Configuration
MONGO_URI=mongodb://mongo:27017

# Logging
LOG_LEVEL=INFO
```

### 3. Build and Start Services
```bash
# Build Docker images
docker-compose build

# Start all services
docker-compose up -d

# Verify all services are running
docker-compose ps
```

Expected output:
```
NAME               STATUS                    PORTS
zookeeper          Up (healthy)             2181/tcp
kafka              Up (healthy)             0.0.0.0:9092->9092/tcp
mongodb            Up (healthy)             0.0.0.0:27017->27017/tcp
weather-producer   Up                       -
spark-streaming    Up                       -
mongo-express      Up                       0.0.0.0:8081->8081/tcp
```

### 4. Verify Data Flow
```bash
# Check producer logs
docker logs weather-producer --tail 20

# Check Spark processing logs
docker logs spark-streaming --tail 50 | grep "INFO"

# List Kafka topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Verify MongoDB data
docker exec mongodb mongosh --quiet --eval "db.getSiblingDB('weather_db').latest_weather.countDocuments()"
```

## Usage

### Viewing Real-Time Data

#### Option 1: MongoDB Web UI (Recommended)
1. Open browser: `http://localhost:8081`
2. Click on `weather_db` database
3. Browse collections:
   - `latest_weather` - Real-time weather readings
   - `weather_aggregates` - 5-minute window statistics
   - `weather_dlq` - Data quality issues (if any)
   - `weather_alerts` - Extreme weather alerts (if any)

#### Option 2: MongoDB Shell
```bash
# Enter MongoDB shell
docker exec -it mongodb mongosh

# Switch to weather database
use weather_db

# View latest weather
db.latest_weather.find().sort({updated_at: -1}).limit(5).pretty()

# View aggregations
db.weather_aggregates.find().sort({window_start: -1}).limit(5).pretty()

# View alerts (if any)
db.weather_alerts.find().pretty()
```

#### Option 3: Kafka Console Consumer
```bash
# View raw weather data
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic raw-weather \
  --from-beginning \
  --max-messages 5

# View validated data
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic clean-weather \
  --from-beginning \
  --max-messages 5

# Monitor alerts in real-time
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic weather-alerts \
  --from-beginning
```

### Monitoring Logs

```bash
# Live logs from all services
docker-compose logs -f

# Specific service logs
docker logs spark-streaming --follow
docker logs weather-producer --follow

# Filter for errors
docker logs spark-streaming 2>&1 | grep "ERROR"

# View write operations
docker logs spark-streaming 2>&1 | grep "Writing"
```

### Stopping Services

```bash
# Stop all services
docker-compose down

# Stop and remove volumes (clean slate)
docker-compose down -v
```

## Monitoring

### Service Health
All critical services include health checks:
- **Zookeeper**: Port 2181 connectivity check
- **Kafka**: Broker API version check
- **MongoDB**: Admin ping command

Check health status:
```bash
docker-compose ps
```

### Pipeline Metrics

#### Producer Metrics
- Fetch frequency: Every 5 minutes
- Cities monitored: 5 (Delhi, Mumbai, Bangalore, Chennai, Hyderabad)
- Output: `raw-weather` Kafka topic

#### Spark Streaming Metrics
Monitor via logs:
```bash
docker logs spark-streaming 2>&1 | grep "Writing"
```

Example output:
```
2025-12-28 15:48:10,826 | INFO | Writing 2 records to latest_weather
2025-12-28 15:43:15,342 | INFO | Writing 5 aggregates to MongoDB
```

#### Data Quality Metrics
```bash
# Count valid records
docker exec mongodb mongosh --quiet --eval \
  "db.getSiblingDB('weather_db').latest_weather.countDocuments()"

# Count invalid records (if any)
docker exec mongodb mongosh --quiet --eval \
  "db.getSiblingDB('weather_db').weather_dlq.countDocuments()"

# Count alerts (if any)
docker exec mongodb mongosh --quiet --eval \
  "db.getSiblingDB('weather_db').weather_alerts.countDocuments()"
```

## Project Structure

```
weather-pipeline/
├── docker-compose.yml          # Service orchestration
├── .env                        # Environment variables
├── README.md                   # Project documentation
│
├── producer/                   # Weather data producer
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── producer.py            # Main producer logic
│   └── logger_config.py       # Logging configuration
│
├── spark/                     # Spark streaming application
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── spark_streaming.py    # Multi-layer stream processing
│   └── logger_config.py      # Logging configuration
│
├── mongo/                     # MongoDB initialization
│   └── init.js               # Database setup script
│
└── data/                      # Persistent data
    └── checkpoints/          # Spark checkpoints
        ├── dlq/
        ├── dlq-mongo/
        ├── clean-weather/
        ├── latest-weather/
        ├── aggregates/
        ├── alerts-kafka/
        └── alerts-mongo/
```

## Data Quality & Validation

### Validation Rules

| Field | Validation Rule | Action on Failure |
|-------|----------------|-------------------|
| `city` | Must not be null | Route to DLQ |
| `temperature` | Must not be null AND -50 ≤ temp ≤ 60 | Route to DLQ |
| `windspeed` | Must not be null AND windspeed ≥ 0 | Route to DLQ |
| `weathercode` | Must not be null | Route to DLQ |

### Dead Letter Queue (DLQ)
Failed records are:
1. Enriched with error metadata (`error_reason`, `error_time`)
2. Published to `weather-dlq` Kafka topic
3. Persisted to `weather_dlq` MongoDB collection
4. Available for manual inspection and reprocessing

### Anomaly Detection Rules

| Condition | Alert Type | Threshold |
|-----------|-----------|-----------|
| Temperature > 40°C | `extreme_heat` | 40°C |
| Temperature < 5°C | `extreme_cold` | 5°C |

Alerts include:
- `city`: Location of anomaly
- `temperature`: Actual reading
- `alert_type`: Classification
- `detected_at`: Timestamp
- `resolved`: Boolean flag (false by default)

## Future Enhancements

### Scalability
- [ ] Implement Kafka topic partitioning for parallel processing
- [ ] Add Spark executor scaling based on data volume
- [ ] Introduce Redis cache for frequently accessed data

### Features
- [ ] Add support for additional weather metrics (humidity, pressure, UV index)
- [ ] Implement trend analysis and forecasting using ML models
- [ ] Add Grafana dashboards for real-time monitoring
- [ ] Integrate Prometheus for metrics collection
- [ ] Add email/SMS notifications for critical alerts

### Data Engineering
- [ ] Implement data deduplication logic
- [ ] Add historical data backfill capability
- [ ] Create data retention policies and archival process
- [ ] Implement schema evolution handling

### DevOps
- [ ] Add CI/CD pipeline with GitHub Actions
- [ ] Implement infrastructure as code (Terraform/Ansible)
- [ ] Add Kubernetes deployment manifests
- [ ] Set up centralized logging with ELK stack

---

## License
This project is developed for educational and portfolio purposes.

## Author
Aditya Maksare

## Contact
For questions or collaboration opportunities, please reach out via [[linkedin](https://www.linkedin.com/in/adityamaksare/)/[email](adityamaksare@outlook.com)].

---

**Built with:** Apache Spark | Apache Kafka | MongoDB | Docker | Python
<div align="center">

# 🌦️ Weather Stations Monitoring

**A distributed, real-time IoT weather monitoring system built with Kafka, Bitcask, Parquet, and Elasticsearch.**

[![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/21/)
[![Apache Kafka](https://img.shields.io/badge/Kafka-3.7-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Elasticsearch](https://img.shields.io/badge/Elasticsearch-8.13-005571?logo=elasticsearch&logoColor=white)](https://www.elastic.co/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-Ready-326CE5?logo=kubernetes&logoColor=white)](https://kubernetes.io/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

</div>

---

## The Problem

IoT sensor networks generate massive volumes of high-frequency data that overwhelm traditional request-response architectures. Weather stations emitting readings every second across a distributed fleet require a purpose-built pipeline that can **ingest at scale**, **persist durably**, and **enable real-time analytics** — all without dropping messages or blocking on I/O.

## The Solution

This system implements a three-stage data pipeline — **Acquisition → Processing & Archiving → Indexing** — using battle-tested distributed systems primitives. Ten simulated weather stations publish readings through Kafka, a central station consumes and archives data to columnar Parquet files via DuckDB, maintains a real-time key-value view through a custom **Bitcask Riak** implementation, and syncs historical data to **Elasticsearch** for visualization in **Kibana**.

---

## Key Features

- **Real-time Stream Processing** — 10 weather stations emit readings every second via Kafka producers with idempotent delivery guarantees (`acks=all`, exactly-once semantics).
- **Custom Bitcask Key-Value Engine** — Full implementation of the Bitcask Riak storage model with in-memory KeyDir, append-only segment files, hint file recovery, and scheduled background compaction.
- **Columnar Archival via DuckDB → Parquet** — Batched writes (100 records or 30s window) exported as Hive-partitioned Parquet files (`year/month/day/station_id`).
- **Elasticsearch Sync with High-Watermark** — Incremental sync every 60 seconds using timestamp-based watermarking to avoid re-indexing already-synced data.
- **Rain Detection via Kafka Streams** — Real-time humidity threshold processor (>70%) that publishes alerts to a dedicated `rain-alerts` topic.
- **Open-Meteo Integration** — Channel Adapter polling real weather data from 10 global cities every 60 seconds.
- **Enterprise Integration Patterns (EIP)** — Envelope Wrapper, Dead Letter Channel, Invalid Message Channel, Idempotent Receiver, Polling Consumer, and Message Validation.
- **Kubernetes-Ready** — Full K8s manifests with StatefulSets, init containers for dependency ordering, PVCs for persistent storage, and JFR profiling baked into the deployment.

---

## Tech Stack

| Layer | Technology |
|---|---|
| **Language & Runtime** | Java 21 (Eclipse Temurin) |
| **Build Tool** | Apache Maven (multi-module) |
| **Message Broker** | Apache Kafka 3.7 (KRaft mode — no Zookeeper in K8s) |
| **Stream Processing** | Kafka Streams DSL |
| **Key-Value Store** | Custom Bitcask Riak (append-only log + in-memory KeyDir) |
| **Columnar Storage** | Apache Parquet (via DuckDB JDBC) |
| **Analytical Engine** | DuckDB (in-memory staging → partitioned export) |
| **Search & Analytics** | Elasticsearch 8.13 + Kibana 8.13 |
| **External Data** | Open-Meteo API (real-time weather) |
| **Serialization** | Jackson (JSON) |
| **HTTP Server** | `com.sun.net.httpserver` (lightweight Bitcask API) |
| **Containerization** | Docker (multi-stage builds) |
| **Orchestration** | Kubernetes (StatefulSet, Jobs, PVCs) |
| **Profiling** | Java Flight Recorder (JFR) |

---

## System Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          DATA ACQUISITION                                   │
│                                                                             │
│  ┌──────────────┐  ┌──────────────┐       ┌──────────────┐                  │
│  │ Station 1    │  │ Station 2    │  ...  │ Station 10   │                  │
│  │ (1 msg/sec)  │  │ (1 msg/sec)  │       │ (1 msg/sec)  │                  │
│  └──────┬───────┘  └──────┬───────┘       └──────┬───────┘                  │
│         │                 │                      │                          │
│         │    ┌────────────────────────┐           │                          │
│         │    │  Open-Meteo Adapter    │           │                          │
│         │    │  (Polling Consumer)    │           │                          │
│         │    └───────────┬────────────┘           │                          │
│         │                │                       │                          │
│    Envelope Wrapper + Validation + Idempotency                              │
│         │                │                       │                          │
│         ▼                ▼                       ▼                          │
│  ┌──────────────────────────────────────────────────────────┐               │
│  │                  Apache Kafka (KRaft)                     │               │
│  │  ┌─────────────────┐ ┌────────────┐ ┌─────────────────┐  │               │
│  │  │ weather-readings│ │ rain-alerts │ │  dead-letters   │  │               │
│  │  │  (10 partitions)│ │            │ │ invalid-messages│  │               │
│  │  └────────┬────────┘ └─────▲──────┘ └─────────────────┘  │               │
│  └───────────┼────────────────┼──────────────────────────────┘               │
└──────────────┼────────────────┼──────────────────────────────────────────────┘
               │                │
┌──────────────┼────────────────┼──────────────────────────────────────────────┐
│              │  DATA PROCESSING & ARCHIVING                                  │
│              │                │                                               │
│              ▼                │                                               │
│  ┌───────────────────────────────────────────────────┐                        │
│  │              Central Station                       │                        │
│  │                                                   │                        │
│  │  ┌─────────────────┐    ┌──────────────────────┐  │                        │
│  │  │ Archiver Thread │    │  Bitcask Thread      │  │                        │
│  │  │ (Kafka Consumer)│    │  (Kafka Consumer)    │  │                        │
│  │  └────────┬────────┘    └──────────┬───────────┘  │                        │
│  │           │                        │              │                        │
│  │           ▼                        ▼              │                        │
│  │  ┌────────────────┐    ┌───────────────────────┐  │                        │
│  │  │  DuckDB        │    │  Bitcask Riak Engine  │  │                        │
│  │  │  (In-Memory)   │    │  ┌─────────────────┐  │  │                        │
│  │  │  Staging Table │    │  │ KeyDir (RAM)    │  │  │                        │
│  │  └────────┬───────┘    │  │ Segments (Disk) │  │  │                        │
│  │           │            │  │ Hint Files      │  │  │                        │
│  │           ▼            │  │ Compaction ⟳    │  │  │                        │
│  │  ┌────────────────┐    │  └─────────────────┘  │  │   ┌────────────────┐  │
│  │  │ Parquet Files  │    └───────────┬───────────┘  │   │ Bitcask API    │  │
│  │  │ (Hive-style)   │               │              │   │ :8080          │  │
│  │  └────────┬───────┘               └──────────────►│   └────────────────┘  │
│  └───────────┼───────────────────────────────────────┘                        │
└──────────────┼────────────────────────────────────────────────────────────────┘
               │
┌──────────────┼────────────────────────────────────────────────────────────────┐
│              │               INDEXING & VISUALIZATION                         │
│              ▼                                                                │
│  ┌───────────────────┐         ┌──────────────────┐                           │
│  │  Elasticsearch    │◄────────│  ES Sync Task    │                           │
│  │  (weather_data)   │  Bulk   │  (every 60s)     │                           │
│  └─────────┬─────────┘  API    │  High-Watermark  │                           │
│            │                   └──────────────────┘                           │
│            ▼                                                                  │
│  ┌──────────────────┐                                                         │
│  │  Kibana Dashboard│  ← Battery distribution, dropped messages analysis      │
│  │  :5601           │                                                         │
│  └──────────────────┘                                                         │
└───────────────────────────────────────────────────────────────────────────────┘
```

### Kafka Topics

| Topic | Partitions | Purpose |
|---|---|---|
| `weather-readings` | 10 | Primary data ingestion from all stations |
| `rain-alerts` | 1 | Rain detection alerts (humidity > 70%) |
| `dead-letters` | 1 | Failed external API calls (Dead Letter Channel) |
| `invalid-messages` | 1 | Malformed or out-of-range messages |

### Enterprise Integration Patterns (EIP)

| Pattern | Implementation |
|---|---|
| **Envelope Wrapper** | `EnvelopeWrapper.java` — wraps payloads with `version`, `source`, `session_id`, `sent_at` metadata |
| **Dead Letter Channel** | Failed Open-Meteo API calls routed to `dead-letters` topic |
| **Invalid Message Channel** | Messages failing schema/range validation routed to `invalid-messages` topic |
| **Idempotent Receiver** | `IdempotentReceiver.java` — LRU cache (10K entries) deduplicates by `source-stationId-sequenceNumber` |
| **Polling Consumer** | `OpenMeteoAdapter.java` — polls Open-Meteo API every 60 seconds |
| **Channel Adapter** | `OpenMeteoAdapter.java` — adapts external REST API data to internal Kafka message format |

---

## Project Structure

```
Weather-Stations-Monitoring/
├── pom.xml                          # Parent POM (multi-module, Java 21)
├── docker-compose.yml               # Kafka + Zookeeper (local dev)
├── k8s/
│   └── deployment.yaml              # Full K8s manifest (all services)
│
├── weather-station/                 # DATA ACQUISITION MODULE
│   ├── pom.xml
│   ├── Dockerfile.station
│   └── src/main/java/com/weather/
│       ├── WeatherStation.java      # Core producer (1 msg/sec, 10% drop, battery distribution)
│       ├── StationLauncher.java     # Multi-station launcher
│       ├── OpenMeteoAdapter.java    # Channel Adapter + Polling Consumer (bonus)
│       ├── RainDetector.java        # Kafka Streams rain trigger (humidity > 70%)
│       ├── EnvelopeWrapper.java     # EIP: Envelope Wrapper
│       ├── MessageValidator.java    # EIP: Invalid Message Channel
│       ├── IdempotentReceiver.java  # EIP: Idempotent Receiver
│       └── kafkaConsumer.java       # Debug consumer
│
├── central-station/                 # DATA PROCESSING & INDEXING MODULE
│   ├── pom.xml
│   ├── Dockerfile.central
│   ├── docker-compose.yml           # Elasticsearch + Kibana (local dev)
│   ├── bitcask_client.sh            # CLI client for Bitcask queries
│   └── src/main/java/com/central/station/
│       ├── CentralStationApp.java   # Main app (2 consumer threads + API + ES sync)
│       ├── api/
│       │   └── BitCaskServer.java   # HTTP API for Bitcask queries (:8080)
│       ├── archiver/
│       │   └── ParquetArchiver.java # DuckDB staging → Parquet export
│       ├── bitcask/
│       │   ├── BitcaskRiak.java     # Core engine (put/get, compaction, recovery)
│       │   ├── index/KeyDir.java    # In-memory hash index
│       │   ├── model/               # DataRecord, HintRecord, KeyDirEntry
│       │   ├── storage/             # Segment, SegmentManager
│       │   ├── compaction/          # Background Compactor
│       │   ├── format/              # RecordSerializer
│       │   └── exception/           # BitcaskException
│       ├── kafka/
│       │   └── RainingTriggerProcessor.java
│       └── sync/
│           └── ElasticsearchSyncTask.java  # Parquet → ES bulk sync
│
└── docs/
    ├── central_station_documentation.md
    └── screenshots/                 # Kibana visualizations
```

---

## Getting Started

### Prerequisites

| Requirement | Version |
|---|---|
| **Java JDK** | 21+ |
| **Apache Maven** | 3.9+ |
| **Docker** & **Docker Compose** | Latest |
| **kubectl** | Latest (for K8s deployment) |

### 1. Clone the Repository

```bash
git clone https://github.com/ziad540/Weather-Stations-Monitoring.git
cd Weather-Stations-Monitoring
```

### 2. Build the Project

```bash
mvn clean package -DskipTests
```

This builds both modules (`weather-station` and `central-station`) as shaded uber-JARs.

### 3. Start Infrastructure (Local Development)

**Start Kafka + Zookeeper:**

```bash
docker compose up -d
```

**Start Elasticsearch + Kibana:**

```bash
cd central-station
docker compose up -d
```

### 4. Run the System

Open four separate terminals:

**Terminal 1 — Central Station:**

```bash
java -jar central-station/target/central-station-1.0-SNAPSHOT.jar
```

**Terminal 2 — Weather Station (single station):**

```bash
java -jar weather-station/target/weather-station-1.0-SNAPSHOT.jar
```

**Terminal 3 — Rain Detector (Kafka Streams):**

```bash
java -cp weather-station/target/weather-station-1.0-SNAPSHOT.jar com.weather.RainDetector
```

**Terminal 4 — Open-Meteo Adapter (optional — bonus):**

```bash
java -cp weather-station/target/weather-station-1.0-SNAPSHOT.jar com.weather.OpenMeteoAdapter
```

### Environment Variables

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `ELASTICSEARCH_HOST` | `localhost` | Elasticsearch hostname |
| `ELASTICSEARCH_PORT` | `9200` | Elasticsearch port |
| `PARQUET_DIR` | `parquet_output` | Parquet file output directory |
| `BITCASK_DIR` | `data` | Bitcask segment storage directory |
| `API_PORT` | `8080` | Bitcask HTTP API port |

---

## Kubernetes Deployment

The `k8s/deployment.yaml` deploys the full system with Kafka in **KRaft mode** (no Zookeeper required):

```bash
# Build Docker images locally
docker build -t weather-station:latest -f weather-station/Dockerfile.station .
docker build -t central-station:latest -f central-station/Dockerfile.central .

# Deploy to Kubernetes
kubectl apply -f k8s/deployment.yaml
```

**K8s Components:**

| Component | Type | Replicas | Notes |
|---|---|---|---|
| Kafka (KRaft) | Deployment | 1 | Self-contained broker + controller |
| kafka-init | Job | 1 | Creates all 4 topics on startup |
| Weather Stations | StatefulSet | 10 | Auto-assigned IDs from hostname ordinal |
| Central Station | Deployment | 1 | Bitcask API on port 8080, JFR profiling enabled |
| Elasticsearch | Deployment | 1 | Persistent volume for data |
| Kibana | Deployment | 1 | NodePort 30561 for dashboard access |

**Persistent Volumes:**
- `bitcask-pvc` — 1Gi (Bitcask segment files)
- `parquet-pvc` — 1Gi (Parquet archives, ReadWriteMany)
- `elasticsearch-pvc` — 2Gi (ES index data)

---

## API Endpoints

The Central Station exposes a lightweight HTTP API on port **8080** for querying the Bitcask key-value store.

### `GET /api/view-all`

Returns all station keys with their latest readings in CSV format.

```bash
curl http://localhost:8080/api/view-all
```

**Response:**

```csv
key,value
station_1,{"station_id":1,"s_no":142,"battery_status":"medium","status_timestamp":1721488320,"weather":{"humidity":55,"temperature":87,"wind_speed":22}}
station_2,{"station_id":2,"s_no":138,"battery_status":"high","status_timestamp":1721488321,"weather":{"humidity":31,"temperature":72,"wind_speed":8}}
...
```

### `GET /api/view-key?key={key}`

Returns the latest value for a specific station key.

```bash
curl http://localhost:8080/api/view-key?key=station_1
```

**Response (200):**

```json
{
  "station_id": 1,
  "s_no": 142,
  "battery_status": "medium",
  "status_timestamp": 1721488320,
  "weather": {
    "humidity": 55,
    "temperature": 87,
    "wind_speed": 22
  }
}
```

**Error Responses:** `400 Bad Request` (missing key param) · `404 Not Found` (key doesn't exist)

### Bitcask CLI Client

A bash client wraps the API for quick testing and stress tests:

```bash
cd central-station

# Export all keys to a timestamped CSV file
./bitcask_client.sh -view-all

# Look up a specific station
./bitcask_client.sh -view-key-station_1

# Stress test: spawn 100 concurrent threads querying all keys
./bitcask_client.sh -N=100
```

---

## Weather Status Message Schema

Each station emits JSON messages conforming to this schema:

```json
{
  "station_id": 1,
  "s_no": 42,
  "battery_status": "medium",
  "status_timestamp": 1721488320,
  "weather": {
    "humidity": 55,
    "temperature": 87,
    "wind_speed": 22
  }
}
```

| Field | Type | Description |
|---|---|---|
| `station_id` | `long` | Unique station identifier (1–10) |
| `s_no` | `long` | Auto-incremented sequence number per station |
| `battery_status` | `string` | `low` (30%), `medium` (40%), `high` (30%) |
| `status_timestamp` | `long` | Unix epoch timestamp (seconds) |
| `weather.humidity` | `int` | Relative humidity (0–100%) |
| `weather.temperature` | `int` | Temperature in Fahrenheit |
| `weather.wind_speed` | `int` | Wind speed in km/h |

Messages are wrapped in an **Envelope** before publishing to Kafka:

```json
{
  "version": "1.0",
  "source": "station-1",
  "session_id": "1721488000000",
  "sent_at": 1721488320,
  "payload": { /* original message */ }
}
```

---

## Profiling with JFR

The Kubernetes deployment automatically enables Java Flight Recorder on the Central Station:

```bash
# JFR is configured via JAVA_TOOL_OPTIONS in the K8s manifest
# Recording runs for 60 seconds and captures:
#   - File I/O operations (read/write)
#   - Socket I/O operations
#   - GC pauses and durations
#   - Memory allocation hotspots

# After the recording, copy the .jfr file from the pod:
kubectl cp central-station-<pod>:/data/profile.jfr ./profile.jfr

# Analyze with JDK Mission Control (JMC)
jmc -open profile.jfr
```

---

## License

This project is licensed under the [MIT License](LICENSE).

---

<div align="center">

**Built as part of the Designing Data-Intensive Applications (DDIA) course**
**Alexandria University · Faculty of Engineering · CSE Department**

</div>
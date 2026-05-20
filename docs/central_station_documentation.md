# Central Station — Technical Documentation

> **Audience:** Team engineers working on the Weather-Stations-Monitoring project  
> **Author:** Senior Engineer — code walkthrough & next-steps guide  
> **Last Updated:** 2026-05-19

---

## 1. What Is the Central Station?

The central-station is the **heart of the entire pipeline**. It is the single service that:

1. **Consumes** weather messages from Kafka (produced by 10 weather-station pods).
2. **Indexes the latest reading** per station in a custom **Bitcask Riak** key-value store.
3. **Archives every message** to Parquet files for historical analysis (ElasticSearch / Kibana).
4. **Detects rain events** via a Kafka Processor (humidity > 70%).
5. **Exposes an HTTP API** so the `bitcask_client.sh` can query the store.

```mermaid
flowchart LR
    WS1["Weather Station 1"] -- Kafka --> CS["Central Station"]
    WS2["Weather Station 2"] -- Kafka --> CS
    WSn["Weather Station N"] -- Kafka --> CS
    CS -- "put(stationId, json)" --> BC["Bitcask Riak Engine"]
    CS -- "batch write" --> PQ["Parquet Archiver"]
    CS -- "humidity > 70%" --> RP["Rain Trigger Topic"]
    CLI["bitcask_client.sh"] -- "HTTP" --> API["BitCask Server API"]
    API -- "get / getAll" --> BC
```

---

## 2. Directory Structure

```
central-station/
├── Dockerfile                         # (empty — TODO)
├── pom.xml                            # Maven config: kafka-clients 3.4, kafka-streams 3.4
└── src/main/java/com/central/station/
    ├── CentralStationApp.java         # (empty — main entry point, TODO)
    ├── api/
    │   └── BitCaskServer.java         # (empty — HTTP endpoints, TODO)
    ├── archiver/
    │   └── ParquetArchiver.java       # (empty — Parquet batch writer, TODO)
    ├── kafka/
    │   └── RainingTriggerProcessor.java # (empty — Kafka Processor, TODO)
    └── bitcask/                       # ★ CORE — the Bitcask storage engine
        ├── BitCaskRiak.java           # Façade: put/get, segment rotation
        ├── keydir.java                # In-memory hash index (ConcurrentHashMap)
        ├── keydirEntry.java           # Record: fileId, valueSize, valuePos, timestamp
        ├── segment.java               # Single append-only data file (RandomAccessFile)
        ├── dataFileEntry.java         # Record: on-disk row representation
        ├── hintFileEntry.java         # Record: hint file row (for fast recovery)
        └── DatabaseException.java     # Unchecked wrapper for I/O failures
```

> [!IMPORTANT]
> Files marked **(empty — TODO)** are stub placeholders. The only implemented subsystem so far is the **bitcask/** package.

---

## 3. Bitcask Engine — Deep Dive

### 3.1 Core Concept

Bitcask is a **log-structured, append-only** key-value store. It keeps **all keys in RAM** (the keydir) and all values **on disk** in segment files. This gives O(1) lookups with a single disk seek per read.

```mermaid
flowchart TB
    subgraph RAM ["In-Memory (keydir)"]
        K1["station_1 → {fileId=0, pos=128, size=64, ts=...}"]
        K2["station_2 → {fileId=0, pos=256, size=72, ts=...}"]
        K3["station_3 → {fileId=1, pos=0, size=68, ts=...}"]
    end
    subgraph DISK ["On-Disk Segments"]
        S0["segment_00000.dat"]
        S1["segment_00001.dat"]
    end
    K1 -->|seek to pos 128| S0
    K2 -->|seek to pos 256| S0
    K3 -->|seek to pos 0| S1
```

### 3.2 On-Disk Binary Format (Data File)

Every record appended to a segment file has this exact byte layout:

```
┌──────────────┬──────────────┬──────────────┬───────────┬───────────┐
│  timestamp   │   keySize    │  valueSize   │    key    │   value   │
│   8 bytes    │   4 bytes    │   4 bytes    │  N bytes  │  M bytes  │
│   (long)     │   (int)      │   (int)      │  (bytes)  │  (bytes)  │
└──────────────┴──────────────┴──────────────┴───────────┴───────────┘
                     Total = 16 + keySize + valueSize
```

This is serialized in [segment.java → serialize()](file:///home/ziademad/DDIA/Weather-Stations-Monitoring/central-station/src/main/java/com/central/station/bitcask/segment.java#L42-L53) using a `ByteBuffer`.

### 3.3 Class-by-Class Breakdown

---

#### 3.3.1 `keydirEntry` — [source](file:///home/ziademad/DDIA/Weather-Stations-Monitoring/central-station/src/main/java/com/central/station/bitcask/keydirEntry.java)

```java
public record keydirEntry(int fileId, int valueSize, long valuePos, long timestamp) {}
```

A **Java 16 record** — immutable value object. It stores the "coordinates" needed to locate a value on disk:

| Field       | Type   | Purpose                                        |
|-------------|--------|-------------------------------------------------|
| `fileId`    | `int`  | Which segment file contains this value           |
| `valueSize` | `int`  | How many bytes to read                           |
| `valuePos`  | `long` | Byte offset in the segment where value starts    |
| `timestamp` | `long` | Write timestamp (epoch millis), used for conflict resolution |

---

#### 3.3.2 `dataFileEntry` — [source](file:///home/ziademad/DDIA/Weather-Stations-Monitoring/central-station/src/main/java/com/central/station/bitcask/dataFileEntry.java)

```java
public record dataFileEntry(long timestamp, int keySize, int valueSize, byte[] key, byte[] value) {}
```

A transient in-memory representation of one row **before** it is serialized and appended to a segment. It mirrors the on-disk binary format exactly.

---

#### 3.3.3 `hintFileEntry` — [source](file:///home/ziademad/DDIA/Weather-Stations-Monitoring/central-station/src/main/java/com/central/station/bitcask/hintFileEntry.java)

```java
public record hintFileEntry(int valueSize, long valuePos, long timestamp, int keySize, byte[] key) {}
```

This record defines the schema for hint files but **is not yet wired into any read/write logic** — see Section 5 for implementation guidance.

---

#### 3.3.4 `keydir` — [source](file:///home/ziademad/DDIA/Weather-Stations-Monitoring/central-station/src/main/java/com/central/station/bitcask/keydir.java)

```java
public class keydir {
    private final ConcurrentHashMap<String, keydirEntry> map = new ConcurrentHashMap<>();
    // get(key), put(key, entry)
}
```

The **in-memory hash index**. Every key that exists in Bitcask has exactly one entry here pointing to its latest value on disk. The use of `ConcurrentHashMap` is correct for multi-reader safety, though writes are already serialized by the `synchronized` blocks in `BitCaskRiak`.

> [!NOTE]
> The class has placeholder comments for `update` (compaction) and `timestamp check` methods — these need to be implemented. See Section 5.

---

#### 3.3.5 `segment` — [source](file:///home/ziademad/DDIA/Weather-Stations-Monitoring/central-station/src/main/java/com/central/station/bitcask/segment.java)

This is the **physical file wrapper** around a single `segment_XXXXX.dat` file.

**Key Methods:**

| Method | What it does |
|--------|-------------|
| `append(dataFileEntry)` | Seeks to end-of-file, serializes the entry, writes bytes, returns a `keydirEntry` |
| `readValue(keydirEntry)` | Seeks to `valuePos`, reads `valueSize` bytes, returns the raw value |
| `serialize(dataFileEntry)` | Packs the record into `[timestamp|keySize|valueSize|key|value]` using `ByteBuffer` |
| `getSize()` | Returns current file length (used to check against `maxSegmentSize`) |
| `close()` | Closes the underlying `RandomAccessFile` |

> [!WARNING]
> **Bug in `append()`:** The `valuePos` calculation on line 26 is:
> ```java
> long valuePos = currentlength + 8 + entry.keySize() + entry.valueSize();
> ```
> This is **incorrect**. The value starts after `timestamp(8) + keySize(4) + valueSize(4) + key(N)` bytes from `currentlength`. The correct formula is:
> ```java
> long valuePos = currentlength + 8 + 4 + 4 + entry.keySize();
> // i.e., currentlength + 16 + entry.keySize()
> ```
> Also, the `keydirEntry` constructor passes `entry.keySize()` as the `valueSize` parameter — it should be `entry.valueSize()`.  
> **Fix this before testing reads.**

---

#### 3.3.6 `BitCaskRiak` — [source](file:///home/ziademad/DDIA/Weather-Stations-Monitoring/central-station/src/main/java/com/central/station/bitcask/BitCaskRiak.java)

The **façade** — the single public API the rest of the application uses.

**State:**

| Field | Type | Purpose |
|-------|------|---------|
| `keyDirectory` | `keydir` | The in-memory hash index |
| `maxSegmentSize` | `int` | 10 MB — triggers rotation |
| `latestFileId` | `int` | Auto-incrementing segment counter |
| `segments` | `ConcurrentHashMap<Integer, segment>` | All open segment handles |
| `ActiveSegment` | `segment` | The currently writable segment |
| `storageDir` | `File` | `./data/` |
| `compactionDir` | `File` | `./compaction/` — reserved but unused |

**Write Path (`put`):**

```mermaid
sequenceDiagram
    participant App as CentralStationApp
    participant BC as BitCaskRiak
    participant Seg as ActiveSegment
    participant KD as keydir

    App->>BC: put("station_3", valueBytes)
    BC->>BC: Check segment size
    alt Segment full (>10MB)
        BC->>Seg: close()
        BC->>BC: latestFileId++
        BC->>Seg: new segment(...)
    end
    BC->>Seg: append(dataFileEntry)
    Seg-->>BC: keydirEntry{fileId, valueSize, valuePos, ts}
    BC->>KD: put("station_3", keydirEntry)
```

**Read Path (`get`):**

```mermaid
sequenceDiagram
    participant App as CentralStationApp
    participant BC as BitCaskRiak
    participant KD as keydir
    participant Seg as segment

    App->>BC: get("station_3")
    BC->>KD: get("station_3")
    KD-->>BC: keydirEntry{fileId=1, pos=128, size=64}
    BC->>Seg: readValue(keydirEntry)
    Seg-->>BC: byte[] value
    BC-->>App: value
```

---

#### 3.3.7 `DatabaseException` — [source](file:///home/ziademad/DDIA/Weather-Stations-Monitoring/central-station/src/main/java/com/central/station/bitcask/DatabaseException.java)

An **unchecked** (RuntimeException) wrapper so callers don't need explicit try-catch. Used in both `put` and `get` to wrap `IOException`.

---

## 4. Concurrency Model

| Concern | Current Design |
|---------|---------------|
| **Writes** | `BitCaskRiak.put()` is `synchronized` — only one writer at a time. This is correct for Bitcask (single-writer model). |
| **Reads** | `BitCaskRiak.get()` is also `synchronized` — **this can be relaxed**. Bitcask allows lock-free reads since old segments are immutable and the keydir uses `ConcurrentHashMap`. |
| **Segment append** | `segment.append()` is `synchronized` — correct, but redundant when `put()` already holds the lock. |
| **keydir** | Uses `ConcurrentHashMap` — thread-safe for concurrent readers, but writes are serialized externally. |

> [!TIP]
> **Performance win**: Change `get()` to **not** be synchronized. Reads only touch immutable segments and the `ConcurrentHashMap`, both of which are already thread-safe. This will unblock the `--perf --clients=100` benchmark.

---

## 5. Next Steps — What the Team Needs to Build

### 5.1 🔴 Compaction (Required)

**What:** Merge old segment files, discarding stale (overwritten) key-value pairs so disk usage doesn't grow unboundedly.

**Design guidance:**

```mermaid
flowchart LR
    subgraph Before
        S0["seg_0: A=1, B=2, A=3"]
        S1["seg_1: C=4, B=5"]
    end
    subgraph After
        SC["compacted_seg: A=3, B=5, C=4"]
    end
    Before --> Compact["Compaction Thread"]
    Compact --> After
```

**Implementation steps:**

1. **Add a `getAllKeys()` method** to `keydir` that returns a snapshot of all current entries.
2. **Create a `CompactionWorker` class** (in `bitcask/` package):
   - Iterate over all *inactive* segments (every segment except `ActiveSegment`).
   - For each key in those segments, check the keydir: if the keydir still points to this segment+offset, copy the entry to a new compacted segment file; otherwise skip it (stale entry).
   - Write the compacted segment to `compactionDir` first, then atomically swap it in.
3. **Update the keydir** entries to point to the new compacted segment.
4. **Delete old segments** only after the keydir is fully updated.
5. **Schedule it**: Use `ScheduledExecutorService` with a configurable interval (e.g., every 5 minutes).

> [!CAUTION]
> Compaction must **never touch the ActiveSegment** — it is being written to. Only compact closed/immutable segments. The project spec says: *"Compaction should be scheduled to run over the segment files to avoid disrupting active readers."*

**Suggested keydir additions:**

```java
// In keydir.java:
public Map<String, keydirEntry> snapshot() {
    return new HashMap<>(map);  // safe copy for compaction
}

public void updateIfNewer(String key, keydirEntry newEntry) {
    map.compute(key, (k, existing) -> {
        if (existing == null || newEntry.timestamp() >= existing.timestamp()) {
            return newEntry;
        }
        return existing;
    });
}
```

---

### 5.2 🔴 Hint Files (Required)

**What:** A sidecar file for each segment that contains only key metadata (no values). Used during **crash recovery** to rebuild the keydir without scanning every data record.

**Why it matters:** Without hint files, recovery scans every byte of every segment file to rebuild the keydir. With hint files, we read only the small hint files — orders of magnitude faster.

**Hint file binary format (suggested):**

```
┌──────────────┬──────────────┬──────────────┬──────────────┬───────────┐
│  timestamp   │   keySize    │  valueSize   │  valuePos    │    key    │
│   8 bytes    │   4 bytes    │   4 bytes    │   8 bytes    │  N bytes  │
│   (long)     │   (int)      │   (int)      │   (long)     │  (bytes)  │
└──────────────┴──────────────┴──────────────┴──────────────┴───────────┘
                     Total = 24 + keySize
```

**Implementation steps:**

1. **Each segment gets a companion hint file**: `segment_00001.dat` → `segment_00001.hint`
2. **On every `append()`**, also append a hint record to the hint file (same fileId).
3. **On startup**, add a `recover()` method to `BitCaskRiak`:
   - Scan the `storageDir` for `.hint` files (sorted by fileId).
   - For each hint file, read all hint entries and populate the keydir.
   - If a hint file is missing for a segment, fall back to scanning the `.dat` file.
4. **During compaction**, generate new hint files for the compacted segments.

**Suggested additions to `segment.java`:**

```java
private RandomAccessFile hintRaf;  // opened alongside data file

public void appendHint(hintFileEntry entry) throws IOException {
    byte[] serialized = serializeHint(entry);
    hintRaf.seek(hintRaf.length());
    hintRaf.write(serialized);
}
```

---

### 5.3 🟡 Startup Recovery (Depends on 5.2)

Add a `recover()` method to `BitCaskRiak` constructor:

```java
private void recover() throws IOException {
    File[] hintFiles = storageDir.listFiles((dir, name) -> name.endsWith(".hint"));
    if (hintFiles == null) return;
    Arrays.sort(hintFiles);
    for (File hintFile : hintFiles) {
        int fileId = parseFileId(hintFile.getName());
        // Read all hint entries → populate keydir
        // Open corresponding .dat segment → add to segments map
    }
    // Set latestFileId to max fileId found + 1
    // Open new ActiveSegment for writes
}
```

---

### 5.4 🟡 Stubs That Need Implementation

| File | Priority | What to build |
|------|----------|---------------|
| `CentralStationApp.java` | 🔴 High | Main method: init Kafka consumer, init BitCaskRiak, init ParquetArchiver, start BitCaskServer |
| `BitCaskServer.java` | 🔴 High | HTTP server (e.g., `com.sun.net.httpserver.HttpServer`) with endpoints: `GET /keys` (all), `GET /key/{id}` (single) |
| `RainingTriggerProcessor.java` | 🟡 Medium | Kafka Processor API: parse JSON, check `humidity > 70`, forward to rain topic |
| `ParquetArchiver.java` | 🟡 Medium | Batch 10K records, write Parquet files partitioned by time + station_id |
| `Dockerfile` | 🟢 Low | Multi-stage build: Maven build → JRE runtime image |
| `bitcask_client.sh` | 🟢 Low | Shell script with `--view-all`, `--view --key=X`, `--perf --clients=N` |

---

## 6. Architecture Diagram — Full System

```mermaid
flowchart TB
    subgraph K8s Cluster
        subgraph Weather Stations
            WS1["Station 1"]
            WS2["Station 2"]
            WSn["Station N (×10)"]
        end

        subgraph Kafka
            ZK["Zookeeper"]
            KB["Kafka Broker"]
            WT["weather-topic"]
            RT["rain-alerts-topic"]
        end

        subgraph Central Station
            KConsumer["Kafka Consumer"]
            RainProc["Rain Trigger Processor"]
            BCEngine["Bitcask Riak Engine"]
            PArchiver["Parquet Archiver"]
            APIServer["BitCask HTTP Server"]
        end

        subgraph Storage ["Shared PV"]
            DataDir["data/ (segments)"]
            CompDir["compaction/"]
            PQDir["parquet/"]
        end

        subgraph Analytics
            ES["ElasticSearch"]
            KIB["Kibana"]
        end
    end

    CLI["bitcask_client.sh"]

    WS1 & WS2 & WSn -->|produce| WT
    WT -->|consume| KConsumer
    KConsumer --> BCEngine
    KConsumer --> PArchiver
    KConsumer --> RainProc
    RainProc -->|humidity > 70%| RT
    BCEngine --> DataDir
    BCEngine --> CompDir
    PArchiver --> PQDir
    PQDir --> ES --> KIB
    CLI -->|HTTP| APIServer
    APIServer --> BCEngine
```

---

## 7. Quick Reference — How to Build & Run

```bash
# From project root
mvn clean package -pl central-station -am

# Run (once CentralStationApp.java is implemented)
java -jar central-station/target/central-station-1.0-SNAPSHOT.jar

# Profile with JFR (required deliverable)
java -XX:StartFlightRecording=duration=60s,filename=recording.jfr \
     -jar central-station/target/central-station-1.0-SNAPSHOT.jar
```

---

## 8. Summary for the Team

| What's Done | What's Next |
|-------------|------------|
| ✅ Bitcask data model (records, entries) | 🔴 Fix the `segment.append()` bug |
| ✅ In-memory keydir with ConcurrentHashMap | 🔴 Implement hint file write + recovery |
| ✅ Segment rotation at 10MB | 🔴 Implement compaction worker |
| ✅ Append-only writes + random-access reads | 🟡 Build CentralStationApp main loop |
| ✅ Error handling with DatabaseException | 🟡 Build BitCaskServer HTTP API |
| ✅ Directory structure and Maven config | 🟡 Build RainingTriggerProcessor |
| | 🟡 Build ParquetArchiver |
| | 🟢 Write Dockerfile + bitcask_client.sh |
| | 🟢 Relax `get()` synchronization |

> [!TIP]
> **Recommended work order:** Fix the bug → Hint files → Recovery → Compaction → API server → Client → Kafka integration → Parquet → Docker. This order lets you validate each layer before building on top of it.

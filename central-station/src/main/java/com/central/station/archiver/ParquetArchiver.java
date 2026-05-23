package com.central.station.archiver;

import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;

import org.duckdb.DuckDBAppender;
import org.duckdb.DuckDBConnection;

public class ParquetArchiver {

    private Connection connection;
    private int recordCounter = 0;
    private final int MAX_BATCH_SIZE = 100;
    private long batchStartTime = 0;
    private final long MAX_BATCH_TIME_MS = 30 * 1000;
    private final String PARQUET_BASE_PATH;

    public ParquetArchiver(String parquetBasePath) {
        this.PARQUET_BASE_PATH = parquetBasePath;
        try {
            Class.forName("org.duckdb.DuckDBDriver");
            connection = DriverManager.getConnection("jdbc:duckdb:");
            initializeStagingTable();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void initializeStagingTable() throws Exception {
        String createTableSQL = "CREATE TABLE staging_weather ("
                + "s_no BIGINT, "
                + "station_id BIGINT, "
                + "timestamp BIGINT, "
                + "temperature DOUBLE, "
                + "battery_status VARCHAR, "
                + "humidity DOUBLE, "
                + "year INT, "
                + "month INT, "
                + "day INT"
                + ")";
        connection.createStatement().execute(createTableSQL);
    }

    public synchronized Boolean processRecord(long s_no, long stationId, long timestampSeconds, double temperature, double humidity,
            String batteryStatus) throws Exception {
        if (recordCounter == 0) {
            this.batchStartTime = System.currentTimeMillis();
        }

        Instant instant = Instant.ofEpochSecond(timestampSeconds);
        ZonedDateTime dateTime = instant.atZone(ZoneOffset.UTC);

        int year = dateTime.getYear();
        int month = dateTime.getMonthValue();
        int day = dateTime.getDayOfMonth();

        insertIntoStaging(s_no, stationId, timestampSeconds, temperature, batteryStatus, humidity, year, month, day);
        recordCounter++;

        long remainingTime = MAX_BATCH_TIME_MS - (System.currentTimeMillis() - batchStartTime);
        if (recordCounter >= MAX_BATCH_SIZE || remainingTime <= 0) {
            flushToParquet();
            clearStagingTable();
            recordCounter = 0;
            this.batchStartTime = 0;
            return true;
        }
        return false;
    }

    private void insertIntoStaging(long s_no, long stationId, long timestamp, double temperature,
            String batteryStatus, double humidity, int year, int month, int day) throws Exception {
        try (DuckDBAppender appender = ((DuckDBConnection) connection).createAppender(DuckDBConnection.DEFAULT_SCHEMA,
                "staging_weather")) {

            appender.beginRow();
            appender.append(s_no);
            appender.append(stationId);
            appender.append(timestamp);
            appender.append(temperature);
            appender.append(batteryStatus);
            appender.append(humidity);
            appender.append(year);
            appender.append(month);
            appender.append(day);
            appender.endRow();
        }
    }

    private void flushToParquet() throws Exception {
        String exportSQL = "COPY staging_weather TO '" + PARQUET_BASE_PATH + "' "
                + "(FORMAT PARQUET, PARTITION_BY (year, month, day, station_id), APPEND)";
        connection.createStatement().execute(exportSQL);
    }

    private void clearStagingTable() throws Exception {
        connection.createStatement().execute("TRUNCATE TABLE staging_weather");
    }

}

/*
 * ParquetArchiver
 * Step 1: Initialize the Staging Environment
 * 
 * Establish the Connection: Open an embedded connection to DuckDB. For this
 * pipeline, configure it as an in-memory database instance. This ensures that
 * the staging table lives purely in RAM for maximum speed and automatically
 * disappears if the application shuts down.
 * 
 * Define the Schema: Execute a table creation command. The table must contain
 * columns for all your raw weather metrics (temperature, humidity, timestamp,
 * station ID).
 * 
 * Add Virtual Partition Columns: Crucially, your table must also include
 * dedicated columns for Year, Month, and Day. Even though your IoT device
 * doesn't send these explicitly, DuckDB needs them to execute the folder
 * partitioning later.
 * 
 * Step 2: The Ingestion Loop & Enrichment
 * 
 * Listen to Kafka: Your central consumer thread continuously pulls weather
 * status messages off the Kafka topic.
 * 
 * Enrich the Data: For every incoming JSON payload, parse the metrics. Look at
 * the timestamp field, extract the calendar attributes, and populate those
 * virtual columns (e.g., timestamp 1716163200 becomes Year 2026, Month 05, Day
 * 20).
 * 
 * Stage the Record: Stream these enriched fields directly into your DuckDB
 * in-memory staging table. (Tip: Use the database's native high-speed ingestion
 * API or a parameterized bulk insert to minimize CPU overhead).
 * 
 * Step 3: Track the Dual-Trigger Thresholds
 * 
 * To satisfy the project requirements while staying resilient, your consumer
 * loop must maintain two internal tracking variables: a Record Counter and a
 * Timestamp Clock.
 * 
 * Increment your counter by 1 for every record successfully pushed into the
 * staging table.
 * 
 * Start your clock when the very first record of a new batch arrives.
 * 
 * Continually evaluate if the counter has hit 10,000, OR if your timer shows
 * that 5 minutes have elapsed since the current batch started.
 * 
 * Step 4: Execute the Partitioned Export
 * 
 * The moment either trigger condition is met, halt ingestion briefly to flush
 * the data:
 * 
 * Trigger the Export Instruction: Invoke the database's native data-export
 * command. You will configure this command with three key parameters:
 * 
 * Specify the export format as Parquet.
 * 
 * Provide the base file system directory path where your archive should live.
 * 
 * Pass an explicit partitioning directive telling the engine to split the data
 * by Year, Month, Day, and Station ID (in that exact hierarchical order).
 * 
 * The Magic Under the Hood: DuckDB will instantly freeze the in-memory data,
 * group it by those four parameters, dynamically auto-generate the nested
 * Hive-style folder structures on your hard drive, and write heavily
 * compressed, optimized Parquet files into those folders.
 * 
 * Step 5: Purge and Reset
 * 
 * Clear the Staging Pad: Run a truncation command on your in-memory table. This
 * instantly drops the 10,000 processed rows out of RAM, completely freeing up
 * your server's memory footprint.
 * 
 * Reset the State: Clear your record counter back to zero and reset your batch
 * timer.
 * 
 * Resume: Allow your Kafka consumer loop to begin accepting the next wave of
 * streaming data.
 * 
 * 
 * 
 */

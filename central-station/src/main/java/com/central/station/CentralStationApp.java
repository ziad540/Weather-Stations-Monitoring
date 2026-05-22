package com.central.station;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import com.central.station.api.BitCaskServer;
import com.central.station.archiver.ParquetArchiver;
import com.central.station.bitcask.BitcaskRiak;
import com.central.station.sync.ElasticsearchSyncTask;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class CentralStationApp {

    public static void main(String[] args) throws Exception {
        System.out.println("--- Starting Central Station ---");

        ObjectMapper mapper = new ObjectMapper();

        // 1. Initialize Subsystems
        String parquetDir = System.getenv().getOrDefault("PARQUET_DIR", "parquet_output");
        String bitcaskDir = System.getenv().getOrDefault("BITCASK_DIR", "data");
        int apiPort = Integer.parseInt(System.getenv().getOrDefault("API_PORT", "8080"));

        ParquetArchiver archiver = new ParquetArchiver(parquetDir);
        BitcaskRiak engine = new BitcaskRiak(bitcaskDir);
        BitCaskServer apiServer = new BitCaskServer(engine, apiPort);
        apiServer.start();

        // 2. Schedule Elasticsearch sync task
        String esHost = System.getenv().getOrDefault("ELASTICSEARCH_HOST", "localhost");
        int esPort = Integer.parseInt(System.getenv().getOrDefault("ELASTICSEARCH_PORT", "9200"));

        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        scheduler.scheduleAtFixedRate(
                new ElasticsearchSyncTask(parquetDir, esHost, esPort),
                1, 1, TimeUnit.MINUTES
        );

        // 3. Thread Pool for our isolated Kafka Consumers
        ExecutorService consumerThreadPool = Executors.newFixedThreadPool(2);

        consumerThreadPool.submit(() -> runArchiverConsumer(archiver, mapper));
        consumerThreadPool.submit(() -> runBitcaskConsumer(engine, mapper));

        // Ensure graceful shutdown
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nShutting down Central Station...");
            scheduler.shutdown();
            consumerThreadPool.shutdownNow();
            apiServer.stop();
        }));
    }

    /**
     * Helper to create Kafka properties with a specific Group ID and MANUAL
     * commits.
     */
    private static Properties createConsumerProps(String groupId) {
        Properties props = new Properties();
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        props.put("bootstrap.servers", bootstrapServers);
        props.put("group.id", groupId);

        // Disable auto-commit so we can control it manually
        props.put("enable.auto.commit", "false");

        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("auto.offset.reset", "earliest");
        return props;
    }

    /**
     * THREAD 1: The Archiver Consumer
     */
    private static void runArchiverConsumer(ParquetArchiver archiver, ObjectMapper mapper) {
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(createConsumerProps("central-archiver-group"));
        consumer.subscribe(List.of("weather-readings"));

        boolean success = false;

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                if (records.isEmpty()) {
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode payload = mapper.readTree(record.value()).path("payload");
                        if (payload.isMissingNode()) {
                            continue;
                        }

                        long s_no = payload.get("s_no").asLong();

                        long stationId = payload.get("station_id").asLong();
                        long timestampSeconds = payload.get("status_timestamp").asLong();
                        String batteryStatus = payload.get("battery_status").asText();
                        JsonNode weather = payload.get("weather");

                        archiver.processRecord(
                                s_no,
                                stationId, timestampSeconds,
                                weather.get("temperature").asDouble(),
                                weather.get("humidity").asDouble(),
                                batteryStatus);
                        if (success) {
                            System.out.println("Batch archived to Parquet. Committing offsets...");
                            TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
                            OffsetAndMetadata offsetMeta = new OffsetAndMetadata(record.offset() + 1);
                            consumer.commitSync(Collections.singletonMap(topicPartition, offsetMeta));
                        }
                    } catch (Exception e) {
                        System.err.println("Archiver parse error: " + e.getMessage());
                    }
                }

            }
        } finally {
            consumer.close();
        }
    }

    /**
     * THREAD 2: The Bitcask Consumer
     */
    private static void runBitcaskConsumer(BitcaskRiak engine, ObjectMapper mapper) {
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(createConsumerProps("central-bitcask-group"));
        consumer.subscribe(List.of("weather-readings"));

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                if (records.isEmpty()) {
                    continue;
                }

                try {
                    for (ConsumerRecord<String, String> record : records) {
                        JsonNode payload = mapper.readTree(record.value()).path("payload");
                        if (payload.isMissingNode()) {
                            continue;
                        }

                        Long stationId = payload.get("station_id").asLong();
                        String bitcaskKey = "station_" + stationId;

                        // Write to the physical disk (and RAM)
                        engine.put(bitcaskKey, payload.toString().getBytes(StandardCharsets.UTF_8));
                    }

                    // BITCASK APPROACH 2: Batch Synchronous Commit
                    // Tells Kafka: "The disk flush succeeded for all records. Move the bookmark
                    // forward."
                    consumer.commitSync();

                } catch (Exception e) {
                    System.err.println("Bitcask batch failed. Offsets NOT committed. Error: " + e.getMessage());
                }
            }
        } finally {
            consumer.close();
        }
    }
}

package com.central.station;

import com.central.station.archiver.ParquetArchiver;
import com.central.station.sync.ElasticsearchSyncTask;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class CentralStationApp {

    public static void main(String[] args) {
        System.out.println("Starting Central Station Kafka Consumer...");
        
        ParquetArchiver archiver = new ParquetArchiver("parquet_output");
        ObjectMapper mapper = new ObjectMapper();

        // Schedule Elasticsearch sync task
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        ElasticsearchSyncTask syncTask = new ElasticsearchSyncTask("parquet_output", "localhost", 9200);
        scheduler.scheduleAtFixedRate(syncTask, 5, 5, TimeUnit.MINUTES);

        // Ensure graceful shutdown
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down scheduler...");
            scheduler.shutdown();
        }));


        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "central-archiver-group");
        props.put("enable.auto.commit", "false");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of("weather-readings"));

        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(100);

            for (ConsumerRecord<String, String> record : records) {
                try {
                    // The incoming record has an envelope. Parse the JSON.
                    JsonNode rootNode = mapper.readTree(record.value());
                    
                    // Extract the "payload" node
                    JsonNode payload = rootNode.path("payload");
                    if (payload.isMissingNode() || payload.isNull()) {
                        System.err.println("Warning: Missing payload in record: " + record.value());
                        continue;
                    }

                    // Extract the required fields from payload
                    String stationId = String.valueOf(payload.get("station_id").asInt());
                    long timestampSeconds = payload.get("status_timestamp").asLong();
                    String batteryStatus = payload.get("battery_status").asText();
                    
                    JsonNode weather = payload.get("weather");
                    double temperature = weather.get("temperature").asDouble();
                    double humidity = weather.get("humidity").asDouble();

                    // Send to archiver
                    archiver.processRecord(stationId, timestampSeconds, temperature, humidity, batteryStatus);
                    
                    // Optional: print log for debugging
                    System.out.printf("Archived data for station: %s at %d%n", stationId, timestampSeconds);

                } catch (Exception e) {
                    System.err.println("Error processing record: " + e.getMessage());
                    e.printStackTrace();
                }
            }
        }
    }
}

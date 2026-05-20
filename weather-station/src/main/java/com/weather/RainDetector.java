package com.weather;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import java.util.Properties;

public class RainDetector {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "rain-detector");
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,  //Serializer / Deserializer
                Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();
        ObjectMapper mapper = new ObjectMapper();

        KStream<String, String> readings = builder.stream("weather-readings");

        readings
                // IDEMPOTENT RECEIVER (Consumer-Side): Drop duplicate messages
                .filter((key, value) -> {
                    try {
                        JsonNode node = mapper.readTree(value);
                        String source = node.path("source").asText();
                        long stationId = node.path("payload").path("station_id").asLong();
                        long sequenceNumber = node.path("payload").path("s_no").asLong();
                        return IdempotentReceiver.isNew(source, stationId, sequenceNumber);
                    } catch (Exception e) {
                        System.err.println("Error checking message idempotency: " + e.getMessage());
                        return false;
                    }
                })
                // RAINING TRIGGER: Check if humidity > 70
                .filter((key, value) -> {
                    try {
                        JsonNode node = mapper.readTree(value);
                        int humidity = node.path("payload").path("weather").path("humidity").asInt();
                        return humidity > 70;
                    } catch (Exception e) {
                        return false;
                    }
                })
                .mapValues(value -> {
                    try {
                        JsonNode node = mapper.readTree(value);
                        String source  = node.path("source").asText();
                        long stationId = node.path("payload").path("station_id").asLong();
                        int humidity   = node.path("payload").path("weather").path("humidity").asInt();
                        return "{\"alert\":\"RAINING\","
                                + "\"station_id\":" + stationId + ","
                                + "\"source\":\""   + source    + "\","
                                + "\"humidity\":"   + humidity  + ","
                                + "\"timestamp\":"  + System.currentTimeMillis() / 1000L + "}";
                    } catch (Exception e) {
                        return value;
                    }
                })
                .to("rain-alerts");

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close)); //if close laptob this a safe way to stop (prevent corruption)

        System.out.println("Rain detector running... detecting humidity > 70%");
    }
}
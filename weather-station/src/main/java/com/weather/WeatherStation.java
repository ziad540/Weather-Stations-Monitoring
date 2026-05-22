package com.weather;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Random;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import com.fasterxml.jackson.databind.ObjectMapper;

public class WeatherStation {

    private final int stationId;
    private long sequenceNumber = 1;
    private final Random random = new Random();
    private final ObjectMapper mapper = new ObjectMapper();
    private final KafkaProducer<String, String> producer;

    private static final String TOPIC         = "weather-readings";
    private static final String DEAD_LETTER   = "dead-letters";
    private static final String INVALID_TOPIC = "invalid-messages";

    public WeatherStation(int stationId) {
        this.stationId = stationId;

        Properties props = new Properties();
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());

        // Tuned production-ready properties
        props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        props.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.setProperty(ProducerConfig.RETRIES_CONFIG, String.valueOf(Integer.MAX_VALUE));
        props.setProperty(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");

        this.producer = new KafkaProducer<>(props);
    }

    public String generateMessage() {
        // 10% drop rate
        if (random.nextDouble() < 0.10) return null;

        // Battery: 30% low, 40% medium, 30% high
        String battery;
        double r = random.nextDouble();
        if (r < 0.30)      battery = "low";
        else if (r < 0.70) battery = "medium";
        else               battery = "high";

        Map<String, Object> message = new LinkedHashMap<>();
        message.put("station_id", stationId);
        message.put("s_no", sequenceNumber++);
        message.put("battery_status", battery);
        message.put("status_timestamp", System.currentTimeMillis() / 1000L);

        Map<String, Object> weather = new LinkedHashMap<>();
        weather.put("humidity",    20 + random.nextInt(80));
        weather.put("temperature", 60 + random.nextInt(60));
        weather.put("wind_speed",  random.nextInt(50));
        message.put("weather", weather);

        try {
            return mapper.writeValueAsString(message);
        } catch (Exception e) {
            return null;
        }
    }

    private void sendToKafka(String topic, String message) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, String.valueOf(stationId), message);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                // Fallback infrastructure warning: Kafka broker connectivity error.
                // In production, log to fallback persistent storage instead of recursively calling the offline broker.
                System.err.println("INFRASTRUCTURE ERROR: Failed to produce to Kafka broker. "
                        + "Routing payload to local fallback logs: " + exception.getMessage()
                        + " | Payload: " + message);
            }
        });
    }

    public void run() throws Exception {
        System.out.println("Station " + stationId + " starting...");

        while (true) {
            String msg = generateMessage();

            if (msg == null) {
                System.out.println("Dropped message (station " + stationId + ")");
                Thread.sleep(1000);
                continue;
            }

            // INVALID MESSAGE CHANNEL: validate before sending due to format or logical bounds
            if (!MessageValidator.isValid(msg)) {
                System.out.println("Invalid message from station "
                        + stationId + ", routing to invalid-messages");
                sendToKafka(INVALID_TOPIC, msg);
                Thread.sleep(1000);
                continue;
            }

            // ENVELOPE WRAPPER: wrap message with metadata
            String wrapped = EnvelopeWrapper.wrap(msg, "station-" + stationId);

            // Send to main topic
            sendToKafka(TOPIC, wrapped);
            System.out.println("Station " + stationId + " sent: " + msg);

            // Simulate duplicate/retry: 5% chance of sending the same wrapped message again
            if (random.nextDouble() < 0.05) {
                System.out.println("Station " + stationId + " simulating duplicate network retry...");
                sendToKafka(TOPIC, wrapped);
            }

            Thread.sleep(1000);
        }
    }

    public static void main(String[] args) throws Exception {
        int stationId = args.length > 0 ? Integer.parseInt(args[0]) : 1;
        new WeatherStation(stationId).run();
    }
}
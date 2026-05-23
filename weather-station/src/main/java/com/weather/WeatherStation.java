package com.weather;

import java.net.InetAddress;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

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
    private final ScheduledExecutorService scheduler;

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
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "Station-" + stationId + "-Scheduler");
            t.setDaemon(true);
            return t;
        });
    }

    public String generateMessage() {
        // Increment s_no BEFORE the drop check so dropped messages
        // leave a detectable gap in the sequence numbers
        long currentSeqNo = sequenceNumber++;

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
        message.put("s_no", currentSeqNo);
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

    /**
     * Single tick of the station: generate one message, validate, wrap, and send.
     * Called every 1 second by the ScheduledExecutorService.
     */
    private void tick() {
        try {
            String msg = generateMessage();

            if (msg == null) {
                System.out.println("Dropped message (station " + stationId + ")");
                return;
            }

            // INVALID MESSAGE CHANNEL: validate before sending due to format or logical bounds
            if (!MessageValidator.isValid(msg)) {
                System.out.println("Invalid message from station "
                        + stationId + ", routing to invalid-messages");
                sendToKafka(INVALID_TOPIC, msg);
                return;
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
        } catch (Exception e) {
            System.err.println("Station " + stationId + " tick error: " + e.getMessage());
        }
    }

    /**
     * Starts the station with a fixed-rate 1-second scheduler and registers
     * a shutdown hook for graceful cleanup of the producer and scheduler.
     */
    public void start() {
        System.out.println("Station " + stationId + " starting (single-station-per-process mode)...");

        // Schedule the tick at a fixed 1-second rate (drift-resistant)
        scheduler.scheduleAtFixedRate(this::tick, 0, 1, TimeUnit.SECONDS);

        // Graceful shutdown: flush and close the Kafka producer, stop the scheduler
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Station " + stationId + " shutting down...");
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
            }
            producer.flush();
            producer.close();
            System.out.println("Station " + stationId + " shutdown complete.");
        }, "Station-" + stationId + "-ShutdownHook"));
    }

    /**
     * Derives the station ID from the pod hostname in a K8s StatefulSet.
     * StatefulSet pods are named {@code <statefulset>-<ordinal>} (e.g. weather-station-0).
     * We extract the trailing ordinal and add 1 to produce station IDs 1–10.
     * Falls back to 1 if the hostname doesn't match the expected pattern.
     */
    private static int resolveStationIdFromHostname() {
        try {
            String hostname = InetAddress.getLocalHost().getHostName();
            int lastDash = hostname.lastIndexOf('-');
            if (lastDash >= 0 && lastDash < hostname.length() - 1) {
                int ordinal = Integer.parseInt(hostname.substring(lastDash + 1));
                int id = ordinal + 1; // ordinals are 0-based, station IDs are 1-based
                System.out.println("Resolved station ID " + id + " from hostname '" + hostname + "'");
                return id;
            }
        } catch (Exception e) {
            System.err.println("Could not resolve station ID from hostname: " + e.getMessage());
        }
        System.out.println("Falling back to default station ID 1");
        return 1;
    }

    public static void main(String[] args) {
        int stationId = resolveStationIdFromHostname();

        WeatherStation station = new WeatherStation(stationId);
        station.start();

        // Keep the main thread alive (the scheduler runs on a daemon thread)
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            System.out.println("Main thread interrupted, exiting.");
        }
    }
}
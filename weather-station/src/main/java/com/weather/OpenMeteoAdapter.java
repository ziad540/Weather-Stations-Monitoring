//Channel Adapter.

package com.weather;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class OpenMeteoAdapter {

    // Real coordinates for 10 cities around the world
    private static final double[][] LOCATIONS = {
            {31.2001, 29.9187},  // Alexandria
            {30.0444, 31.2357},  // Cairo
            {51.5074, -0.1278},  // London
            {48.8566, 2.3522},   // Paris
            {40.7128, -74.0060}, // New York
            {35.6762, 139.6503}, // Tokyo
            {-33.8688, 151.2093},// Sydney
            {55.7558, 37.6173},  // Moscow
            {19.0760, 72.8777},  // Mumbai
            {-23.5505, -46.6333} // São Paulo
    };

    private static final String TOPIC = "weather-readings";
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<Integer, Long> sequenceNumbers = new HashMap<>();

    public OpenMeteoAdapter() {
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

    // Fetch real weather for one location
    private String fetchWeather(int stationId, double lat, double lon) throws Exception {
        String url = String.format(
                "https://api.open-meteo.com/v1/forecast" +
                        "?latitude=%.4f&longitude=%.4f" +
                        "&current=temperature_2m,relative_humidity_2m,wind_speed_10m" +
                        "&wind_speed_unit=kmh&temperature_unit=fahrenheit",
                lat, lon
        );

        try (CloseableHttpClient client = HttpClients.createDefault()) {
            HttpGet request = new HttpGet(url);
            String response = client.execute(request, httpResponse ->
                    EntityUtils.toString(httpResponse.getEntity())
            );

            JsonNode root = mapper.readTree(response); //7wl text to json
            JsonNode current = root.path("current");//get needed data only

            // Build message in same format as weather stations
            Map<String, Object> message = new LinkedHashMap<>();
            message.put("station_id", (long) stationId);
            long sNo = sequenceNumbers.getOrDefault(stationId, 0L) + 1;
            sequenceNumbers.put(stationId, sNo);
            message.put("s_no", sNo);
            message.put("battery_status", "high"); // real stations don't have battery
            message.put("status_timestamp", System.currentTimeMillis() / 1000L);

            Map<String, Object> weather = new LinkedHashMap<>();
            weather.put("humidity",
                    current.path("relative_humidity_2m").asInt());
            weather.put("temperature",
                    current.path("temperature_2m").asInt());
            weather.put("wind_speed",
                    current.path("wind_speed_10m").asInt());
            message.put("weather", weather);

            return mapper.writeValueAsString(message);
        }
    }

    // POLLING CONSUMER: poll API every 60 seconds
    public void start() {
        System.out.println("Open-Meteo Channel Adapter started...");
        System.out.println("Polling real weather data every 60 seconds");

        while (true) {
            System.out.println("--- Fetching real weather from Open-Meteo ---");

            for (int i = 0; i < LOCATIONS.length; i++) {
                int stationId = i + 1;
                try {
                    String msg = fetchWeather(stationId, //Polling Consumer pattern
                            LOCATIONS[i][0],
                            LOCATIONS[i][1]);

                    // Validate message
                    if (!MessageValidator.isValid(msg)) {
                        producer.send(new ProducerRecord<>(
                                "invalid-messages",
                                String.valueOf(stationId), msg));
                        continue;
                    }

                    // Wrap with envelope
                    String wrapped = EnvelopeWrapper.wrap(msg, "open-meteo");

                    // Send to Kafka
                    producer.send(new ProducerRecord<>(
                            TOPIC, String.valueOf(stationId), wrapped));

                    System.out.println("Real weather for station "
                            + stationId + ": " + msg);

                } catch (Exception e) {
                    // DEAD LETTER CHANNEL: on error send to dead-letters
                    System.err.println("Error fetching station "
                            + stationId + ": " + e.getMessage());
                    producer.send(new ProducerRecord<>(
                            "dead-letters",
                            String.valueOf(stationId),
                            "fetch-error: station " + stationId));
                }
            }

            // Wait 60 seconds before next poll
            try {
                System.out.println("Waiting 60 seconds before next poll...");
                Thread.sleep(60000);
            } catch (InterruptedException e) {
                break;
            }
        }
    }

    public static void main(String[] args) {
        new OpenMeteoAdapter().start();
    }
}
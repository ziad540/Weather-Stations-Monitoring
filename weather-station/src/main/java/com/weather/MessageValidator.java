package com.weather;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class MessageValidator {

    private static final ObjectMapper mapper = new ObjectMapper();

    public static boolean isValid(String message) {
        try {
            // Parse the raw message directly
            JsonNode node = mapper.readTree(message);

            // Check required fields exist and are not null
            if (node.path("station_id").isMissingNode()) return false;
            if (node.path("battery_status").isMissingNode()) return false;
            if (node.path("weather").isMissingNode()) return false;

            // Check weather fields
            JsonNode weather = node.path("weather");
            if (weather.path("humidity").isMissingNode()) return false;
            if (weather.path("temperature").isMissingNode()) return false;
            if (weather.path("wind_speed").isMissingNode()) return false;

            // Check value ranges make sense
            int humidity = weather.path("humidity").asInt();
            if (humidity < 0 || humidity > 100) return false;

            int temperature = weather.path("temperature").asInt();
            if (temperature < -100 || temperature > 150) return false;

            int windSpeed = weather.path("wind_speed").asInt();
            if (windSpeed < 0 || windSpeed > 250) return false;

            return true;

        } catch (Exception e) {
            return false;
        }
    }
}
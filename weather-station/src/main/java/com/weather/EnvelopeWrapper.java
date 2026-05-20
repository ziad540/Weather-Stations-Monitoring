package com.weather;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;

public class EnvelopeWrapper {

    private static final ObjectMapper mapper = new ObjectMapper();
    public static final String SESSION_ID = String.valueOf(System.currentTimeMillis());

    // Wraps a message with metadata envelope
    public static String wrap(String payload, String source) {
        try {
            Map<String, Object> envelope = new LinkedHashMap<>();
            envelope.put("version", "1.0");
            envelope.put("source", source);
            envelope.put("session_id", SESSION_ID);
            envelope.put("sent_at", System.currentTimeMillis() / 1000L);
            envelope.put("payload", mapper.readTree(payload));//convert string to JSON
            return mapper.writeValueAsString(envelope);//convert json to string to be puty in kafha
        } catch (Exception e) {
            return payload;
        }
    }

    // Unwraps envelope to get original payload
    public static String unwrap(String envelope) {
        try {
            return mapper.readTree(envelope)
                    .path("payload")
                    .toString();
        } catch (Exception e) {
            return envelope;
        }
    }
}
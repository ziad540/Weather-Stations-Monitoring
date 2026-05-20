package com.weather;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public class IdempotentReceiver {

    private static final int MAX_SIZE = 10000; //remeber last 10000 messaged

    private static final Map<String, Boolean> seenMessages =
            Collections.synchronizedMap(new LinkedHashMap<>() { // ecah message take order to prevent
                protected boolean removeEldestEntry(Map.Entry eldest) { // remove oldest one if 10000 reached
                    return size() > MAX_SIZE;
                }
            });

    // Returns true if message is NEW (not a duplicate) using source
    public static boolean isNew(String source, long stationId, long sequenceNumber) {
        String key = (source != null && !source.isEmpty() ? source : "unknown")
                + "-" + stationId + "-" + sequenceNumber;
        if (seenMessages.containsKey(key)) {
            System.out.println("Duplicate message ignored: " + key);
            return false;
        }
        seenMessages.put(key, true);
        return true;
    }

    // Legacy overload for backward compatibility
    public static boolean isNew(long stationId, long sequenceNumber) {
        return isNew(null, stationId, sequenceNumber);
    }
}
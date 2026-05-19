package com.central.station.bitcask;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;

public class BitCaskRiak {
    private final keydir keyDirectory;
    private final int maxSegmentSize;
    private int latestFileId;
    private final ConcurrentHashMap<Integer, segment> segments;
    private segment ActiveSegment;
    private final File storageDir;
    private final File compactionDir;

    public BitCaskRiak() {
        this.keyDirectory = new keydir();
        this.maxSegmentSize = 1024 * 1024 * 10; // Default to 10MB
        this.latestFileId = 0;
        this.segments = new ConcurrentHashMap<>();
        this.storageDir = new File("data");
        this.compactionDir = new File("compaction");
        if (!storageDir.exists()) {
            storageDir.mkdirs();
        }
        if (!compactionDir.exists()) {
            compactionDir.mkdirs();
        }
        try {
            this.ActiveSegment = new segment(storageDir, latestFileId, "segment_" + latestFileId + ".dat");
            segments.put(latestFileId, ActiveSegment);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }


    public synchronized void put(String key, byte[] value) {
        // Create a new data file entry
        long timestamp = System.currentTimeMillis();
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        int keySize = keyBytes.length;
        int valueSize = value.length;
        dataFileEntry entry = new dataFileEntry(timestamp, keySize, valueSize, keyBytes, value);
        // Append the entry to the current segment and get the keydir entry
        try {
            int ActiveSegmentSize = ActiveSegment.getSize();
            if (ActiveSegmentSize + 16 + keySize + valueSize > maxSegmentSize) {
                // If the current segment is full, create a new segment
                ActiveSegment.close();
                latestFileId++;
                ActiveSegment = new segment(storageDir, latestFileId, "segment_" + latestFileId + ".dat");
                segments.put(latestFileId, ActiveSegment);
            }
            keydirEntry kde = ActiveSegment.append(entry);
            keyDirectory.put(key, kde);
        } catch (IOException e) {
            throw new DatabaseException("Failed to write key '" + key + "' to the Bitcask engine.", e);
        }
    }

    public synchronized byte[] get(String key) {
        keydirEntry kde = keyDirectory.get(key);
        if (kde == null) {
            return null; // Key not found
        }
        segment segment = segments.get(kde.fileId());
        if (segment == null) {
            return null; // Segment not found
        }
        try{
            return segment.readValue(kde);
        }catch(IOException e){
            throw new DatabaseException("Failed to read key '" + key + "' from the Bitcask engine.", e);
        }
    }
}
package com.central.station.bitcask;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import com.central.station.bitcask.compaction.Compactor;
import com.central.station.bitcask.exception.BitcaskException;
import com.central.station.bitcask.format.RecordSerializer;
import com.central.station.bitcask.index.KeyDir;
import com.central.station.bitcask.model.DataRecord;
import com.central.station.bitcask.model.KeyDirEntry;
import com.central.station.bitcask.storage.Segment;
import com.central.station.bitcask.storage.SegmentManager;

public class BitcaskRiak {

    private final KeyDir keyDir;
    private final SegmentManager segmentManager;
    private final Path storageDir;
    private final long MAX_SEGMENT_SIZE = 1024 * 5; // 5 KB Threshold
    private final ScheduledExecutorService compactionScheduler;

    public BitcaskRiak(String dataDirectory) {
        this.keyDir = new KeyDir();
        this.storageDir = Paths.get(dataDirectory);

        try {
            // ensure storage directory exists before giving it to the manager
            if (!Files.exists(storageDir)) {
                Files.createDirectories(storageDir);
            }

            // manager handles finding/creating the active segment
            this.segmentManager = new SegmentManager(storageDir, MAX_SEGMENT_SIZE);

            // boot up recovery to rebuild the keydir from existing segment files on disk
            bootUpRecovery();

            // start the background thread so active readers not blocked
            this.compactionScheduler = Executors.newSingleThreadScheduledExecutor();
            // compaction every 1 minute
            this.compactionScheduler.scheduleAtFixedRate(new Compactor(segmentManager, keyDir, storageDir), 1, 1, TimeUnit.MINUTES);

        } catch (IOException e) {
            throw new BitcaskException("Failed to initialize Bitcask Engine.", e);
        }

    }

    private void bootUpRecovery() throws IOException {
        System.out.println("Starting Bitcask crash recovery...");
        for (Segment segment : segmentManager.getAllSegmentsOrdered()) {
            // recover use hint file if exists
            segment.recoverFromHint(keyDir);
        }
        System.out.println("Recovery complete. Engine ready.");
    }

    // synchronized to ensure only one writer aat a time
    public synchronized void put(String key, byte[] value) {
        try {
            long timestamp = System.currentTimeMillis();
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);

            // first check if we need to roll over before write
            long recordSize = RecordSerializer.DATA_HEADER_SIZE + keyBytes.length + value.length;
            segmentManager.rollOverIfNeeded(recordSize);

            //write to active segment
            DataRecord record = new DataRecord(timestamp, keyBytes.length, value.length, keyBytes, value);
            KeyDirEntry entry = segmentManager.getActiveSegment().append(record);

            // update RAM 
            keyDir.put(key, entry);

        } catch (IOException e) {
            throw new BitcaskException("Failed to write key '" + key + "'", e);
        }
    }

    public synchronized byte[] get(String key) {
        // 1. Check RAM
        KeyDirEntry entry = keyDir.get(key);
        if (entry == null) {
            return null; // Key does not exist
        }
        Segment targetSegment = segmentManager.getSegment(entry.fileId());
        if (targetSegment == null) {
            return null; // Segment file missing (should not happen if recovery is correct)
        }
        // 2. Fetch from Disk
        try {
            return targetSegment.readValue(entry.valuePos(), entry.valueSize());
        } catch (IOException e) {
            throw new BitcaskException("Failed to read key '" + key + "'", e);
        }
    }

    public void close() {
        compactionScheduler.shutdown();
    }

    public java.util.Set<String> getAllKeys() {
        return keyDir.getKeys();
    }

}

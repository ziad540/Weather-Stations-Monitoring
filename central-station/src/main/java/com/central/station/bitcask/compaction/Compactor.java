package com.central.station.bitcask.compaction;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import com.central.station.bitcask.format.RecordSerializer;
import com.central.station.bitcask.index.KeyDir;
import com.central.station.bitcask.model.DataRecord;
import com.central.station.bitcask.model.HintRecord;
import com.central.station.bitcask.model.KeyDirEntry;
import com.central.station.bitcask.storage.Segment;
import com.central.station.bitcask.storage.SegmentManager;

public class Compactor implements Runnable {

    private final SegmentManager segmentManager;
    private final KeyDir keyDir;
    private final Path storageDir;

    public Compactor(SegmentManager segmentManager, KeyDir keyDir, Path storageDir) {
        this.segmentManager = segmentManager;
        this.keyDir = keyDir;
        this.storageDir = storageDir;
    }

    @Override
    public void run() {
        try {
            // 1. Get old segments (exclude the active writer)
            List<Segment> immutableSegments = segmentManager.getImmutableSegments();
            if (immutableSegments.isEmpty()) {
                return;
            }

            System.out.println("Compaction started on " + immutableSegments.size() + " segments...");

            // 2. Create a new active segment specifically for our compacted data
            Segment compactedSegment = segmentManager.createNewSegment();

            // 3. Open a Hint File matching the new compacted segment
            Path hintFilePath = storageDir.resolve(String.format("segment_%05d.hint", compactedSegment.getFileId()));

            try (FileChannel hintChannel = FileChannel.open(hintFilePath, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {

                for (Segment oldSegment : immutableSegments) {
                    long currentPos = 0;
                    long fileSize = oldSegment.getSize();
                    ByteBuffer headerBuffer = ByteBuffer.allocate(RecordSerializer.DATA_HEADER_SIZE);

                    while (currentPos + RecordSerializer.DATA_HEADER_SIZE <= fileSize) {
                        headerBuffer.clear();
                        oldSegment.readRaw(headerBuffer, currentPos);
                        headerBuffer.flip();

                        long timestamp = headerBuffer.getLong();
                        int keySize = headerBuffer.getInt();
                        int valueSize = headerBuffer.getInt();

                        long keyPos = currentPos + RecordSerializer.DATA_HEADER_SIZE;
                        long valuePos = keyPos + keySize;
                        long nextRecordPos = valuePos + valueSize;

                        if (nextRecordPos > fileSize) {
                            break; // End of valid data
                        }
                        ByteBuffer keyBuffer = ByteBuffer.allocate(keySize);
                        oldSegment.readRaw(keyBuffer, keyPos);
                        String key = new String(keyBuffer.array(), StandardCharsets.UTF_8);

                        // Check RAM to see if THIS exact record is still the most recent version!
                        KeyDirEntry currentRamEntry = keyDir.get(key);
                        if (currentRamEntry != null
                                && currentRamEntry.fileId() == oldSegment.getFileId()
                                && currentRamEntry.valuePos() == valuePos) {

                            // It is valid! Read the value and copy it.
                            byte[] valueBytes = oldSegment.readValue(valuePos, valueSize);
                            DataRecord validRecord = new DataRecord(timestamp, keySize, valueSize, keyBuffer.array(), valueBytes);

                            // Append to compacted segment
                            KeyDirEntry newEntry = compactedSegment.append(validRecord);

                            // Write strictly coordinates to the Hint File
                            HintRecord hintRecord = new HintRecord(timestamp, keySize, valueSize, newEntry.valuePos(), keyBuffer.array());
                            hintChannel.write(ByteBuffer.wrap(RecordSerializer.serializeHintRecord(hintRecord)));

                            // Update RAM instantly so readers switch to the new file
                            keyDir.put(key, newEntry);
                        }
                        currentPos = nextRecordPos;
                    }
                }
            }

            // 4. Safely delete the old segments to free up disk space!
            for (Segment oldSegment : immutableSegments) {
                segmentManager.deleteSegment(oldSegment.getFileId());
            }

            System.out.println("Compaction complete. Reclaimed disk space.");

        } catch (IOException e) {
            System.err.println("Compaction failed: " + e.getMessage());
        }
    }
}

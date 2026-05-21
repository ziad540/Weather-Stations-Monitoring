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

// implement runnable for background compaction thread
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
        // get old segment (except the active one)
        List<Segment> immutableSegments = segmentManager.getImmutableSegments();
        if (immutableSegments.isEmpty()) {
            return; // no segments to compact
        }
        System.out.println("Compaction started on" + immutableSegments.size() + " segments.");

        try {
            // create new active segment for our compacted data
            Segment compactedSegment = segmentManager.createNewSegment();

            // open a hint file matching the new compacted segment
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

                        // end of valid data
                        if (nextRecordPos > fileSize) {
                            System.out.println("Warning: Corrupted tail detected in segment" + oldSegment.getFileId() + ". Skipping");
                            break;
                        }

                        ByteBuffer keyBuffer = ByteBuffer.allocate(keySize);
                        oldSegment.readRaw(keyBuffer, keyPos);
                        String key = new String(keyBuffer.array(), StandardCharsets.UTF_8);

                        // check if this record is still valid (not overwritten by newer record in other segment)
                        KeyDirEntry currentRamEntry = keyDir.get(key);
                        if (currentRamEntry != null
                                && currentRamEntry.fileId() == oldSegment.getFileId()
                                && currentRamEntry.valuePos() == valuePos) {

                            // valid record, copy to new segment and write hint
                            byte[] value = oldSegment.readValue(valuePos, valueSize);
                            DataRecord valiDataRecord = new DataRecord(timestamp, keySize, valueSize, keyBuffer.array(), value);

                            // append to new segment
                            KeyDirEntry newEntry = compactedSegment.append(valiDataRecord);

                            // write hint record
                            HintRecord hintRecord = new HintRecord(timestamp, keySize, valueSize, newEntry.valuePos(), keyBuffer.array());
                            hintChannel.write(ByteBuffer.wrap(RecordSerializer.serializeHintRecord(hintRecord)));

                            // update RAM to point to new location
                            keyDir.put(key, newEntry);
                        }
                        currentPos = nextRecordPos; // jump to next record
                    }
                }
            } catch (Exception e) {
                System.err.println("Compaction failed: " + e.getMessage());
            }
        } catch (IOException e) {
            System.err.println("Failed to create new segment for compaction: " + e.getMessage());
        }
    }
}

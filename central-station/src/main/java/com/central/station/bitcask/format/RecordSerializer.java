package com.central.station.bitcask.format;

import java.nio.ByteBuffer;

import com.central.station.bitcask.model.DataRecord;
import com.central.station.bitcask.model.HintRecord;

public class RecordSerializer {

    // 8 bytes (timestamp) + 4 bytes (key size) + 4 bytes (value size) = 16 bytes
    public static final int DATA_HEADER_SIZE = 16;

    // 8 bytes (timestamp) + 4 bytes (key size) + 4 bytes (value size) + 8 bytes (data file offset) = 24 bytes
    public static final int HINT_HEADER_SIZE = 24;

    // Serialize a standard data record for the append-only log
    public static byte[] serializeDataRecord(DataRecord record) {
        int totalSize = DATA_HEADER_SIZE + record.keySize() + record.valueSize();
        ByteBuffer buffer = ByteBuffer.allocate(totalSize);

        buffer.putLong(record.timestamp());
        buffer.putInt(record.keySize());
        buffer.putInt(record.valueSize());
        buffer.put(record.key());
        buffer.put(record.value());

        return buffer.array();
    }

    // Serialize a striped-down hint record for compaction/recovery
    public static byte[] serializeHintRecord(HintRecord record) {
        int totalSize = HINT_HEADER_SIZE + record.keySize();
        ByteBuffer buffer = ByteBuffer.allocate(totalSize);

        buffer.putLong(record.timestamp());
        buffer.putInt(record.keySize());
        buffer.putInt(record.valueSize());
        buffer.putLong(record.valuePos());
        buffer.put(record.key());

        return buffer.array();
    }

    public static long calculateValuePosition(long currentFileOffset, int keySize) {
        return currentFileOffset + DATA_HEADER_SIZE + keySize;
    }
}

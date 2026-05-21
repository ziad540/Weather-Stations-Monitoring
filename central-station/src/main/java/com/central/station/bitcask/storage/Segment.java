package com.central.station.bitcask.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import com.central.station.bitcask.format.RecordSerializer;
import com.central.station.bitcask.index.KeyDir;
import com.central.station.bitcask.model.DataRecord;
import com.central.station.bitcask.model.KeyDirEntry;

public class Segment {

    private final int fileId;
    private final FileChannel channel;
    private final Path filePath;

    public Segment(Path storageDir, int fileId) throws IOException {
        this.fileId = fileId;
        this.filePath = storageDir.resolve(String.format("segment_%05d.dat", fileId));

        // Open channel for reading and writing. CREATE if it doesn't exist.
        this.channel = FileChannel.open(filePath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);

        // Move the internal cursor to the end of the file to resume appending
        this.channel.position(this.channel.size());
    }

    public synchronized KeyDirEntry append(DataRecord record) throws IOException {
        byte[] serializedData = RecordSerializer.serializeDataRecord(record);
        ByteBuffer buffer = ByteBuffer.wrap(serializedData);

        // 1. Get the current physical offset BEFORE writing
        long startPos = channel.position();

        // 2. Calculate exactly where the value will sit (using Phase 1 logic)
        long valuePos = RecordSerializer.calculateValuePosition(startPos, record.keySize());

        // 3. Append to disk
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }

        // 4. Return the coordinates for the KeyDir
        return new KeyDirEntry(fileId, record.valueSize(), valuePos, record.timestamp());
    }

    public byte[] readValue(long valuePos, int valueSize) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(valueSize);

        // We pass 'valuePos' directly into the read method. This bypasses the 
        // channel's global position cursor, preventing race conditions entirely!
        int bytesRead = channel.read(buffer, valuePos);

        if (bytesRead != valueSize) {
            throw new IOException("EOF reached prematurely. Expected " + valueSize + " bytes.");
        }

        return buffer.array();
    }

    public void readRaw(ByteBuffer buffer, long position) throws IOException {
        channel.read(buffer, position);
    }

    // fast recovery method that read from hint file instead of the data files
    public void recoverFromHint(KeyDir keyDir) throws IOException {
        Path hintPath = filePath.resolveSibling(String.format("segment_%05d.hint", fileId));

        if (!Files.exists(hintPath)) {
            // not hint file, fallback to full scan
            recoverInto(keyDir);
            return;
        }

        System.out.println("Fast recovery using Hint file for segment " + fileId);

        try (FileChannel hintChannel = FileChannel.open(hintPath, StandardOpenOption.READ)) {
            long currentPos = 0;
            long fileSize = hintChannel.size();
            ByteBuffer headerBuffer = ByteBuffer.allocate(RecordSerializer.HINT_HEADER_SIZE);

            while (currentPos + RecordSerializer.HINT_HEADER_SIZE <= fileSize) {
                headerBuffer.clear();
                hintChannel.read(headerBuffer, currentPos);
                headerBuffer.flip();

                long timestamp = headerBuffer.getLong();
                int keySize = headerBuffer.getInt();
                int valueSize = headerBuffer.getInt();
                long valuePos = headerBuffer.getLong(); // We get the value position instantly!

                long keyPos = currentPos + RecordSerializer.HINT_HEADER_SIZE;
                long nextRecordPos = keyPos + keySize;

                ByteBuffer keyBuffer = ByteBuffer.allocate(keySize);
                hintChannel.read(keyBuffer, keyPos);
                String key = new String(keyBuffer.array(), StandardCharsets.UTF_8);

                KeyDirEntry existing = keyDir.get(key);
                if (existing == null || existing.timestamp() < timestamp) {
                    keyDir.put(key, new KeyDirEntry(fileId, valueSize, valuePos, timestamp));
                }
                currentPos = nextRecordPos;
            }
        }
    }

    // iterate through segment file to rebuild keydir on startup
    private void recoverInto(KeyDir keyDir) throws IOException {
        long currentPos = 0;
        long fileSize = channel.size();
        ByteBuffer headerBuffer = ByteBuffer.allocate(RecordSerializer.DATA_HEADER_SIZE);

        while (currentPos + RecordSerializer.DATA_HEADER_SIZE <= fileSize) {
            headerBuffer.clear();
            channel.read(headerBuffer, currentPos);
            headerBuffer.flip();

            long timestamp = headerBuffer.getLong();
            int keySize = headerBuffer.getInt();
            int valueSize = headerBuffer.getInt();

            long keyPos = currentPos + RecordSerializer.DATA_HEADER_SIZE;
            long valuePos = keyPos + keySize;
            long nextRecordPos = valuePos + valueSize;

            // if write crash midway, truncate the broken part
            if (nextRecordPos > fileSize) {
                System.out.println("Warning: Corrupted tail detected in segment" + fileId + ". Truncating");
                channel.truncate(currentPos);
                break;
            }

            // read only the key
            ByteBuffer keyBuffer = ByteBuffer.allocate(keySize);
            channel.read(keyBuffer, keyPos);
            String key = new String(keyBuffer.array(), StandardCharsets.UTF_8);

            // update RAM(only if it is newer)
            KeyDirEntry existing = keyDir.get(key);
            if (existing == null || existing.timestamp() < timestamp) {
                keyDir.put(key, new KeyDirEntry(fileId, valueSize, valuePos, timestamp));
            }

            // jump to next record
            currentPos = nextRecordPos;
        }
    }

    public int getFileId() {
        return fileId;
    }

    public long getSize() throws IOException {
        return channel.size();
    }

    public void close() throws IOException {
        channel.close();
    }

    public Path getFilePath() {
        return filePath;
    }

}

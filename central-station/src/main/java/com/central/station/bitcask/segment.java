package com.central.station.bitcask;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;

public class segment {


    private final int fileId;
    private final RandomAccessFile raf;
    private final File file;

    public segment(File storageDir,int fileId, String filePath) throws IOException {
        this.fileId = fileId;
        
        String fileName = String.format("segment_%05d.dat", fileId);
        this.file = new File(storageDir, fileName);
        raf = new RandomAccessFile(file, "rw");
    }

    public synchronized keydirEntry append(dataFileEntry entry) throws IOException {

        long currentlength = raf.length();
        long valuePos=currentlength+16+entry.keySize()+entry.valueSize();
        raf.seek(currentlength);
        //  serialize the data
        byte[] serializedData = serialize(entry);
        raf.write(serializedData);
        return new keydirEntry(fileId, entry.keySize(), valuePos, entry.timestamp());
    }

    public synchronized byte[] readValue(keydirEntry kde) throws IOException {
        raf.seek(kde.valuePos());
        byte[] valueBytes = new byte[kde.valueSize()];
        raf.readFully(valueBytes);
        return valueBytes;
    }


    private byte[] serialize(dataFileEntry entry) {
        int totalSize = 16 + entry.keySize() + entry.valueSize();
        ByteBuffer buffer = ByteBuffer.allocate(totalSize);
        
        buffer.putLong(entry.timestamp());
        buffer.putInt(entry.keySize());
        buffer.putInt(entry.valueSize());
        buffer.put(entry.key());
        buffer.put(entry.value());
        
        return buffer.array();
    }


    public void close() throws IOException {
        raf.close();
    }
    
    public int getFileId() {
        return fileId;
    }
    public int getSize() throws IOException {
        return (int) raf.length();
    }

    public String getAbsoluteFilePath() {
        return file.getAbsolutePath();
    }
    
}


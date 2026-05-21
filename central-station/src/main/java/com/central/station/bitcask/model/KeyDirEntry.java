package com.central.station.bitcask.model;

public record KeyDirEntry(int fileId, int valueSize, long valuePos, long timestamp) {
    
}

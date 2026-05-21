package com.central.station.bitcask.model;

public record DataRecord (long timestamp, int keySize, int valueSize, byte[] key, byte[] value) {
    
}

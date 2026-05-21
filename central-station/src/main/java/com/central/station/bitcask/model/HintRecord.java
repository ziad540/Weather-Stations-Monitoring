package com.central.station.bitcask.model;

public record HintRecord (long timestamp, int keySize, int valueSize, long valuePos, byte[] key) {
    
}

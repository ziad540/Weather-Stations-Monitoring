package com.central.station.bitcask;

public record dataFileEntry(long timestamp, int keySize, int valueSize, byte[] key, byte[] value) {
}
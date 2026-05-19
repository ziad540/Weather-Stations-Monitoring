package com.central.station.bitcask;

public record hintFileEntry(int valueSize, long valuePos, long timestamp, int keySize, byte[] key) {
}

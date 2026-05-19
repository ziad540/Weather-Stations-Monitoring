package com.central.station.bitcask;

/**
 * Represents the immutable disk coordinates for a key's value.
 */

public record keydirEntry(int fileId, int valueSize, long valuePos, long timestamp) {
}

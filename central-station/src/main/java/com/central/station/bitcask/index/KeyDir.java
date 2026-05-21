package com.central.station.bitcask.index;

import java.util.concurrent.ConcurrentHashMap;

import com.central.station.bitcask.model.KeyDirEntry;

public class KeyDir {

    private final ConcurrentHashMap<String, KeyDirEntry> map = new ConcurrentHashMap<>();

    public KeyDirEntry get(String key) {
        return map.get(key);
    }

    public void put(String key, KeyDirEntry value) {
        map.put(key, value);
    }

    // update the keydir entry for a key (used during compaction)
    // check the timestamp of the entry in the keydir
}

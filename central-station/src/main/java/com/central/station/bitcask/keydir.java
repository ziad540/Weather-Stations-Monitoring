package com.central.station.bitcask;

import java.util.concurrent.ConcurrentHashMap;

public class keydir {
    private final ConcurrentHashMap<String, keydirEntry> map = new ConcurrentHashMap<>();

    public keydirEntry get(String key) {
        return map.get(key);
    }

    public void put(String key, keydirEntry value) {
        map.put(key, value);
    }

    // update the keydir entry for a key (used during compaction)


    // check the timestamp of the entry in the keydir

}

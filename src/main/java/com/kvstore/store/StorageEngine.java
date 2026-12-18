package com.kvstore.store;

import java.util.concurrent.ConcurrentHashMap;

public class StorageEngine {
    public record Entry(String value, long version, boolean deleted) {}

    private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>();

    public void put(String key, String value, long version) {
        map.compute(key, (k, existing) -> {
            if (existing == null || version >= existing.version()) {
                return new Entry(value, version, false);
            }
            return existing;
        });
    }

    public Entry get(String key) {
        Entry e = map.get(key);
        return (e == null || e.deleted()) ? null : e;
    }

    public void delete(String key, long version) {
        map.compute(key, (k, existing) -> {
            if (existing == null || version >= existing.version()) {
                return new Entry(null, version, true);
            }
            return existing;
        });
    }
}
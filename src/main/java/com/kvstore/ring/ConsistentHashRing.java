package com.kvstore.ring;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;

public class ConsistentHashRing {
    private final int virtualNodes;
    private final TreeMap<Long, String> ring = new TreeMap<>();

    public ConsistentHashRing(int virtualNodes) {
        this.virtualNodes = virtualNodes;
    }

    public void addNode(String nodeId) {
        for (int i = 0; i < virtualNodes; i++) {
            ring.put(hash(nodeId + "#" + i), nodeId);
        }
    }

    public void removeNode(String nodeId) {
        for (int i = 0; i < virtualNodes; i++) {
            ring.remove(hash(nodeId + "#" + i));
        }
    }

    public List<String> getReplicas(String key, int replicationFactor) {
        if (ring.isEmpty()) return List.of();
        long h = hash(key);
        NavigableMap<Long, String> tail = ring.tailMap(h, true);
        Set<String> result = new LinkedHashSet<>();

        for (String node : tail.values()) {
            result.add(node);
            if (result.size() == replicationFactor) return List.copyOf(result);
        }
        for (String node : ring.values()) {
            result.add(node);
            if (result.size() == replicationFactor) return List.copyOf(result);
        }
        return List.copyOf(result);
    }

    private long hash(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            long val = 0;
            for (int i = 0; i < 8; i++) {
                val = (val << 8) | (digest[i] & 0xffL);
            }
            return val;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
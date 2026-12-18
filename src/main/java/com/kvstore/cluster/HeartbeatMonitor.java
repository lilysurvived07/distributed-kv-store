package com.kvstore.cluster;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class HeartbeatMonitor {
    private final Map<String, Long> lastSeen = new ConcurrentHashMap<>();
    private final Map<String, NodeState> states = new ConcurrentHashMap<>();
    private final long suspectAfterMs;
    private final long downAfterMs;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    public HeartbeatMonitor(long suspectAfterMs, long downAfterMs) {
        this.suspectAfterMs = suspectAfterMs;
        this.downAfterMs = downAfterMs;
    }

    public void registerNode(String nodeId) {
        lastSeen.put(nodeId, System.currentTimeMillis());
        states.put(nodeId, NodeState.UP);
    }

    public void heartbeat(String nodeId) {
        lastSeen.put(nodeId, System.currentTimeMillis());
        states.put(nodeId, NodeState.UP);
    }

    public NodeState getState(String nodeId) {
        return states.getOrDefault(nodeId, NodeState.DOWN);
    }

    public Set<String> getHealthyNodes() {
        Set<String> healthy = ConcurrentHashMap.newKeySet();
        states.forEach((id, state) -> {
            if (state == NodeState.UP) {
                healthy.add(id);
            }
        });
        return healthy;
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::evaluate, 500, 500, TimeUnit.MILLISECONDS);
    }

    private void evaluate() {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, Long> entry : lastSeen.entrySet()) {
            String nodeId = entry.getKey();
            long elapsed = now - entry.getValue();
            if (elapsed >= downAfterMs) {
                states.put(nodeId, NodeState.DOWN);
            } else if (elapsed >= suspectAfterMs) {
                states.put(nodeId, NodeState.SUSPECT);
            }
        }
    }

    public void stop() {
        scheduler.shutdownNow();
    }
}
package com.kvstore.api;

import com.kvstore.cluster.HeartbeatMonitor;
import com.kvstore.cluster.NodeState;
import com.kvstore.ring.ConsistentHashRing;
import com.kvstore.store.StorageEngine;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class Main {
    public static void main(String[] args) throws IOException {
        List<String> nodes = List.of("node-1", "node-2", "node-3");
        int replicationFactor = 2;

        ConsistentHashRing ring = new ConsistentHashRing(50);
        Map<String, StorageEngine> nodeStores = new ConcurrentHashMap<>();
        HeartbeatMonitor monitor = new HeartbeatMonitor(1500, 4000);

        for (String node : nodes) {
            ring.addNode(node);
            nodeStores.put(node, new StorageEngine());
            monitor.registerNode(node);
        }
        monitor.start();

        var hbPool = Executors.newScheduledThreadPool(1);
        final long startTime = System.currentTimeMillis();
        hbPool.scheduleAtFixedRate(() -> {
            monitor.heartbeat("node-1");
            monitor.heartbeat("node-2");
            if (System.currentTimeMillis() - startTime < 3000) {
                monitor.heartbeat("node-3");
            }
        }, 0, 500, TimeUnit.MILLISECONDS);

        HttpServer server = HttpServer.create(new InetSocketAddress(8080), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/kv/", exchange -> handleKv(exchange, ring, nodeStores, monitor, replicationFactor));
        server.createContext("/cluster", exchange -> {
            StringBuilder sb = new StringBuilder("{\n");
            for (int i = 0; i < nodes.size(); i++) {
                String node = nodes.get(i);
                NodeState state = monitor.getState(node);
                sb.append("  \"").append(node).append("\": \"").append(state).append("\"");
                if (i < nodes.size() - 1) {
                    sb.append(",");
                }
                sb.append("\n");
            }
            sb.append("}\n");
            send(exchange, 200, sb.toString());
        });

        server.start();
        System.out.println("KV Coordinator running on http://localhost:8080");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            hbPool.shutdownNow();
            monitor.stop();
            server.stop(0);
        }));
    }

    private static void handleKv(
            HttpExchange exchange,
            ConsistentHashRing ring,
            Map<String, StorageEngine> nodeStores,
            HeartbeatMonitor monitor,
            int replicationFactor
    ) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String key = path.substring("/kv/".length());
        if (key.isBlank()) {
            send(exchange, 400, "Missing key");
            return;
        }

        List<String> targets = ring.getReplicas(key, replicationFactor).stream()
                .filter(n -> monitor.getState(n) != NodeState.DOWN)
                .toList();

        if (targets.isEmpty()) {
            send(exchange, 503, "No healthy replicas available");
            return;
        }

        String method = exchange.getRequestMethod();
        long version = System.currentTimeMillis();

        switch (method) {
            case "PUT" -> {
                String value;
                try (InputStream is = exchange.getRequestBody()) {
                    value = new String(is.readAllBytes(), StandardCharsets.UTF_8);
                }
                for (String node : targets) {
                    nodeStores.get(node).put(key, value, version);
                }
                send(exchange, 200, "Stored on " + targets);
            }
            case "GET" -> {
                StorageEngine.Entry latest = null;
                for (String node : targets) {
                    StorageEngine.Entry entry = nodeStores.get(node).get(key);
                    if (entry != null && (latest == null || entry.version() > latest.version())) {
                        latest = entry;
                    }
                }
                if (latest == null) {
                    send(exchange, 404, "Not found");
                } else {
                    send(exchange, 200, latest.value());
                }
            }
            case "DELETE" -> {
                for (String node : targets) {
                    nodeStores.get(node).delete(key, version);
                }
                send(exchange, 200, "Deleted on " + targets);
            }
            default -> send(exchange, 405, "Method not allowed");
        }
    }

    private static void send(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }
}
# Distributed Key-Value Store (Java)

Coordinator-based distributed key-value store built with JDK 23 and zero external build tools, using SHA-256 consistent hashing with virtual nodes, tombstone deletes, and heartbeat-driven failure detection.

## Architecture
- com.kvstore.ring.ConsistentHashRing: SHA-256 virtual-node ring (TreeMap) for replica placement.
- com.kvstore.store.StorageEngine: Thread-safe ConcurrentHashMap store with versioned entries and tombstones.
- com.kvstore.cluster.HeartbeatMonitor & NodeState: Tracks UP, SUSPECT, and DOWN states.
- com.kvstore.api.Main: JDK HttpServer coordinator on virtual threads with a clean shutdown hook.

## Run
Run .\run.ps1 from the project root.

## Endpoints
- PUT /kv/{key} - Write versioned value to healthy replicas
- GET /kv/{key} - Read latest non-tombstoned value
- DELETE /kv/{key} - Write tombstone on healthy replicas
- GET /cluster - JSON node health map

## Known Trade-offs
- In-memory only (no disk persistence).
- Skips DOWN nodes without hinted handoff or anti-entropy, so a recovered node can hold stale state until re-synced.
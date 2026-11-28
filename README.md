# dynamo-cache

> A self-healing, leaderless, in-memory distributed key-value cache built from first principles in **Java 21** and **Netty**.

**dynamo-cache** combines Amazon Dynamo's peer-to-peer architecture (consistent hashing, tunable quorums, SWIM failure detection, zero-downtime rebalancing) with Redis **RESP v2** wire compatibility—allowing standard tools like `redis-cli` and `redis-benchmark` to talk to any node in the cluster.

---

## Project Status

- [x] **Phase 1: Foundations & Single-Node Engine** *(Complete — 14/14 tests passing)*
- [ ] **Phase 2: Consistent Hashing Ring & Static Cluster Routing** *(Next)*
- [ ] **Phase 3: Leaderless Quorum Replication & Fault Tolerance**
- [ ] **Phase 4: Dynamic Membership & SWIM Gossip Failure Detection**
- [ ] **Phase 5: Zero-Downtime Rebalancing, Observability & Chaos Benchmark**

See [docs/ROADMAP.md](docs/ROADMAP.md) for the full 5-phase implementation plan.

---

## Architecture & Modules

```
dynamo-cache/
├── cache-core/      # Pure Java: ShardedLocalStore (64 segments), HLC, Entry, TtlSweeper (zero network deps)
├── cache-net/       # Netty 4: Non-blocking RESP v2 decoder/encoder, command handler, TCP server
├── cache-node/      # Runnable node bootstrap (CacheNodeApp) and logging config
├── cache-cluster/   # (Phases 2-5) Consistent hashing ring, quorum coordinator, SWIM gossip, rebalancer
└── cache-sim/       # (Phase 4) Deterministic in-memory cluster simulator with FakeClock
```

### Phase 1 Highlights (Implemented)
- **Lock-Free Hybrid Logical Clock (`HybridLogicalClock`)**: Packs 48-bit physical milliseconds + 16-bit logical counter into a single `AtomicLong` CAS state, preserving monotonicity even across NTP backward jumps.
- **Sharded In-Memory Store (`ShardedLocalStore`)**: 64 independent `ConcurrentHashMap` segments with the atomic Last-Write-Wins apply rule (`incoming.version > stored.version`) and versioned tombstones.
- **Dual TTL Expiry**: Absolute epoch timestamps (`expireAtMs`), conditional lazy pruning on `GET`, and an adaptive Redis-style probabilistic background `TtlSweeper` (20-key sampling per segment).
- **RESP v2 Netty Server (`RespServer`)**: Supports `PING`, `SET [EX|PX]`, `GET`, `DEL`, `EXISTS`, `TTL`, `PTTL`, `EXPIRE`, `INFO`, and inline commands over port `6380`.

---

## Quick Start

### Build & Run Tests
Requires **Java 21+** and **Maven 3.9+**:

```bash
mvn clean test
```

### Run a Standalone Node
```bash
mvn -pl cache-node exec:java -Dexec.mainClass="com.cache.node.CacheNodeApp"
# Or pass a custom port:
# CLIENT_PORT=6381 ... or --port=6381
```

Connect with `redis-cli`:
```bash
redis-cli -p 6380 PING
redis-cli -p 6380 SET user:1 alice EX 60
redis-cli -p 6380 GET user:1
redis-cli -p 6380 TTL user:1
```

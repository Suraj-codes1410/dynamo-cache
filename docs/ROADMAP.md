# Self-Healing Distributed Cache — 5-Phase Implementation Plan

> **System Overview:** A sharded, replicated, leaderless in-memory key-value cache cluster built with Java 21 (Virtual Threads), Netty 4, MurmurHash3, and SWIM-style gossip. External clients connect via Redis Serialization Protocol (RESP v2). The cluster autonomously detects node failures, reroutes traffic, and rebalances data with zero client-visible downtime.

---

## Architecture & Dependency Flow

```
[Phase 1: Single-Node Engine] ──► [Phase 2: Ring & RPC Routing] ──► [Phase 3: Quorum Replication]
                                                                                │
                                                                                ▼
[Phase 5: Self-Healing & Chaos Demo] ◄── [Phase 4: Dynamic SWIM Membership] ────┘
```

---

## Phase 1: Foundations & High-Performance Single-Node Engine

### Objective
Establish the Maven multi-module structure, deterministic Hybrid Logical Clock (HLC), high-throughput sharded local storage engine, and a Netty-based RESP server compatible with `redis-cli` and `redis-benchmark`.

### Module Boundaries
- `cache-core`: Pure Java. Zero networking dependencies. Contains store, entry model, HLC, and clock interfaces.
- `cache-net`: Netty 4. RESP protocol codec (decoder/encoder) and TCP pipeline.
- `cache-node`: Main application runner, configuration loader, and logging.

---

### Tasks in Phase 1

#### Task 1.1: Multi-Module Project Skeleton & Build Configuration
- **Description:** Scaffold parent `pom.xml` and submodules (`cache-core`, `cache-cluster`, `cache-net`, `cache-node`, `cache-sim`). Configure Java 21 compiler flags, dependency management (Netty 4.1.x, Micrometer, Jackson, JUnit 5, AssertJ, Awaitility, jqwik), and build plugins.
- **Acceptance criteria:**
  - Parent POM builds all submodules cleanly with `mvn clean compile`.
  - `cache-core` has strictly zero network or Netty dependencies.
- **Verification:**
  - Build succeeds: `mvn clean test` across all empty modules.
- **Files touched:** `pom.xml`, `cache-core/pom.xml`, `cache-net/pom.xml`, `cache-cluster/pom.xml`, `cache-node/pom.xml`, `cache-sim/pom.xml`.
- **Estimated scope:** Medium (3-5 files).

#### Task 1.2: Hybrid Logical Clock (HLC) & Deterministic Test Clock
- **Description:** Implement `HybridLogicalClock` combining physical Unix epoch milliseconds with a 16-bit logical tie-break counter. Implement an injectable `Clock` interface (`SystemClock` for production, `FakeClock` for tests) to allow time-travel testing without `Thread.sleep()`.
- **Acceptance criteria:**
  - HLC produces strictly monotonically increasing versions (`long version`) across multi-threaded calls.
  - If physical time regresses, logical counter increments monotonically.
  - Updates correctly advance clock when merging incoming remote HLC versions (`hlc.update(remoteVersion)`).
- **Verification:**
  - Unit tests: `mvn test -pl cache-core -Dtest=HybridLogicalClockTest`.
- **Files touched:** `cache-core/src/main/java/.../hlc/HybridLogicalClock.java`, `cache-core/src/main/java/.../hlc/Clock.java`, `cache-core/src/test/.../HybridLogicalClockTest.java`.
- **Estimated scope:** Small (2-3 files).

#### Task 1.3: Sharded In-Memory Local Store & LWW Apply Rule
- **Description:** Implement `ShardedLocalStore` with 64 segments (reducing lock contention). Implement the immutable `Entry` record (`key`, `value`, `version`, `expireAtMs`, `tombstone`). Implement the Golden Apply Invariant: an update replaces stored entry if and only if `incoming.version > stored.version` (with node ID tie-break).
- **Acceptance criteria:**
  - Store operations (`put`, `get`, `delete`, `applyIfNewer`) are thread-safe.
  - `applyIfNewer` is idempotent and commutative: applying writes out-of-order converges to the highest version.
  - Deletions create versioned tombstones (`value = null, tombstone = true`).
- **Verification:**
  - Unit tests: `mvn test -pl cache-core -Dtest=ShardedLocalStoreTest`.
  - Property test: Jqwik test verifying random re-ordering of writes yields identical state.
- **Files touched:** `cache-core/src/main/java/.../store/Entry.java`, `cache-core/src/main/java/.../store/ShardedLocalStore.java`, `cache-core/src/test/.../ShardedLocalStoreTest.java`.
- **Estimated scope:** Medium (3-4 files).

#### Task 1.4: Distributed-Ready TTL Engine (Lazy & Redis-Style Active Sweep)
- **Description:** Implement dual-mode key expiry based on absolute epoch timestamps (`expireAtMs`).
  - *Lazy:* On `get(key)`, if `currentTimeMs >= expireAtMs`, key is pruned and `null` is returned.
  - *Active Sweep:* Scheduled background task periodically samples random keys per segment (samples 20 keys; if > 25% are expired, sweep iterates again immediately; bounded execution time).
- **Acceptance criteria:**
  - Expired keys never return to the client.
  - Background sweeper bounds memory without blocking reads or full-table scans.
  - Works with injectable `FakeClock` for instantaneous testing of 24-hour TTLs.
- **Verification:**
  - Unit tests: `mvn test -pl cache-core -Dtest=TtlExpiryTest`.
- **Files touched:** `cache-core/src/main/java/.../store/TtlSweeper.java`, `cache-core/src/test/.../TtlExpiryTest.java`.
- **Estimated scope:** Small (2 files).

#### Task 1.5: Netty RESP v2 Protocol Codec & Server Pipeline
- **Description:** Implement high-performance Netty pipeline on port 6380 supporting Redis Serialization Protocol (RESP v2). Implement `RespDecoder` and `RespEncoder` for commands: `PING`, `SET key value [EX seconds | PX ms]`, `GET key`, `DEL key`, `EXISTS key`, `TTL key`, `INFO`.
- **Acceptance criteria:**
  - Non-blocking pipeline parses pipelined and chunked TCP streams without framing errors.
  - Standard `redis-cli` connects, runs commands, and receives standard Redis responses (`+PONG`, `+OK`, `$bulk`, `:integer`, `$-1`).
- **Verification:**
  - Integration test: `mvn test -pl cache-net -Dtest=RespServerIntegrationTest`.
  - Manual check: `redis-cli -p 6380 PING` -> `PONG`; `SET foo bar EX 2` -> `GET foo` -> wait 2s -> `GET foo` returns `(nil)`.
- **Files touched:** `cache-net/src/main/java/.../resp/RespDecoder.java`, `cache-net/src/main/java/.../resp/RespEncoder.java`, `cache-net/src/main/java/.../resp/RespCommandHandler.java`, `cache-net/src/main/java/.../resp/RespServer.java`.
- **Estimated scope:** Medium (4-5 files).

### Phase 1 Checkpoint & Milestone Demo
- [ ] All unit, property, and integration tests in `cache-core` and `cache-net` pass cleanly.
- [ ] **Milestone 1 Demo:** Launch standalone node. Run `redis-benchmark -p 6380 -t set,get -n 50000 -q`. Verify sustained > 50k ops/sec with sub-millisecond latency.

---

## Phase 2: Consistent Hashing Ring & Static Cluster Routing

### Objective
Implement the 64-bit circular hash ring with virtual nodes (vnodes), preference lists, static node discovery, internal Netty binary RPC framing, and request coordination fanning out across cluster nodes.

### Module Boundaries
- `cache-core`: MurmurHash3 (64-bit), HashRing, VirtualNode mappings, preference list resolver.
- `cache-net`: Internal binary length-prefixed protocol (`[len:4][type:1][version:1][reqId:8][epoch:8][payload]`).
- `cache-cluster`: Coordinator router and static cluster membership.

---

### Tasks in Phase 2

#### Task 2.1: 64-Bit MurmurHash3 & Consistent Hash Ring with Vnodes
- **Description:** Implement 64-bit MurmurHash3. Implement immutable, lock-free `ConsistentHashRing` mapping physical nodes to 128 virtual nodes (`murmur3_64(nodeId + "#" + i)`). Implement binary search clockwise lookup.
- **Acceptance criteria:**
  - Token ring is represented as an immutable sorted array swapped via `AtomicReference`. Lookups are lock-free.
  - Even key distribution: ratio of max keys to min keys per node is < 1.25 with 128 vnodes across 5 nodes.
  - Property test: Adding 1 node to an $N$-node cluster shifts only $\approx 1/(N+1)$ of keys.
- **Verification:**
  - Property tests: `mvn test -pl cache-core -Dtest=ConsistentHashRingPropertyTest`.
- **Files touched:** `cache-core/src/main/java/.../hash/Murmur3.java`, `cache-core/src/main/java/.../ring/ConsistentHashRing.java`, `cache-core/src/main/java/.../ring/VirtualNode.java`, `cache-core/src/test/.../ConsistentHashRingTest.java`.
- **Estimated scope:** Medium (3-4 files).

#### Task 2.2: Preference List Resolver for Replication
- **Description:** Implement `PreferenceListResolver`. For any key $k$, find its primary token and walk clockwise to collect the first $RF$ (Replication Factor, default 3) *distinct physical nodes* (skipping repeated vnodes of already selected physical machines).
- **Acceptance criteria:**
  - Always returns distinct physical nodes when cluster size $\ge RF$.
  - Deterministic: all nodes with identical member lists generate identical preference lists.
- **Verification:**
  - Unit tests: `mvn test -pl cache-core -Dtest=PreferenceListResolverTest`.
- **Files touched:** `cache-core/src/main/java/.../ring/PreferenceListResolver.java`, `cache-core/src/test/.../PreferenceListResolverTest.java`.
- **Estimated scope:** Small (2 files).

#### Task 2.3: Internal Binary RPC Protocol over Netty (Port 7000)
- **Description:** Build high-performance internal binary transport between cluster nodes on port 7000. Protocol frame: `[len:4][type:1][version:1][reqId:8][epoch:8][payload]`. Implement request multiplexing using `reqId` over long-lived pooled connections.
- **Acceptance criteria:**
  - Supports non-blocking RPC messages: `REPLICA_WRITE_REQ / RESP`, `REPLICA_READ_REQ / RESP`.
  - Zero-copy buffer serialization via Netty `ByteBuf`.
- **Verification:**
  - Integration test: `mvn test -pl cache-net -Dtest=InternalRpcIntegrationTest`.
- **Files touched:** `cache-net/src/main/java/.../rpc/RpcFrame.java`, `cache-net/src/main/java/.../rpc/RpcEncoder.java`, `cache-net/src/main/java/.../rpc/RpcDecoder.java`, `cache-net/src/main/java/.../rpc/RpcClientPool.java`, `cache-net/src/main/java/.../rpc/RpcServer.java`.
- **Estimated scope:** Medium (5 files).

#### Task 2.4: Coordinator Request Routing (Virtual Threads Fan-Out)
- **Description:** Implement `CoordinatorService`. When a node receives a client command via RESP:
  1. Hashes key and computes preference list.
  2. If local node is key owner, executes locally.
  3. If remote, forwards command via internal RPC using Java 21 Virtual Threads (`Executors.newVirtualThreadPerTaskExecutor()`).
- **Acceptance criteria:**
  - Client can connect to *any* node in the cluster and read/write any key transparently.
  - Virtual threads handle blocking RPC waiting without starving Netty event loops.
- **Verification:**
  - Multi-node test: Start 3 local nodes; write to Node 1 via `redis-cli -p 6380`; read from Node 3 via `redis-cli -p 6382`.
- **Files touched:** `cache-cluster/src/main/java/.../coordinator/CoordinatorService.java`, `cache-cluster/src/main/java/.../coordinator/RemoteProxyClient.java`.
- **Estimated scope:** Medium (3 files).

### Phase 2 Checkpoint & Milestone Demo
- [ ] Property tests confirm consistent hashing balance and minimal key movement.
- [ ] **Milestone 2 Demo:** Start a 3-node static cluster. Connect `redis-cli` to Node 1, write `SET fruit apple`. Connect `redis-cli` to Node 3, read `GET fruit` -> returns `"apple"`. Use `CLUSTER KEYSLOT fruit` to show internal token routing.

---

## Phase 3: Leaderless Quorum Replication & Fault Tolerance

### Objective
Implement Dynamo-style tunable quorum replication ($RF=3, W=2, R=1$), parallel writes, hedged reads, async read repair, and hinted handoff for temporary node outages.

### Module Boundaries
- `cache-cluster`: Quorum manager, Hedged read engine, Read repair dispatcher, Hinted handoff queue.
- `cache-core`: Versioned merge resolution.

---

### Tasks in Phase 3

#### Task 3.1: Parallel Write Quorum ($RF=3, W=2$)
- **Description:** When coordinator handles a write, fan out `REPLICA_WRITE` to all 3 physical replicas in parallel using virtual threads. Await $W=2$ successful acknowledgments before returning `+OK` to the client. The 3rd write finishes asynchronously in the background.
- **Acceptance criteria:**
  - Client receives `+OK` as soon as 2 replicas ack.
  - If 1 replica is dead or unreachable, the write still succeeds without client error.
  - If fewer than $W$ replicas ack within timeout, coordinator returns `-UNAVAILABLE`.
- **Verification:**
  - Integration test: Terminate 1 node in a 3-node cluster; assert all writes continue to succeed with $W=2$.
- **Files touched:** `cache-cluster/src/main/java/.../replication/QuorumWriter.java`, `cache-cluster/src/test/.../QuorumWriteTest.java`.
- **Estimated scope:** Medium (3 files).

#### Task 3.2: Hedged Reads & Fast Local Reads ($R=1$)
- **Description:** Read requests are routed to the closest/fastest replica. If local node is a replica, serve locally (0 network hops). If remote replica does not answer within 50 ms (`hedgeDelayMs`), dispatch speculative parallel read to the second replica ("hedging"). First valid response is returned to client.
- **Acceptance criteria:**
  - P99 read latency is shielded against sporadic single-node latency spikes or GC pauses.
  - Local reads complete in < 0.5 ms.
- **Verification:**
  - Simulated latency test: Inject 200 ms artificial latency on primary replica; verify client receives response in ~52 ms via hedged replica.
- **Files touched:** `cache-cluster/src/main/java/.../replication/HedgedReader.java`, `cache-cluster/src/test/.../HedgedReadTest.java`.
- **Estimated scope:** Medium (3 files).

#### Task 3.3: Asynchronous Read Repair
- **Description:** When hedged reads or quorum reads ($R > 1$) receive responses from multiple replicas with differing HLC versions:
  1. Serve the newest version to the client immediately.
  2. Spawn background virtual thread to asynchronously push `REPLICA_WRITE` with the newest version to the lagging replica(s).
- **Acceptance criteria:**
  - Divergent replicas automatically converge to latest version upon being read.
  - Read path latency is not delayed by the repair write.
- **Verification:**
  - Unit test: Intentionally desync Replica B; execute read through coordinator; assert Replica B now holds updated key.
- **Files touched:** `cache-cluster/src/main/java/.../replication/ReadRepairService.java`, `cache-cluster/src/test/.../ReadRepairTest.java`.
- **Estimated scope:** Small (2 files).

#### Task 3.4: Bounded Hinted Handoff Store
- **Description:** When a replica is unreachable during a write fan-out, the coordinator persists the write as a "Hint" in a bounded local queue (`targetNodeId`, `entry`). When cluster detects the node is healthy again, hints are replayed.
- **Acceptance criteria:**
  - Queue is bounded (e.g., max 100,000 hints or 100 MB); drops oldest on overflow with metric warning (never OOM).
  - Hints are replayed idempotently (Golden Apply Invariant discards stale replays).
- **Verification:**
  - Test: Disconnect Node 3, write 500 keys, reconnect Node 3, verify hints replay and Node 3 receives all 500 keys.
- **Files touched:** `cache-cluster/src/main/java/.../hints/HintedHandoffStore.java`, `cache-cluster/src/test/.../HintedHandoffTest.java`.
- **Estimated scope:** Medium (3 files).

### Phase 3 Checkpoint & Milestone Demo
- [ ] All Quorum, Hedged Read, and Hinted Handoff integration tests pass.
- [ ] **Milestone 3 Demo:** Start 3 nodes. Continuously write keys. Abruptly kill Node 2 with `kill -9`. Show that client writes return `+OK` without interruption. Restart Node 2, observe hints draining, and read data back directly from Node 2.

---

## Phase 4: Dynamic Membership & SWIM Gossip Failure Detection

### Objective
Replace static cluster lists with a decentralized, infection-style SWIM gossip protocol. Support seed-node discovery, direct ping probes, indirect `PING-REQ`, suspicion state, incarnation refutation, and deterministic simulator tests.

### Module Boundaries
- `cache-cluster`: SWIM protocol engine, member state machine, gossip disseminator.
- `cache-sim`: In-memory virtual network and deterministic fake clock for testing distributed race conditions without flaky timeouts.

---

### Tasks in Phase 4

#### Task 4.1: Member State Machine & Gossip Message Framing
- **Description:** Implement `Member` model (`nodeId`, `host`, `clientPort`, `internalPort`, `state`, `incarnation`, `stateChangedAtMs`). States: `JOINING`, `ALIVE`, `SUSPECT`, `DEAD`, `LEFT`. Implement state transition rules and merge precedence: higher incarnation wins; on tie, `DEAD > SUSPECT > ALIVE`.
- **Acceptance criteria:**
  - State merges are commutative, associative, and idempotent.
  - Piggybacks membership updates on outgoing probe messages (bounded dissemination queue).
- **Verification:**
  - Property test: Jqwik test verifying random merge orders produce identical cluster views.
- **Files touched:** `cache-cluster/src/main/java/.../membership/Member.java`, `cache-cluster/src/main/java/.../membership/MemberState.java`, `cache-cluster/src/main/java/.../membership/MembershipTable.java`.
- **Estimated scope:** Medium (3 files).

#### Task 4.2: SWIM Probe Cycle (Direct Ping & Indirect Ping-Req)
- **Description:** Implement periodic probe cycle (default every 500 ms):
  1. Pick random member from shuffled list. Send `PING`. Expect `ACK` within 300 ms.
  2. If no `ACK`, select $k=3$ random peers and send `PING-REQ(target)`.
  3. If any peer receives `ACK` from target, target is kept `ALIVE`.
- **Acceptance criteria:**
  - Isolates temporary single-route packet drops from triggering false alarms.
  - Generates strictly $O(1)$ network load per node regardless of cluster size.
- **Verification:**
  - Integration test: Simulate dropped direct route; verify indirect probe keeps node marked `ALIVE`.
- **Files touched:** `cache-cluster/src/main/java/.../swim/SwimProbeScheduler.java`, `cache-cluster/src/main/java/.../swim/ProbeHandler.java`.
- **Estimated scope:** Medium (3 files).

#### Task 4.3: Suspicion Mechanism & Incarnation Refutation
- **Description:** If direct and indirect probes fail, transition member to `SUSPECT` with current incarnation and start suspicion timer (3 seconds). If the suspected node is alive (e.g. recovering from a GC pause), upon receiving suspicion notice it bumps its incarnation counter (`incarnation + 1`) and broadcasts `ALIVE(incarnation + 1)`. If timer expires without refutation, node is marked `DEAD`.
- **Acceptance criteria:**
  - GC pause of 1.5 seconds causes suspicion, but node refutes and is never declared `DEAD`.
  - Hard crash (`kill -9`) is confirmed `DEAD` cluster-wide in $< 4.5$ seconds.
- **Verification:**
  - Simulation test: Inject 1.5s stall; assert node refutes and ring remains intact.
- **Files touched:** `cache-cluster/src/main/java/.../swim/SuspicionManager.java`, `cache-cluster/src/test/.../SuspicionRefutationTest.java`.
- **Estimated scope:** Medium (2-3 files).

#### Task 4.4: Seed-Node Bootstrap & Dynamic Ring Updates
- **Description:** New node starts with seed list (env var `SEEDS`). Node sends `JOIN` to seed, downloads current membership table, and announces itself. Whenever a member transitions to `DEAD` or `ALIVE`, the hash ring is immutably recomputed and swapped.
- **Acceptance criteria:**
  - Nodes discover each other automatically from seeds without centralized registries.
  - Ring swaps atomically via `AtomicReference<ConsistentHashRing>`.
- **Verification:**
  - Integration test: Start 5 nodes dynamically one by one; verify all 5 converge on identical 5-node ring in $< 2$ seconds.
- **Files touched:** `cache-cluster/src/main/java/.../membership/SeedBootstrapper.java`, `cache-node/src/main/java/.../NodeRuntime.java`.
- **Estimated scope:** Medium (3 files).

#### Task 4.5: Deterministic In-Memory Simulation Harness (`cache-sim`)
- **Description:** Build `SimulatedCluster` and `SimulatedTransport` with `FakeClock`. Allows running a 5-node cluster inside a single JVM process, deterministically dropping packets, delaying messages, and advancing virtual time instantly.
- **Acceptance criteria:**
  - 1,000 randomized failure-detection runs execute in $< 5$ seconds in CI without flaky real-time waits.
- **Verification:**
  - Simulation suite: `mvn test -pl cache-sim`.
- **Files touched:** `cache-sim/src/main/java/.../SimulatedTransport.java`, `cache-sim/src/main/java/.../SimulatedNode.java`, `cache-sim/src/test/.../SwimSimulationTest.java`.
- **Estimated scope:** Medium (4 files).

### Phase 4 Checkpoint & Milestone Demo
- [ ] Gossip convergence and failure detection simulation tests pass 100% deterministically.
- [ ] **Milestone 4 Demo:** Boot 3 nodes dynamically from seeds. Kill Node 2 via terminal. Terminal logs on Node 1 and Node 3 show: `SUSPECT(Node 2)` -> countdown -> `DEAD(Node 2)` in under 4 seconds, followed by `Ring recomputed: 2 active members`.

---

## Phase 5: Zero-Downtime Rebalancing, Observability & Chaos Benchmark

### Objective
Implement zero-downtime range streaming on node join/leave, re-replication on failure, full Prometheus/Grafana observability, Docker Compose deployment, and the headline automated Chaos Benchmark proving **0 failed client requests** during live `kill -9`.

### Module Boundaries
- `cache-cluster`: Range diff calculator, range streamer, rate limiter, anti-entropy digest checker.
- `cache-node`: Micrometer metrics registry, Prometheus `/metrics` endpoint, admin HTTP `/ring`.
- `chaos-runner`: Load generator, kill scheduler, consistency verifier.
- `deploy`: Docker Compose, Prometheus config, Grafana dashboard.

---

### Tasks in Phase 5

#### Task 5.1: Token Range Diffing & Range Streaming Engine
- **Description:** When membership changes, calculate `RangeDiff`: which token ranges `(start, end]` are gained or lost. Implement paginated range streaming (1,000 entries / 1 MB per chunk) over Netty binary RPC with token cursor. Implement token-bucket rate limiter (e.g. max 20 MB/s) to prevent migration from saturating client traffic.
- **Acceptance criteria:**
  - Streamed entries are applied via Golden Apply Invariant (never overwrites newer live writes).
  - Rate limiter throttles network transfer to configured BPS.
- **Verification:**
  - Unit & integration tests: Stream 50,000 entries across mock nodes with active concurrent writes; assert no lost or stale writes.
- **Files touched:** `cache-cluster/src/main/java/.../rebalance/RangeDiff.java`, `cache-cluster/src/main/java/.../rebalance/RangeStreamer.java`, `cache-cluster/src/main/java/.../rebalance/TokenBucketRateLimiter.java`.
- **Estimated scope:** Large (5-6 files).

#### Task 5.2: Zero-Downtime Node Join Protocol (Dual-Writes)
- **Description:** Implement the 5-step join lifecycle:
  1. Node X announces `JOINING`.
  2. Ring places X as a *pending replica* for its future ranges.
  3. Live writes to those ranges are **dual-written** to both old owners and Node X. Reads stay with old owners.
  4. Node X streams historical data from old owners.
  5. When caught up (digest match), Node X transitions to `ALIVE`. Reads now route to X. Old owners drop obsolete ranges after a grace window.
- **Acceptance criteria:**
  - Continuous client writes during join experience zero errors and zero lost updates.
- **Verification:**
  - Integration test: Fire 10,000 writes while adding a node; verify 100% of writes exist on correct final replicas.
- **Files touched:** `cache-cluster/src/main/java/.../rebalance/JoinCoordinator.java`, `cache-cluster/src/test/.../ZeroDowntimeJoinTest.java`.
- **Estimated scope:** Medium (3-4 files).

#### Task 5.3: Autonomous Re-Replication on Node Death
- **Description:** When Node X is confirmed `DEAD`, the ring removes X. For ranges where X was a replica, the next distinct node clockwise becomes the new replica. The new replica identifies surviving replicas holding that range and pulls the missing data to restore $RF=3$.
- **Acceptance criteria:**
  - Full $RF=3$ redundancy is restored automatically without manual operator intervention.
  - Min live replica factor dips from 3 to 2 on kill, then returns to 3 after re-replication completes.
- **Verification:**
  - Integration test: Kill a node; poll range replica health; assert $RF=3$ is fully restored within 15 seconds.
- **Files touched:** `cache-cluster/src/main/java/.../rebalance/ReplicationRestorer.java`.
- **Estimated scope:** Medium (3 files).

#### Task 5.4: Telemetry, Micrometer & Prometheus Dashboard
- **Description:** Instrument code with Micrometer metrics:
  - `cache_requests_total{op, result}` (counter)
  - `cache_request_duration_seconds{op}` (publishPercentileHistogram: p50, p95, p99)
  - `cluster_members{state}` (gauge)
  - `replication_factor_actual` (gauge: min live replicas)
  - `rebalance_keys_streamed_total`, `cache_hedged_reads_total`
  - Admin HTTP on port 8080: `GET /metrics` (Prometheus scrape format), `GET /health`, `GET /ring` (JSON ring view).
- **Acceptance criteria:**
  - Scraped cleanly by Prometheus.
  - JSON ring endpoint returns current epoch and member token distribution.
- **Verification:**
  - Curl `/metrics` and `/ring` on running node; inspect Prometheus targets.
- **Files touched:** `cache-node/src/main/java/.../metrics/MetricsRegistry.java`, `cache-node/src/main/java/.../admin/AdminHttpServer.java`.
- **Estimated scope:** Medium (4 files).

#### Task 5.5: Docker Compose Cluster & Provisioned Grafana Dashboard
- **Description:** Create `deploy/docker-compose.yml` deploying a 5-node cluster (`node1`..`node5`), Prometheus, and Grafana with pre-provisioned data sources and dashboard JSON.
  - Dashboard panels: Cluster Member Status (pie/stat), Active Ring Epoch, Request Throughput & Error Rate (zero error line), p50/p99 Latency graph, Actual Replication Factor gauge, and Rebalance Progress.
- **Acceptance criteria:**
  - `docker compose up -d` starts full environment cleanly on any machine.
- **Verification:**
  - Open `http://localhost:3000` in browser; see all 5 nodes green and metrics live.
- **Files touched:** `deploy/docker-compose.yml`, `deploy/prometheus.yml`, `deploy/grafana/dashboards/cluster-overview.json`.
- **Estimated scope:** Medium (3-4 config files).

#### Task 5.6: The Signature Chaos Benchmark & Verification Suite
- **Description:** Build `chaos-runner` module:
  1. Spawns 500 concurrent client threads issuing 80% GET / 20% SET against random nodes with 1 KB values.
  2. Runs baseline traffic for 20 seconds.
  3. Issues `docker kill -9` against a random cluster node.
  4. Keeps load running for 40 seconds during failure detection and re-replication.
  5. Restarts the killed node and observes rejoin rebalancing under load.
  6. **Verifier Model:** Compares final replica values against recorded acknowledged writes.
- **Acceptance criteria:**
  - **Failed client requests == 0** (with 1 client retry).
  - Final consistency check finds 0 divergent keys.
  - Generates automated markdown benchmark report (`CHAOS_RESULTS.md`).
- **Verification:**
  - Execute full benchmark: `make demo` or `mvn test -pl chaos-runner`.
- **Files touched:** `chaos-runner/src/main/java/.../ChaosRunner.java`, `chaos-runner/src/main/java/.../LoadGenerator.java`, `chaos-runner/src/main/java/.../ConsistencyChecker.java`.
- **Estimated scope:** Large (5 files).

### Phase 5 Checkpoint & Final Project Demo
- [ ] Zero-downtime join and death re-replication tests green.
- [ ] Docker Compose cluster up with Grafana dashboard running.
- [ ] **The Headline Demo:** Run `make demo`. A node is violently killed under 500 concurrent clients; Grafana displays the kill annotation; the client error rate remains strictly **0**; replication factor dips and recovers to 3; benchmark report outputs 100% verified.

---

## Summary Matrix of the 5 Phases

| Phase | Core Capability | Verifying Test / Demo | Primary Tools |
|---|---|---|---|
| **Phase 1** | Foundations & Single-Node Store | `redis-benchmark` > 50k ops/sec; TTL lazy+active sweep | Java 21, Netty 4 (RESP), HLC, JUnit 5 |
| **Phase 2** | Consistent Ring & Static Cluster Routing | Write on Node 1, Read from Node 3 via `redis-cli` | Murmur3, 128 Vnodes, Netty Binary RPC |
| **Phase 3** | Leaderless Quorum & Fault Tolerance | Kill 1 node manually; writes ($W=2$) and reads still succeed | Virtual Threads, Hedged Reads, Hinted Handoff |
| **Phase 4** | SWIM Gossip & Dynamic Membership | Auto-detect `kill -9` in < 4.5s; refutation prevents GC false alarms | SWIM Protocol, Ping-Req, `cache-sim` |
| **Phase 5** | Self-Healing Rebalancer & Chaos Demo | **Signature Demo:** Kill random node under 500 clients, **0 errors** | Docker Compose, Prometheus, Grafana, Chaos Runner |

---

## Suggested Next Immediate Action
Now that the 5 phases are formally specified with acceptance criteria and verification commands, we can initialize **Phase 1, Task 1.1** (scaffolding the multi-module Maven structure and `cache-core`).

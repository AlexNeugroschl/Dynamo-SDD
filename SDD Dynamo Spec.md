# **Dynamo Implementation Specification**

## **System Scope & Interface**

* **Data Model & Assumptions:** Single-key operations on objects under 1 MB with no ACID isolation guarantees; keys are strings hashed via MD5 into a 128-bit identifier space, and values are opaque byte arrays stored in a trusted internal environment (no authentication/authorization).  
* **Programming Language:** Java  
* **API (HTTP):**  
  * get(key) — returns either a single object or a list of causally unrelated conflicting objects, along with an opaque context.  
  * put(key, context, object) — persists the object at the key's replicas using the context from a prior read to establish causality.  
* **Default Quorum Configuration:** Configurable $(N,R,W)$ per instance, defaulting to $(3,2,2)$ so that $R+W>N$.  
* **SLA Basis:** All latency SLOs are measured at the **99.9th percentile** rather than mean or median, targeting an end-to-end client SLA of under 300ms at the 99.9th percentile.

## **Components**

### **1\. Monitoring & Control UI**

* **OpenTelemetry:** Instruments each node to emit request latencies (read/write), RocksDB operation latencies, request counts per node, hinted handoff queue depth, and divergent version counts.  
* **Prometheus:** Scrapes and stores component SLIs and computes rolling 99.9th percentile latencies and load imbalance ratios (fraction of nodes deviating \>15% from average load).  
* **Grafana:** Displays system health, 99.9th percentile vs. average latencies, ring load balance, and background sync activity.  
* **Control UI:**  
  * Client interface for issuing GET and POST/PUT requests (and displaying/merging divergent versions).  
  * Cluster administration controls to issue explicit **node join** and **node remove** commands (matching Dynamo's admin-driven membership model).  
  * Embedded/linked Grafana metrics view.  
* **SLI / SLO:** Metrics visibility lag under 3 seconds; UI control actions respond within 3 seconds (99.9th percentile).

### **2\. Data Storage**

* **Local Persistence Engine:** Pluggable persistence interface backed by **RocksDB** on each node, storing string keys mapped to their versioned objects and opaque context metadata.  
* **Partition Isolation:** Because Strategy 3 uses fixed key ranges, each partition is stored in its own logical unit/file so partitions can be transferred or archived directly without scanning the entire key space.  
* **Hinted Handoff Store:** A separate local RocksDB store/namespace holds hinted replicas (tagged with their intended primary node) so they can be scanned independently of primary data.  
* **Write Buffering:**  
  * Each node maintains an in-memory object buffer that absorbs writes and is periodically flushed to RocksDB by a background writer thread.  
  * Reads check the in-memory buffer first before querying RocksDB.  
  * To limit durability risk on node crashes, the coordinator designates **1 of the $N$ replicas** to perform a synchronous **durable write** directly to disk, while still returning to the client once any $W$ replicas respond.  
* **SLI / SLO:**  
  * Latency: Local read/write under 50ms at the 99.9th percentile (under 15ms for buffered writes).  
  * Throughput & Durability: Zero silent data drops on durable writes; track buffered writes lost on crash.

### **3\. Message Handling & Request Coordination**

* **Event-Driven Staged Pipeline:** Separates network I/O and message routing from processing work across dedicated thread pools (Spark/SEDA-style separation of routing threads from worker threads).  
* **Request Forwarding (Server-Driven Coordination):**  
  * Any node can receive a client get() or put().  
  * If the receiving node is not in the top $N$ nodes of the key's preference list, it forwards the request directly to a node in the top $N$ (zero-hop routing using local membership tables).  
  * Any of the top $N$ nodes may coordinate writes; to improve 99.9th percentile latency and read-your-writes consistency, the write coordinator is chosen as the node that replied fastest to the preceding read (recorded in context).  
* **Per-Request State Machine:** Each client request spawns a state machine instance on the coordinator that: (1) identifies the preference list, (2) dispatches replica requests, (3) waits for $R$ or $W$ replies within a timeout (failing if too few arrive), (4) runs syntactic reconciliation and builds the response context, and (5) performs asynchronous **read repair** by waiting briefly for late responses and updating stale replicas.  
* **Background Task Admission Control:** Monitors foreground 99th percentile storage latency (over a trailing 60-second window) and dynamically throttles time slices granted to background tasks (hinted handoff, Merkle sync, partition transfer) to protect foreground SLAs.  
* **SLI / SLO:** Per-hop routing and coordination overhead under 50ms at the 99.9th percentile; end-to-end request handling under 200ms at the 99.9th percentile.

### **4\. Failure Detection, Hinted Handoff & Anti-Entropy**

* **Local Failure Detection:** Purely local—node A treats node B as temporarily unreachable if B fails to respond to A's messages, immediately routes around B using alternate preference-list nodes, and periodically retries B to detect recovery. No global failure state is maintained.  
* **Hinted Handoff (Temporary Failures):** When a primary replica node is unreachable during a write, the coordinator sends the replica to the next healthy node in the preference list with metadata noting the intended recipient. The substitute node stores it in its separate hint store, periodically probes the intended node, transfers the object upon recovery, and deletes the local hint only after transfer succeeds.  
* **Anti-Entropy via Merkle Trees (Permanent Failures):**  
  * Each node maintains one Merkle tree per partition/key range it hosts (leaves \= hashes of individual key values; internal nodes \= hashes of children).  
  * Nodes sharing a partition periodically exchange root hashes; if roots differ, they traverse differing child branches down to the leaves and synchronize only the out-of-sync keys.  
* **SLI / SLO:**  
  * Failure detection timeout: under 100ms per failed RPC attempt to switch to a substitute node.  
  * Hinted handoff & Merkle sync: Background convergence tracked by hint delivery lag and out-of-sync key count without breaching foreground latency SLOs.

### **5\. Virtual Nodes & Ring Membership**

* **Consistent Hashing (Strategy 3):**  
  * The 128-bit MD5 hash space is divided into $Q$ equal-sized fixed partitions.  
  * Each of the $S$ nodes is assigned $Q/S$ tokens. When a node joins, it steals tokens evenly from existing nodes; when a node leaves, its tokens are redistributed to remaining nodes to preserve balance.  
  * Partition placement walks clockwise from the end of a partition, skipping duplicate physical nodes so the preference list contains distinct physical hosts.  
* **Gossip Membership & Seed Nodes:**  
  * Explicit admin join/leave commands are persisted as a timestamped membership history.  
  * Every **1 second**, each node contacts a random peer to reconcile membership histories and partition-to-node mappings so every node holds a full routing table.  
  * Designated **seed nodes** (configured statically or via a config service) ensure joining nodes discover the ring and prevent logical ring partitions.  
* **Partition Transfer on Join/Leave:** Existing owners offer affected partitions to the joining node and wait for confirmation before transferring to prevent duplicate transfers.  
* **SLI / SLO:**  
  * Ring/preference-list lookup latency: under 5ms at the 99.9th percentile.  
  * Load balance: Node request load stays within 15% of cluster mean under steady load.

### **6\. Replication & Sloppy Quorum**

* **Replication Scope:** Every key is replicated to the first $N$ **healthy** distinct physical nodes in its preference list (sloppy quorum), walking past temporarily unreachable nodes.  
* **Write Path (put):** Coordinator increments its vector clock entry, writes locally, sends the versioned object to the remaining $N-1$ highest-ranked reachable nodes, and returns success once at least $W-1$ remote acknowledgments arrive.  
* **Read Path (get):** Coordinator queries the $N$ highest-ranked reachable nodes, waits for $R$ responses, reconciles syntactically, returns the result, and asynchronously runs read repair on any stale replicas.  
* **SLI / SLO:** Quorum replication round-trip ($W$ writes or $R$ reads) under 100ms at the 99.9th percentile; 99.9% request completion without timeout.

### **7\. Consistency Handling & Versioning**

* **Vector Clocks:** Every object version carries a list of (node, counter) pairs. On a write, the coordinating node increments its own counter in the incoming context.  
* **Syntactic Reconciliation (Server-Side):** If all counters in version $A$'s clock are $\leq$ version $B$'s clock, $A$ is a causal ancestor of $B$ and is discarded automatically.  
* **Semantic Reconciliation (Client-Side):** If versions are causally unrelated (concurrent branches), get() returns all leaf versions along with a combined context. The client supplies its own merge function (e.g., union of cart items) and writes back the merged object with that context to collapse the branches. (An optional timestamp-based "last write wins" mode may be configured for clients that do not supply a merge function.)  
* **Vector Clock Truncation:** Each (node, counter) pair stores a last-updated timestamp. When a clock reaches a fixed threshold (e.g., **10 entries**), the oldest pair is evicted to bound metadata growth.  
* **SLI / SLO:** Syntactic reconciliation and vector clock comparison under 30ms at the 99.9th percentile.

## **Devil's Advocate: Known Tradeoffs & Failure Modes**

* **Vector Clock Truncation Anomalies:** Evicting the oldest (node, counter) pair at the 10-entry cap can erase causal ancestry, causing an older version to appear concurrent with a newer one and forcing unnecessary client reconciliation.  
* **Buffered Write Crash Window:** A node crash before the in-memory write buffer flushes loses un-persisted writes on that node; this is mitigated—not eliminated—by designating 1 of $N$ replicas for a synchronous durable write.  
* **Lost Hinted Replicas:** If a substitute node holding hints fails permanently before the primary recovers, those updates are lost from the hint queue and must wait for periodic Merkle tree anti-entropy to repair them.  
* **Strategy 3 Membership Coordination:** Fixed equal-sized partitions make bootstrapping and archiving fast, but adding or removing nodes requires coordinated token reassignment to keep $Q/S$ balance intact.  
* **Full-Membership Gossip Scaling:** Gossiping the entire routing table works well up to a few hundred nodes, but metadata and gossip bandwidth grow with cluster size.
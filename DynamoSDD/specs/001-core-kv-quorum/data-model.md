# Canonical Core Data Model

| Field | Constraint |
| --- | --- |
| NodeAddress.id | Stable unique nonblank physical ID |
| NodeAddress.url | Absolute HTTP peer URL |
| NodeConfig.partitions | Power of two, default 256, fixed cluster lifetime |
| NodeConfig.n | Integer >=1, default 3 |
| NodeConfig.r | Integer 1..n, default 2 |
| NodeConfig.w | Integer 1..n, default 2 |
| NodeConfig.requestTimeoutMs | Positive, default 180 |
| NodeConfig.rpcTimeoutMs | Positive <100ms, default 80 |
| NodeConfig.durableMode | ANY_W or REQUIRE_DURABLE_IN_W |
| NodeConfig.conflictMode | SEMANTIC or LWW |
| KeyValue.key | Nonblank UTF-8 <=8192 bytes |
| KeyValue.value | Opaque 0..1048575 bytes, JSON base64 |
| VectorClock.entries | Immutable node->Entry, increment truncates to cap default 10 |
| VectorClock.Entry.counter | Positive long, exceeds context/prior local allocation across restart |
| VectorClock.Entry.timestamp | Epoch ms, truncation only |
| VersionedValue.value | Value bound and defensive copies |
| VersionedValue.clock | Nonnull clock |
| VersionedValue.timestamp | Epoch ms, optional LWW |
| VersionedValue.writer | Nonblank coordinator ID |
| CausalContext.clock | Merged leaves, opaque URL-base64 JSON, malformed/oversize rejected |
| CausalContext.coordinator | Nullable fastest prior read hint |
| Ring.partition | 0..Q-1 from unsigned MD5 |
| Ring.preferenceList | Clockwise distinct active physical IDs |
| Store.Hint.target | Intended primary ID |
| Store.Hint.partition | Original partition |
| Store.Hint.versions | Nonempty reconciled leaves, snapshot-checked delete |

PUT allocate -> dispatch -> W (+durable strict) -> response. Timeouts can leave partial writes. Buffer -> flush/durable merge -> disk. Hint -> durable confirmed delivery -> conditional deletion. GET -> R -> reconcile -> respond -> repair.

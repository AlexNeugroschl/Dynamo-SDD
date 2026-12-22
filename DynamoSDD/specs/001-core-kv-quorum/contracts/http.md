# Core HTTP and Java Contracts

JSON UTF-8; bytes standard base64; errors contain error string. GET /health returns node/status. GET /v1/kv?key=... returns {versions:[{value,clock,timestamp,writer}],context}; quorum-confirmed miss 404. PUT /v1/kv accepts {key,value,context?}, returns {context}; null/empty context starts root. POST /internal/read {key} returns {versions} including hints. POST /internal/write {key,versions,durable,hintTarget?} acknowledges only accepted buffer/requested fsync.

400 invalid input/context, 413 oversize, 404 quorum miss, 503 quorum/overload/deadline/storage, 405 bad method. Local miss never bypasses R. X-Dynamo-Forwarded bounds recursion; forwarding preserves remaining deadline.

## Java Boundaries for Parallel Tasks

Package io.dynamo. Json shared Jackson helper. NodeAddress(String id,String url).
VectorClock(Map<String,Entry> entries), nested Entry(long counter,long timestamp); empty(), merge(Collection<VectorClock>), increment(String node,long counter,long timestamp,int cap), compare(VectorClock) -> BEFORE/AFTER/EQUAL/CONCURRENT.
VersionedValue(byte[] value,VectorClock clock,long timestamp,String writer). Versioning.reconcile(Collection<VersionedValue>) and lww(Collection<VersionedValue>) -> List<VersionedValue>.
Ring(int partitions,List<NodeAddress> nodes): partition(String), preferenceList(String) -> all nodes clockwise, owners(int partition,int n), assignments() -> Map<Integer,String>. Balanced deterministic contiguous primary blocks.

Store extends AutoCloseable, methods throw IOException: read(int,String) -> List<VersionedValue> (primary+hints); write(int,String,List<VersionedValue>,boolean); writeHint(String,int,String,List<VersionedValue>,boolean); scan(int) -> Map<String,List<VersionedValue>> primary only; hints() -> List<Hint>; deleteHint(Hint) snapshot checked; flush(); nextCounter(String,long) -> long; getMetadata(String) -> byte[]; putMetadata(String,byte[]); bufferedCount() -> int; crash() no flush; close() flush. Store.Hint(String target,int partition,String key,List<VersionedValue> versions,long createdAt). RocksStore(Path,int,Metrics).

Metrics(String nodeId,int prometheusPort), negative disables listener, AutoCloseable: record(String stage,String operation,long nanos); increment(String name); add(String name,long delta); gauge(String name,double value); foregroundP99Millis(); collect() -> Collection<MetricData>. Stages request/routing/coordination/quorum/storage/buffer/ring/reconciliation/ui. dynamo_ names. Background storage excluded from foreground sampling. DynamoNode owns/terminates executors before closing storage/metrics.

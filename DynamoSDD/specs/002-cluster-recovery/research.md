# Recovery Research

- Decision: deterministic explicit admin history, sync persistence, seed-first joining and 1s random gossip. Rationale: source design with local failure state; alternative consensus is outside scope. [Dynamo paper](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf).
- Decision: revision-check hints after durable acknowledgment; delete-on-send loses concurrent newer writes.
- Decision: stable binary Merkle key buckets with full causality/payload hashing; payload-only hides clock divergence.
- Decision: idempotent offers before durable merge, retain donors; early deletion risks only source.
- Decision: 60s foreground p99 controls bounded background slices; exclude maintenance samples.
- Tradeoffs tested: false concurrency, lost hints, full-history overhead, concurrent membership and interrupted transfer. No unresolved clarification.


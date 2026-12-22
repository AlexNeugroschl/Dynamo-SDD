# Canonical Recovery Model

| Field | Constraint |
| --- | --- |
| MembershipEvent.id | Unique immutable event ID |
| MembershipEvent.node | Valid 001 NodeAddress |
| MembershipEvent.action | JOIN or REMOVE, explicit admin only |
| MembershipEvent.timestamp | Positive logical epoch ms beyond observed events |
| MembershipEvent.origin | Stable issuer, deterministic tie-break |
| ClusterState.events | Durable ordered deduplicated history, latest event/node active |
| ClusterState.active | Nonempty immutable snapshot sorted by ID |
| PeerFailure.until | Local monotonic retry deadline, never global removal |
| MerkleTree.depth | Fixed shared key-hash prefix depth |
| MerkleTree.hashes | Canonical full-version hashes, equal subtree skips |
| TransferOffer.partition | Valid fixed partition |
| TransferOffer.token | Idempotent source/target/partition/revision |
| TransferOffer.confirmed | Required before durable import |
| BackgroundAdmission.window | Trailing 60s foreground samples only |
| BackgroundAdmission.budget | Reduced/denied above p99 budget; bounded tick |

Hints reuse 001 Store.Hint. Persist event -> publish ring -> offer -> confirm -> durable merge -> repeat repair. Timeout -> local cooldown/retry, never removal.


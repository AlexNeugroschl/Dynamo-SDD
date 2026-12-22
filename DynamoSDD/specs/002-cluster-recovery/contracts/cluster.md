# Cluster Contracts

GET /admin/cluster -> node, active/history, local liveness and partition ownership.
POST /admin/join {id,url} -> durable membership; POST /admin/remove {id} rejects unknown/final member.
POST /internal/gossip {events:[...]} -> durable merged history.
POST /internal/merkle {partition,path?} -> subtree/child hashes.
POST /internal/scan {partition,bucket} -> bucket keys/versions.
POST /internal/offer {partition,source,token} -> {confirmed:true,token}.
POST /internal/transfer {partition,token,entries} -> durable ack only after confirmed offer.

Core errors/deadlines apply. Bounded transfer batches, merging not replacing, idempotent tokens, source retention and background admission. Local liveness is not gossip removal.


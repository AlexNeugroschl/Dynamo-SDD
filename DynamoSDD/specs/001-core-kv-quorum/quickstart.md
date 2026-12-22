# Core Validation

Run mvn verify from DynamoSDD for unit/HTTP/crash/fault/SLI tests; mvn package -DskipTests builds target/dynamo.jar. scripts/cluster.ps1 start starts local nodes. java -jar target/dynamo.jar --config config/single.json runs 1/1/1.

PUT /v1/kv {"key":"cart","value":"aGVsbG8="}, GET /v1/kv?key=cart returns bytes/context. Supply context to supersede; concurrent writes yield siblings. Missing key 404, oversized value 413, bad context 400. scripts/verify.ps1 checks Spec Kit/tests. scripts/benchmark.ps1 measures workload separately; functional tests are not SLO proof.

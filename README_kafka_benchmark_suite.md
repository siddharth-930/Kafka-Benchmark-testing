# Kafka / KRaft / Debezium benchmark suite

## What is included
- `kafka_enterprise_benchmark_suite.sh`
  - Runs storage tests inside existing broker/controller pods
  - Creates a temporary Kafka client pod using the same broker image
  - Runs Kafka producer and consumer perf tests
  - Collects Debezium / Kafka Connect REST status and recent logs
- `kafka_storageclass_benchmark_pod.yaml`
  - Creates a new PVC and a benchmark pod to test the storage class in isolation
- `kafka_benchmark_client_pod.yaml`
  - Simple client pod template for Kafka CLI tests

## Recommended execution order
1. `discover`
2. `storage-existing-pods`
3. `kafka-perf`
4. `connect-check <connector-name>`

## Example commands
```bash
chmod +x kafka_enterprise_benchmark_suite.sh
./kafka_enterprise_benchmark_suite.sh discover
./kafka_enterprise_benchmark_suite.sh storage-existing-pods
./kafka_enterprise_benchmark_suite.sh kafka-perf
./kafka_enterprise_benchmark_suite.sh connect-check my-debezium-connector
```

## Important safety note
- Storage tests are intrusive. Run one pod at a time.
- Do not run controller tests on all controllers in parallel.
- Prefer maintenance window or low-traffic period for storage tests.

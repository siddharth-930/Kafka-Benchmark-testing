#!/usr/bin/env bash
set -euo pipefail

# Enterprise-style Kafka / KRaft / Debezium benchmark helper
# Run this from a bastion / admin host that already has kubectl access.
# Modes:
#   discover
#   storage-existing-pods
#   create-client-pod
#   kafka-perf
#   connect-check <connector-name>
#   cleanup-client-pod
#
# NOTE:
# 1) Storage tests on EXISTING broker/controller pods are intrusive. Run ONE pod at a time.
# 2) Do not run controller storage tests on all 5 controllers in parallel.
# 3) Use the separate YAML template for same-storageclass isolated tests.

NS="${NS:-kafka}"
CLUSTER="${CLUSTER:-dc-kafka}"
BOOTSTRAP="${BOOTSTRAP:-${CLUSTER}-kafka-bootstrap.${NS}.svc.cluster.local:9092}"
DATA_DIR="${DATA_DIR:-/var/lib/kafka/data-0}"
CLIENT_POD="${CLIENT_POD:-kafka-bench-client}"
TOPIC_PREFIX="${TOPIC_PREFIX:-bench}"
CONNECT_LABEL="${CONNECT_LABEL:-app.kubernetes.io/name=debezium-connect}"
WORKDIR="${WORKDIR:-$PWD/benchmark-artifacts-$(date +%Y%m%d-%H%M%S)}"
CTRL_BASELINE_IOPS="${CTRL_BASELINE_IOPS:-250}"
BROKER_BASELINE_MBPS="${BROKER_BASELINE_MBPS:-100}"
BROKER_JOB_SIZE="${BROKER_JOB_SIZE:-6G}"
CTRL_JOB_SIZE="${CTRL_JOB_SIZE:-2G}"

mkdir -p "$WORKDIR"

log() { printf '\n[%s] %s\n' "$(date +'%F %T')" "$*"; }
fail() { echo "ERROR: $*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || fail "Required command not found: $1"; }

need kubectl
need awk
need grep
need sed
need date
need python3

get_pods() {
  local role="$1"
  kubectl get pod -n "$NS" -l "strimzi.io/cluster=${CLUSTER},strimzi.io/pool-name=${role}" \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | sed '/^$/d'
}

first_pod() {
  local role="$1"
  get_pods "$role" | head -n1
}

get_kafka_image() {
  local broker
  broker="$(first_pod brokers)"
  [ -n "$broker" ] || fail "No broker pod found"
  kubectl get pod "$broker" -n "$NS" -o jsonpath='{.spec.containers[?(@.name=="kafka")].image}'
}

check_fio_in_pod() {
  local pod="$1"
  kubectl exec -n "$NS" "$pod" -- sh -lc 'command -v fio >/dev/null 2>&1'
}

select_fio_engine() {
  local pod="$1"
  if kubectl exec -n "$NS" "$pod" -- sh -lc 'fio --enghelp 2>/dev/null | grep -qw libaio'; then
    echo "libaio"
  elif kubectl exec -n "$NS" "$pod" -- sh -lc 'fio --enghelp 2>/dev/null | grep -qw io_uring'; then
    echo "io_uring"
  else
    echo "sync"
  fi
}

precheck_space() {
  local pod="$1"
  kubectl exec -n "$NS" "$pod" -- sh -lc "df -h ${DATA_DIR}; df -Pk ${DATA_DIR} | tail -1"
}

write_controller_fio_job() {
  local outfile="$1"
  cat > "$outfile" <<EOF_JOB
[global]
directory=${DATA_DIR}
thread=1
group_reporting=1
time_based=1
ramp_time=10
runtime=60
size=${CTRL_JOB_SIZE}
create_on_open=1
unlink=1
randrepeat=0
norandommap=1
eta=never
status_interval=5
lat_percentiles=1
percentile_list=50:90:95:99:99.9
ioengine=sync
iodepth=1

[ctrl_4k_sync_baseline]
rw=write
bs=4k
direct=0
fdatasync=1
rate_iops=${CTRL_BASELINE_IOPS}
stonewall

[ctrl_4k_sync_peak]
rw=write
bs=4k
direct=0
fdatasync=1
stonewall
EOF_JOB
}

write_broker_fio_job() {
  local outfile="$1"
  local engine="$2"
  cat > "$outfile" <<EOF_JOB
[global]
directory=${DATA_DIR}
thread=1
group_reporting=1
time_based=1
ramp_time=10
runtime=60
size=${BROKER_JOB_SIZE}
create_on_open=1
unlink=1
randrepeat=0
norandommap=1
eta=never
status_interval=5
lat_percentiles=1
percentile_list=50:90:95:99:99.9
ioengine=${engine}

[broker_64k_write_baseline]
rw=write
bs=64k
direct=1
iodepth=8
rate=${BROKER_BASELINE_MBPS}m
stonewall

[broker_64k_write_peak]
rw=write
bs=64k
direct=1
iodepth=8
stonewall

[broker_1m_write_peak]
rw=write
bs=1m
direct=1
iodepth=8
stonewall

[broker_1m_read_recovery]
rw=read
bs=1m
direct=1
iodepth=8
stonewall
EOF_JOB
}

run_storage_one_pod() {
  local role="$1"
  local pod="$2"
  local job_local="$WORKDIR/${pod}-${role}.fio"
  local job_remote="/tmp/${pod}-${role}.fio"
  local out_remote="/tmp/${pod}-${role}.json"
  local out_local="$WORKDIR/${pod}-${role}.json"
  local engine="sync"

  log "Precheck disk space for ${pod}"
  precheck_space "$pod" | tee "$WORKDIR/${pod}-space.txt"

  if ! check_fio_in_pod "$pod"; then
    cat <<EOF_MSG
FIO is not installed inside ${pod}.
Use the YAML test pod template for same-storageclass testing,
or use an internal benchmark image / sidecar that contains fio.
EOF_MSG
    return 1
  fi

  if [ "$role" = "brokers" ]; then
    engine="$(select_fio_engine "$pod")"
    write_broker_fio_job "$job_local" "$engine"
  else
    write_controller_fio_job "$job_local"
  fi

  log "Copying fio job to ${pod}"
  kubectl cp "$job_local" "$NS/$pod:$job_remote"

  log "Running fio on ${pod} (role=${role})"
  kubectl exec -n "$NS" "$pod" -- sh -lc "fio --output-format=json+ --output=${out_remote} ${job_remote}" \
    | tee "$WORKDIR/${pod}-${role}.stdout.txt"

  log "Copying fio JSON result from ${pod}"
  kubectl cp "$NS/$pod:$out_remote" "$out_local"

  log "Quick summary from ${out_local}"
  OUT_LOCAL="$out_local" python3 - <<'PY'
import json, os
p = os.environ['OUT_LOCAL']
with open(p) as f:
    data = json.load(f)
for job in data.get('jobs', []):
    if job.get('write', {}).get('io_bytes', 0) > 0:
        w = job['write']
        lat = w.get('lat_ns', {})
        pct = lat.get('percentile', {})
        print(f"{job['jobname']}: write_bw={w.get('bw_bytes',0)/1048576:.2f} MiB/s write_iops={w.get('iops',0):.2f} avg_lat_ms={lat.get('mean',0)/1e6:.3f} p99_ms={float(pct.get('99.000000',0))/1e6:.3f} p99.9_ms={float(pct.get('99.900000',0))/1e6:.3f}")
    if job.get('read', {}).get('io_bytes', 0) > 0:
        r = job['read']
        lat = r.get('lat_ns', {})
        pct = lat.get('percentile', {})
        print(f"{job['jobname']}: read_bw={r.get('bw_bytes',0)/1048576:.2f} MiB/s read_iops={r.get('iops',0):.2f} avg_lat_ms={lat.get('mean',0)/1e6:.3f} p99_ms={float(pct.get('99.000000',0))/1e6:.3f} p99.9_ms={float(pct.get('99.900000',0))/1e6:.3f}")
PY
}

discover() {
  log "Namespace: $NS"
  log "Cluster:   $CLUSTER"
  log "Bootstrap: $BOOTSTRAP"
  log "Workdir:   $WORKDIR"
  echo
  echo "Controllers:"
  get_pods controllers || true
  echo
  echo "Brokers:"
  get_pods brokers || true
  echo
  echo "Kafka image:"
  get_kafka_image || true
}

create_client_pod() {
  local image
  image="$(get_kafka_image)"
  log "Using broker image for client pod: ${image}"
  cat <<EOF_YAML | kubectl apply -n "$NS" -f -
apiVersion: v1
kind: Pod
metadata:
  name: ${CLIENT_POD}
  labels:
    app: kafka-bench-client
spec:
  restartPolicy: Never
  containers:
  - name: kafka-client
    image: ${image}
    command: ["sh", "-c", "sleep 86400"]
    resources:
      requests:
        cpu: "500m"
        memory: "512Mi"
      limits:
        cpu: "2"
        memory: "2Gi"
EOF_YAML
  kubectl wait --for=condition=Ready pod/${CLIENT_POD} -n "$NS" --timeout=180s
}

cleanup_client_pod() {
  kubectl delete pod "$CLIENT_POD" -n "$NS" --ignore-not-found=true
}

ensure_topic() {
  local topic="$1"
  local partitions="$2"
  kubectl exec -n "$NS" "$CLIENT_POD" -- sh -lc \
    "kafka-topics.sh --bootstrap-server ${BOOTSTRAP} --create --if-not-exists --topic ${topic} --partitions ${partitions} --replication-factor 3 --config min.insync.replicas=2 --config compression.type=producer"
}

run_producer_perf() {
  local topic="$1"
  local scenario="$2"
  local records="$3"
  local size="$4"
  local throughput="$5"
  local compression="$6"
  local linger="$7"
  local batch="$8"

  log "Producer perf: ${scenario}"
  kubectl exec -n "$NS" "$CLIENT_POD" -- sh -lc \
    "kafka-producer-perf-test.sh \
      --topic ${topic} \
      --num-records ${records} \
      --record-size ${size} \
      --throughput ${throughput} \
      --producer-props \
        bootstrap.servers=${BOOTSTRAP} \
        acks=all \
        enable.idempotence=true \
        compression.type=${compression} \
        linger.ms=${linger} \
        batch.size=${batch} \
        max.in.flight.requests.per.connection=5 \
        request.timeout.ms=30000 \
        delivery.timeout.ms=120000 \
        buffer.memory=268435456" \
    | tee "$WORKDIR/${scenario}.producer.txt"
}

run_consumer_perf() {
  local topic="$1"
  local scenario="$2"
  local records="$3"
  local group="${scenario}-cg"

  log "Consumer perf: ${scenario}"
  kubectl exec -n "$NS" "$CLIENT_POD" -- sh -lc \
    "kafka-consumer-perf-test.sh \
      --bootstrap-server ${BOOTSTRAP} \
      --topic ${topic} \
      --group ${group} \
      --timeout 600000 \
      --show-detailed-stats \
      --num-records ${records} \
      --command-property fetch.max.bytes=52428800 \
      --command-property max.partition.fetch.bytes=1048576 \
      --command-property client.id=${scenario}-consumer" \
    | tee "$WORKDIR/${scenario}.consumer.txt"
}

kafka_perf() {
  create_client_pod

  local t1="${TOPIC_PREFIX}.normal.1k"
  local t2="${TOPIC_PREFIX}.durable.4k"
  local t3="${TOPIC_PREFIX}.ceiling.4k"

  ensure_topic "$t1" 30
  ensure_topic "$t2" 30
  ensure_topic "$t3" 30

  # Scenario A: realistic normal enterprise producer
  run_producer_perf "$t1" "normal-1k-lz4-5kps" 300000 1024 5000 lz4 5 131072
  run_consumer_perf "$t1" "normal-1k-lz4-5kps" 300000

  # Scenario B: durable 4k payload at controlled rate, still acks=all
  run_producer_perf "$t2" "durable-4k-lz4-2500ps" 150000 4096 2500 lz4 5 131072
  run_consumer_perf "$t2" "durable-4k-lz4-2500ps" 150000

  # Scenario C: ceiling test, removes throughput cap to find broker-side limit
  run_producer_perf "$t3" "ceiling-4k-none-unlimited" 300000 4096 -1 none 5 131072
  run_consumer_perf "$t3" "ceiling-4k-none-unlimited" 300000

  log "Kafka perf suite complete. Results saved in ${WORKDIR}"
}

connect_http_get() {
  local pod="$1"
  local path="$2"
  kubectl exec -n "$NS" "$pod" -- sh -lc \
    "(command -v curl >/dev/null 2>&1 && curl -s http://127.0.0.1:8083${path}) || (command -v wget >/dev/null 2>&1 && wget -qO- http://127.0.0.1:8083${path})"
}

connect_check() {
  local connector="${1:-}"
  [ -n "$connector" ] || fail "Usage: $0 connect-check <connector-name>"

  local pod
  pod="$(kubectl get pod -n "$NS" -l "$CONNECT_LABEL" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  [ -n "$pod" ] || fail "No Debezium / Kafka Connect pod found with label: $CONNECT_LABEL"

  log "Collecting REST status for connector ${connector} from pod ${pod}"
  connect_http_get "$pod" "/" | tee "$WORKDIR/connect-root.json" || true
  connect_http_get "$pod" "/connectors" | tee "$WORKDIR/connectors.json" || true
  connect_http_get "$pod" "/connectors/${connector}/status" | tee "$WORKDIR/${connector}.status.json" || true
  connect_http_get "$pod" "/connectors/${connector}/config" | tee "$WORKDIR/${connector}.config.json" || true

  log "Recent Debezium / Connect logs"
  kubectl logs -n "$NS" "$pod" --since=15m | tee "$WORKDIR/${connector}.logs.txt" || true

  cat <<EOF_NOTE | tee "$WORKDIR/${connector}.notes.txt"
IMPORTANT Debezium metrics to track during benchmark:
- Debezium snapshot metrics: SnapshotRunning, RemainingTableCount, QueueRemainingCapacity, SnapshotDurationInSeconds
- Debezium streaming metrics: MilliSecondsBehindSource, QueueRemainingCapacity, TotalNumberOfEventsSeen, Connected
- Kafka Connect source-task metrics: source-record-poll-rate, source-record-write-rate, source-record-active-count
- Kafka Connect worker metrics: task-count, connector-running-task-count, rebalance-avg-time-ms
EOF_NOTE

  log "Connect status collection complete. Files saved in ${WORKDIR}"
}

storage_existing_pods() {
  log "Running CONTROLLER storage tests one by one"
  while read -r pod; do
    [ -n "$pod" ] || continue
    run_storage_one_pod controllers "$pod"
  done < <(get_pods controllers)

  log "Running BROKER storage tests one by one"
  while read -r pod; do
    [ -n "$pod" ] || continue
    run_storage_one_pod brokers "$pod"
  done < <(get_pods brokers)
}

usage() {
  cat <<EOF
Usage: $0 <mode> [args]

Modes:
  discover
  storage-existing-pods
  create-client-pod
  kafka-perf
  connect-check <connector-name>
  cleanup-client-pod

Useful environment overrides:
  NS=kafka
  CLUSTER=dc-kafka
  BOOTSTRAP=dc-kafka-kafka-bootstrap.kafka.svc.cluster.local:9092
  DATA_DIR=/var/lib/kafka/data-0
  CTRL_BASELINE_IOPS=250
  BROKER_BASELINE_MBPS=100
  BROKER_JOB_SIZE=6G
  CTRL_JOB_SIZE=2G
EOF
}

MODE="${1:-}"
case "$MODE" in
  discover) discover ;;
  storage-existing-pods) storage_existing_pods ;;
  create-client-pod) create_client_pod ;;
  kafka-perf) kafka_perf ;;
  connect-check) shift; connect_check "$@" ;;
  cleanup-client-pod) cleanup_client_pod ;;
  *) usage; exit 1 ;;
esac

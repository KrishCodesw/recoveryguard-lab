#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

# Run from the repository root.
# Usage: scripts/rg-04-controller-quorum-loss.sh <run-id> <topic> <output-dir>

RUN_ID="${1:-}"
TOPIC="${2:-}"
OUTPUT_DIR="${3:-}"
PROJECT="${RG04_COMPOSE_PROJECT:-recoveryguard-rg04-${RUN_ID:-invalid}}"
JAR="ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar"
COUNT="${RG04_RECORD_COUNT:-5000}"
PAYLOAD_BYTES="${RG04_PAYLOAD_BYTES:-512}"
INTERVAL_MS="${RG04_INTERVAL_MS:-10}"
HOLD_SECONDS="${RG04_QUORUM_OUTAGE_SECONDS:-12}"
TIMEOUT_SECONDS="${RG04_TIMEOUT_SECONDS:-180}"
KEEP_TOPOLOGY="${RG04_KEEP_TOPOLOGY:-0}"
CONTROLLERS=(rg02-controller-1 rg02-controller-2 rg02-controller-3)
FAILED_CONTROLLERS=(rg02-controller-2 rg02-controller-3)
BROKERS=(rg02-broker-101 rg02-broker-102 rg02-broker-103 rg02-broker-104 rg02-broker-105 rg02-broker-106)
INTERNAL="rg02-broker-101:19092,rg02-broker-102:19092,rg02-broker-103:19092,rg02-broker-104:19092,rg02-broker-105:19092,rg02-broker-106:19092"
EXTERNAL="localhost:29101,localhost:29102,localhost:29103,localhost:29104,localhost:29105,localhost:29106"
RUN_DIR="$OUTPUT_DIR/$RUN_ID"
MANIFEST="$RUN_DIR/manifest.json"
LEDGER="$RUN_DIR/events.jsonl"
REPORT="$OUTPUT_DIR/reports/$RUN_ID-verification.json"
BUNDLE="$OUTPUT_DIR/reports/$RUN_ID-evidence.json"
PRODUCER_PID=""
COMPOSE_STARTED=0
FAILURE_STARTED=0
FAILURE_ENDED=0
QUORUM_PROBE_TOPIC=""

[[ -n "$RUN_ID" && -n "$TOPIC" && -n "$OUTPUT_DIR" ]] || {
  echo "Usage: $0 <run-id> <topic> <output-dir>" >&2; exit 2;
}
[[ "$RUN_ID" =~ ^[A-Za-z0-9._-]{1,80}$ && "$TOPIC" =~ ^[A-Za-z0-9._-]{1,249}$ ]] || {
  echo "Invalid run ID or topic." >&2; exit 2;
}
case "$OUTPUT_DIR" in runs|runs/*) ;; *) echo "OUTPUT_DIR must be under runs/." >&2; exit 2 ;; esac
for value in "$COUNT" "$PAYLOAD_BYTES" "$INTERVAL_MS" "$HOLD_SECONDS" "$TIMEOUT_SECONDS"; do
  [[ "$value" =~ ^[1-9][0-9]*$ ]] || { echo "Numeric settings must be positive integers." >&2; exit 2; }
done
[[ "$KEEP_TOPOLOGY" == "0" || "$KEEP_TOPOLOGY" == "1" ]] || {
  echo "RG04_KEEP_TOPOLOGY must be 0 or 1." >&2
  exit 2
}
if ! command -v jq >/dev/null 2>&1 || ! command -v timeout >/dev/null 2>&1; then
  echo "jq and GNU timeout are required." >&2
  exit 2
fi
[[ -s "$JAR" ]] || { echo "Build the ground-truth JAR first." >&2; exit 2; }
[[ ! -e "$RUN_DIR" ]] || { echo "Run output already exists: $RUN_DIR" >&2; exit 2; }

java_path() {
  if command -v cygpath >/dev/null 2>&1; then cygpath -w "$1"; else printf '%s\n' "$1"; fi
}
JAR_PATH="$(java_path "$JAR")"
OUTPUT_JAVA="$(java_path "$OUTPUT_DIR")"
REPORT_JAVA="$(java_path "$REPORT")"
BUNDLE_JAVA="$(java_path "$BUNDLE")"
mkdir -p "$OUTPUT_DIR/reports"

dc() { docker compose --project-name "$PROJECT" -f docker-compose.rg02.yml "$@"; }
admin() {
  local service="$1"; shift
  dc exec -T "$service" "/opt/kafka/bin/$1" --bootstrap-server "$INTERNAL" "${@:2}"
}
quorum_status() {
  dc exec -T rg02-controller-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-controller rg02-controller-1:9093 describe --status
}
broker_preflight() {
  local service pid failed=0
  local -a pids=()
  for service in "${BROKERS[@]}"; do
    dc exec -T "$service" timeout --signal=TERM 10s /opt/kafka/bin/kafka-broker-api-versions.sh \
      --bootstrap-server "$service:19092" >/dev/null 2>&1 &
    pids+=("$!")
  done
  for pid in "${pids[@]}"; do
    if ! wait "$pid"; then failed=1; fi
  done
  (( failed == 0 ))
}
broker_listener_preflight() {
  local service
  for service in "${BROKERS[@]}"; do
    dc exec -T "$service" timeout --signal=TERM 3s bash -c \
      'exec 3<>/dev/tcp/127.0.0.1/19092' >/dev/null 2>&1
  done
}
wait_for_brokers() {
  local deadline=$((SECONDS+TIMEOUT_SECONDS)) attempt=0
  until broker_preflight; do
    attempt=$((attempt+1))
    if (( SECONDS >= deadline )); then
      echo "Broker Admin API readiness failed after ${TIMEOUT_SECONDS}s (${attempt} failed checks)." >&2
      container_state_snapshot >&2 || true
      return 1
    fi
    echo "Broker Admin API is not ready (check ${attempt}); retrying." >&2
    sleep 2
  done
}
controller_roles_preflight() {
  local service roles
  for service in "${CONTROLLERS[@]}"; do
    roles="$(dc exec -T "$service" printenv KAFKA_PROCESS_ROLES | tr -d '\r')"
    [[ "$roles" == "controller" ]] || {
      echo "Refusing RG-04: $service has roles '$roles', not controller-only." >&2
      return 1
    }
  done
  for service in "${BROKERS[@]}"; do
    roles="$(dc exec -T "$service" printenv KAFKA_PROCESS_ROLES | tr -d '\r')"
    [[ "$roles" == "broker" ]] || {
      echo "Refusing RG-04: $service has roles '$roles', not broker-only." >&2
      return 1
    }
  done
}
container_running() {
  local container_id
  container_id="$(dc ps -a -q "$1")"
  [[ -n "$container_id" ]] || return 1
  [[ "$(docker inspect -f '{{.State.Running}}' "$container_id")" == "true" ]]
}
container_stopped() {
  local container_id
  container_id="$(dc ps -a -q "$1")"
  [[ -n "$container_id" ]] || return 1
  [[ "$(docker inspect -f '{{.State.Running}}' "$container_id")" == "false" ]]
}
controller_listener_preflight() {
  local service
  for service in "${CONTROLLERS[@]}"; do
    dc exec -T "$service" timeout --signal=TERM 3s bash -c \
      'exec 3<>/dev/tcp/127.0.0.1/9093' >/dev/null 2>&1
  done
}
wait_for_controllers() {
  local deadline=$((SECONDS+TIMEOUT_SECONDS)) service ready
  while (( SECONDS < deadline )); do
    ready=1
    for service in "${CONTROLLERS[@]}"; do
      if ! container_running "$service"; then ready=0; fi
    done
    if (( ready == 1 )) && controller_listener_preflight; then return 0; fi
    sleep 2
  done
  return 1
}
container_state_snapshot() {
  local service container_id
  for service in "${CONTROLLERS[@]}" "${BROKERS[@]}"; do
    container_id="$(dc ps -a -q "$service")"
    if [[ -n "$container_id" ]]; then
      docker inspect -f '{{.Name}} status={{.State.Status}} running={{.State.Running}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} error={{.State.Error}} health={{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container_id"
    else
      printf '%s\n' "$service MISSING"
    fi
  done
}
wait_for_quorum() {
  local deadline=$((SECONDS+TIMEOUT_SECONDS)) status voters
  while (( SECONDS < deadline )); do
    if status="$(quorum_status 2>/dev/null)" &&
       grep -Eq 'LeaderId:[[:space:]]*[0-9]+' <<< "$status" &&
       grep -Eq 'MaxFollowerLag:[[:space:]]*0([[:space:]]|$)' <<< "$status"; then
      voters="$(sed -n 's/^CurrentVoters:[[:space:]]*//p' <<< "$status")"
      if jq -e 'length == 3 and ([.[].id] | sort == [1,2,3])' <<< "$voters" >/dev/null; then
        printf '%s\n' "$status"
        return 0
      fi
    fi
    sleep 2
  done
  return 1
}
wait_for_controller_listener() {
  local service="$1" deadline=$((SECONDS+TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if container_running "$service" &&
       dc exec -T "$service" timeout --signal=TERM 3s bash -c \
         'exec 3<>/dev/tcp/127.0.0.1/9093' >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "Controller listener did not recover: $service" >&2
  return 1
}
wait_for_metadata_commit() {
  local topic="$1" log="$2" deadline=$((SECONDS+TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if timeout --signal=TERM 15s docker compose --project-name "$PROJECT" \
      -f docker-compose.rg02.yml exec -T rg02-broker-101 \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server rg02-broker-101:19092 \
      --create --if-not-exists --topic "$topic" --partitions 1 \
      --replication-factor 3 >> "$log" 2>&1; then
      return 0
    fi
    sleep 2
  done
  echo "A metadata write did not succeed after controller majority recovery: $topic" >&2
  return 1
}
restore_controllers_safely() {
  local probe_topic="rg04-recovery-probe-$RUN_ID"
  mkdir -p "$RUN_DIR"
  echo "Restoring controller 2 first."
  if ! container_running rg02-controller-2; then
    dc start rg02-controller-2 >> "$RUN_DIR/controller-restore-staged.log"
  fi
  wait_for_controller_listener rg02-controller-2 || {
    echo "Controller 2 listener did not recover; controller 3 will remain stopped." >&2
    return 1
  }
  if ! container_running rg02-controller-3; then
    echo "Controller 3 is still stopped. Proving the two-voter quorum before restoring it."
    wait_for_metadata_commit "$probe_topic" "$RUN_DIR/controller-majority-probe.log" || {
      echo "Two-voter metadata write failed; controller 3 will remain stopped." >&2
      return 1
    }
    quorum_status > "$RUN_DIR/controller-quorum-two-of-three.txt" || {
      echo "Could not record the two-voter quorum state; controller 3 will remain stopped." >&2
      return 1
    }
    echo "Two-controller quorum accepted a metadata write. Restoring controller 3."
    dc start rg02-controller-3 >> "$RUN_DIR/controller-restore-staged.log" || return 1
  fi
  wait_for_controllers || return 1
  wait_for_quorum || return 1
}
confirmed_count() {
  # The producer appends JSONL while this function reads it. Ignore the
  # final unterminated line so jq never parses a record mid-write.
  jq -Rsc '
    split("\n")[:-1]
    | map(select(length > 0) | fromjson)
    | map(select(.eventType == "ACK_CONFIRMED"))
    | length
  ' "$LEDGER"
}
record_clock() {
  local event="$1" timestamp
  timestamp="$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)"
  jq -cn --arg event "$event" --arg timestamp "$timestamp" \
    --arg source "Lab runner host clock" \
    '{event:$event,timestampUtc:$timestamp,source:$source}' >> "$RUN_DIR/fault-clock.jsonl"
  printf '%s\n' "$timestamp"
}
ground_truth() {
  java -jar "$JAR_PATH" "$1" --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" "${@:2}"
}
healthy_brokers() {
  wait_for_brokers
}

cleanup() {
  local status=$?
  trap - EXIT
  if [[ -n "$PRODUCER_PID" ]] && kill -0 "$PRODUCER_PID" 2>/dev/null; then
    kill "$PRODUCER_PID" 2>/dev/null || true
    wait "$PRODUCER_PID" 2>/dev/null || true
  fi
  if [[ "$COMPOSE_STARTED" -eq 1 ]]; then
    if [[ -d "$RUN_DIR" && ! -f "$RUN_DIR/compose-logs-final.log" ]]; then dc logs --no-color > "$RUN_DIR/compose-logs-final.log" 2>&1 || true; fi
    if [[ -d "$RUN_DIR" && ! -f "$RUN_DIR/container-state-on-exit.txt" ]]; then container_state_snapshot > "$RUN_DIR/container-state-on-exit.txt" 2>&1 || true; fi
    # Restore controllers in stages so a second metadata leader transition
    # cannot race the restart of both offline voters.
    if restore_controllers_safely && healthy_brokers; then
      if [[ "$status" -eq 0 && "$KEEP_TOPOLOGY" == "1" ]]; then
        cat > "$RUN_DIR/topology-preserved-for-product-validation.txt" <<EOF
compose_project=$PROJECT
compose_file=docker-compose.rg02.yml
bootstrap_servers=$EXTERNAL
kafka_version=4.4.0
cluster_id=4L6g3nShT-eMCtK--X86sw
EOF
        echo "RG-04 topology preserved for Product validation: $PROJECT ($EXTERNAL)"
      else
        dc down --volumes --remove-orphans >/dev/null 2>&1 || true
      fi
    else
      echo "SAFE-CLEANUP WARNING: quorum or broker health was not confirmed; topology left running." >&2
    fi
  fi
  if [[ "$FAILURE_STARTED" -eq 1 && "$FAILURE_ENDED" -eq 0 ]]; then
    ground_truth failure-end --failure-id "rg04-$RUN_ID-controller-majority" \
      --result failed --details "Runner exited before controller quorum recovery was confirmed." >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT

echo "Starting the dedicated-controller RG-02 topology."
COMPOSE_STARTED=1
dc up -d --wait --wait-timeout 300

java -jar "$JAR_PATH" create --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" \
  --topic "$TOPIC" --bootstrap-servers "$EXTERNAL" \
  --description "RG-04 dedicated KRaft controller quorum majority loss; brokers remain running." \
  > "$OUTPUT_DIR/reports/$RUN_ID-create.json"
mv "$OUTPUT_DIR/reports/$RUN_ID-create.json" "$RUN_DIR/run-create.json"
jq -e --arg id "$RUN_ID" --arg topic "$TOPIC" \
  '.runId==$id and .topic==$topic' "$MANIFEST" >/dev/null

echo "Preflight: controller-only targets, broker-only nodes, quorum and broker health."
controller_roles_preflight
wait_for_brokers
dc exec -T rg02-controller-1 timeout --version >/dev/null
quorum_status > "$RUN_DIR/controller-quorum-before.txt"
grep -Eq 'LeaderId:[[:space:]]*[0-9]+' "$RUN_DIR/controller-quorum-before.txt"
grep -Eq 'MaxFollowerLag:[[:space:]]*0([[:space:]]|$)' "$RUN_DIR/controller-quorum-before.txt"
grep -Eq 'CurrentVoters:.*1.*2.*3' "$RUN_DIR/controller-quorum-before.txt"
for service in "${CONTROLLERS[@]}"; do container_running "$service"; done
for service in "${BROKERS[@]}"; do container_running "$service"; done
controller_listener_preflight
broker_listener_preflight
dc ps -a > "$RUN_DIR/topology-started.txt"

jq -n --arg runId "$RUN_ID" --arg topic "$TOPIC" \
  --arg image "apache/kafka:4.4.0" \
  --argjson count "$COUNT" --argjson payloadBytes "$PAYLOAD_BYTES" \
  --argjson intervalMs "$INTERVAL_MS" --argjson outageHoldSeconds "$HOLD_SECONDS" \
  --slurpfile baseManifest "$MANIFEST" \
  '{
    schemaVersion:1,scenarioId:"RG-04",runId:$runId,kafkaImage:$image,topic:$topic,
    profile:"docker-compose.rg02.yml",
    topology:{controllers:[1,2,3],controllerServices:["rg02-controller-1","rg02-controller-2","rg02-controller-3"],
      brokers:[101,102,103,104,105,106],
      brokerServices:["rg02-broker-101","rg02-broker-102","rg02-broker-103","rg02-broker-104","rg02-broker-105","rg02-broker-106"],
      controllerAndBrokerRolesSeparated:true,brokerInternalListenerPort:19092,
      controllerMetadataStorage:"project-scoped named volumes"},
    topicConfiguration:{partitions:6,replicationFactor:3,minInsyncReplicas:2,cleanupPolicy:"delete"},
    producer:{acks:$baseManifest[0].producerAcks,idempotence:$baseManifest[0].producerIdempotence,
      retries:$baseManifest[0].producerRetries,count:$count,payloadBytes:$payloadBytes,intervalMs:$intervalMs},
    fault:{targetControllerIds:[2,3],outageHoldSeconds:$outageHoldSeconds,
      clockSource:"Lab runner host clock"}
  }' > "$RUN_DIR/scenario-manifest.json"

admin rg02-controller-1 kafka-topics.sh --create --topic "$TOPIC" \
  --partitions 6 --replication-factor 3 --config min.insync.replicas=2 \
  --config cleanup.policy=delete --config retention.ms=3600000 \
  > "$RUN_DIR/topic-create.log"
admin rg02-controller-1 kafka-topics.sh --describe --topic "$TOPIC" > "$RUN_DIR/topic-before.txt"

java -jar "$JAR_PATH" produce --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" \
  --count "$COUNT" --payload-bytes "$PAYLOAD_BYTES" --interval-ms "$INTERVAL_MS" \
  > "$RUN_DIR/producer.log" 2>&1 &
PRODUCER_PID=$!

echo "Waiting for 100 durable ACK_CONFIRMED events before the fault."
deadline=$((SECONDS+TIMEOUT_SECONDS))
while (( SECONDS < deadline )); do
  count="$(confirmed_count)"
  (( count >= 100 )) && break
  kill -0 "$PRODUCER_PID" 2>/dev/null || { cat "$RUN_DIR/producer.log" >&2; exit 1; }
  sleep 1
done
(( count >= 100 )) || { echo "Producer did not reach 100 confirmed writes." >&2; exit 1; }
(( count < COUNT )) || { echo "Producer finished before quorum loss." >&2; exit 1; }

# The independent runner clock and append-only ground-truth ledger record the
# start before stopping exactly two controller-only services.
failure_id="rg04-$RUN_ID-controller-majority"
failure_start="$(record_clock controller-majority-stop-start)"
ground_truth failure-start --failure-id "$failure_id" --target "rg02-controller-2,rg02-controller-3" \
  --action "docker-compose-stop-controller-only" \
  --details "Stop two dedicated controller-only nodes. Six broker-only nodes remain running."
FAILURE_STARTED=1
outage_confirmed_before="$(confirmed_count)"
ledger_lines_before="$(wc -l < "$LEDGER")"
dc stop --timeout 30 "${FAILED_CONTROLLERS[@]}" > "$RUN_DIR/controller-stop.log"
failure_stopped="$(record_clock controller-majority-stopped)"
printf '%s\n' "$failure_start" > "$RUN_DIR/fault-start-utc.txt"
printf '%s\n' "$failure_stopped" > "$RUN_DIR/fault-majority-stopped-utc.txt"

for service in "${FAILED_CONTROLLERS[@]}"; do
  if ! container_stopped "$service"; then
    echo "Controller target is missing or still running: $service" >&2
    exit 1
  fi
done
container_running rg02-controller-1
# Kafka Admin requests can fail when controller quorum is unavailable.
# Prove broker process and listener availability without requiring metadata.
for service in "${BROKERS[@]}"; do container_running "$service"; done
broker_listener_preflight
dc ps -a > "$RUN_DIR/topology-during-outage.txt"
# Two of three controller voters are stopped. A metadata mutation must
# fail because the remaining controller cannot commit a new metadata record.
QUORUM_PROBE_TOPIC="rg04-quorum-probe-$RUN_ID"
probe_status=0
timeout --signal=TERM 20s docker compose --project-name "$PROJECT" -f docker-compose.rg02.yml \
  exec -T rg02-controller-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server rg02-broker-101:19092 --create --topic "$QUORUM_PROBE_TOPIC" \
  --partitions 1 --replication-factor 3 > "$RUN_DIR/quorum-metadata-probe.log" 2>&1 || probe_status=$?
[[ "$probe_status" -ne 0 ]] || {
  echo "Metadata mutation succeeded while two controller voters were stopped; quorum loss was not proven." >&2
  exit 1
}
printf "%s" "metadata_probe_exit=$probe_status" > "$RUN_DIR/quorum-metadata-probe-status.txt"
quorum_status > "$RUN_DIR/controller-quorum-during-outage.log" 2>&1 || true

echo "Controller majority is down. Brokers must remain healthy for the full hold."
for ((elapsed=0; elapsed<HOLD_SECONDS; elapsed+=2)); do
  broker_listener_preflight
  container_running rg02-controller-1
  for service in "${BROKERS[@]}"; do container_running "$service"; done
  for service in "${FAILED_CONTROLLERS[@]}"; do
    if ! container_stopped "$service"; then
      echo "Controller target restarted or disappeared during the outage: $service" >&2
      exit 1
    fi
  done
  remaining=$((HOLD_SECONDS-elapsed))
  if (( remaining > 2 )); then sleep 2; else sleep "$remaining"; fi
done

broker_listener_preflight
for service in "${BROKERS[@]}"; do container_running "$service"; done

echo "Restoring the two controller-only nodes in a staged sequence."
restore_controllers_safely || {
  container_state_snapshot > "$RUN_DIR/container-state-restore-timeout.txt" 2>&1 || true
  echo "Controller quorum did not recover through staged controller restart." >&2
  exit 1
}
container_state_snapshot > "$RUN_DIR/container-state-after-start.txt" 2>&1 || true
quorum_restored="$(wait_for_quorum)" || {
  echo "Controller quorum did not recover within $TIMEOUT_SECONDS seconds." >&2
  exit 1
}
printf '%s\n' "$quorum_restored" > "$RUN_DIR/controller-quorum-after.txt"
admin rg02-controller-1 kafka-topics.sh --list > "$RUN_DIR/topic-list-after-quorum.txt"
if grep -Fqx -- "$QUORUM_PROBE_TOPIC" "$RUN_DIR/topic-list-after-quorum.txt"; then
  echo "The metadata probe topic exists after recovery. The outage probe may have committed a mutation." >&2
  exit 1
fi
printf '%s\n' "metadata_probe_topic_absent=true" > "$RUN_DIR/quorum-metadata-probe-result.txt"
failure_end="$(record_clock controller-quorum-restored)"
printf '%s\n' "$failure_end" > "$RUN_DIR/fault-end-utc.txt"
ground_truth failure-end --failure-id "$failure_id" --result completed \
  --details "Three-voter controller quorum restored; six broker-only nodes remained running."
FAILURE_ENDED=1

outage_confirmed_after="$(confirmed_count)"
tail -n "+$((ledger_lines_before+1))" "$LEDGER" | jq -s '[.[] | select(.eventType=="ACK_CONFIRMED" or .eventType=="OUTCOME_UNKNOWN" or .eventType=="SEND_ERROR")]' > "$RUN_DIR/producer-outcomes-during-outage-events.json"
jq 'group_by(.eventType)|map({eventType:.[0].eventType,count:length})' "$RUN_DIR/producer-outcomes-during-outage-events.json" > "$RUN_DIR/producer-outcomes-during-outage.json"
outage_confirmed_delta=$((outage_confirmed_after-outage_confirmed_before))
fault_start_epoch="$(date -u -d "$failure_start" +%s)"
fault_end_epoch="$(date -u -d "$failure_end" +%s)"
fault_duration_seconds=$((fault_end_epoch-fault_start_epoch))
jq -n --arg start "$failure_start" --arg stopped "$failure_stopped" --arg end "$failure_end" \
  --argjson duration "$fault_duration_seconds" --argjson hold "$HOLD_SECONDS" \
  --argjson before "$outage_confirmed_before" --argjson after "$outage_confirmed_after" \
  --argjson delta "$outage_confirmed_delta" \
  '{startUtc:$start,majorityStoppedUtc:$stopped,endUtc:$end,durationSeconds:$duration,
    configuredHoldSeconds:$hold,confirmedWritesBeforeFault:$before,
    confirmedWritesAtQuorumRestore:$after,confirmedWritesDuringOutage:$delta}' \
  > "$RUN_DIR/outage-observation.json"

wait_for_brokers
for service in "${CONTROLLERS[@]}"; do container_running "$service"; done
deadline=$((SECONDS+TIMEOUT_SECONDS))
recovered=0
while (( SECONDS < deadline )); do
  description="$(admin rg02-controller-1 kafka-topics.sh --describe --topic "$TOPIC" 2>/dev/null || true)"
  printf '%s\n' "$description" > "$RUN_DIR/topic-recovery-latest.txt"
  rows="$(grep -c 'Partition:' <<< "$description" || true)"
  isr3="$(awk '/Partition:/ { for(i=1;i<=NF;i++) if($i=="Isr:") {n=split($(i+1),a,","); if(n==3) ok++} } END {print ok+0}' <<< "$description")"
  if [[ "$rows" == "6" && "$isr3" == "6" ]]; then recovered=1; break; fi
  sleep 2
done
[[ "$recovered" -eq 1 ]] || {
  echo "Topic metadata did not return to six partitions with ISR=3." >&2
  exit 1
}
admin rg02-controller-1 kafka-topics.sh --describe --topic "$TOPIC" > "$RUN_DIR/topic-after.txt"
dc ps -a > "$RUN_DIR/topology-after.txt"
container_state_snapshot > "$RUN_DIR/container-state-after-verification.txt" 2>&1 || true

producer_exit=0
wait "$PRODUCER_PID" || producer_exit=$?
PRODUCER_PID=""
# A producer exit code of 1 means some outcomes were not confirmed. Keep them
# unknown in the ledger and use independent readback to classify them.
[[ "$producer_exit" -eq 0 || "$producer_exit" -eq 1 ]] || {
  echo "Producer failed with unexpected exit code $producer_exit." >&2
  exit "$producer_exit"
}
jq -s -e --argjson expected "$COUNT" \
  '[.[] | select(.eventType=="SEND_INTENT")] | length == $expected' "$LEDGER" >/dev/null
verify_exit=0
java -jar "$JAR_PATH" verify --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" \
  --report "$REPORT_JAVA" --evidence-bundle "$BUNDLE_JAVA" --timeout-ms 120000 || verify_exit=$?
[[ "$verify_exit" -eq 0 || "$verify_exit" -eq 1 ]] || {
  echo "Ground-truth verifier failed with exit code $verify_exit." >&2
  exit "$verify_exit"
}
jq -e '
  (.status=="PASS" or .status=="INCONCLUSIVE")
  and .scanComplete==true
  and .confirmedWrites>0
  and .preservedWrites==.confirmedWrites
  and .missingConfirmedWrites==0
  and .payloadMismatches==0
  and .locationMismatches==0
  and .duplicateRecordIds==0
  and .contradictoryProducerOutcomes==0
' "$REPORT" >/dev/null

jq -n --arg runId "$RUN_ID" --arg topic "$TOPIC" \
  --arg start "$failure_start" --arg end "$failure_end" \
  --argjson hold "$HOLD_SECONDS" --argjson delta "$outage_confirmed_delta" \
  --argjson probeStatus "$probe_status" \
  --slurpfile report "$REPORT" --slurpfile outcomes "$RUN_DIR/producer-outcomes-during-outage.json" \
  '{
    schemaVersion:1,scenarioId:"RG-04",runId:$runId,kafkaVersion:"4.4.0",topic:$topic,
    topology:{controllers:[1,2,3],brokers:[101,102,103,104,105,106],
      controllerAndBrokerRolesSeparated:true,controllerMetadataStorage:"project-scoped named volumes",
      brokerNodesRunningDuringFault:true,
      brokerListenerAvailableDuringFault:true,brokerInternalListenerPort:19092},
    fault:{targetControllers:[2,3],majorityLost:true,startUtc:$start,endUtc:$end,
      clockSource:"Lab runner host clock",configuredHoldSeconds:$hold},
    brokerState:{confirmedWritesDuringOutage:$delta,listenerProbe:"TCP connect to each broker INTERNAL listener",listenerPort:19092},
    metadataProbe:{outageMutationExitCode:$probeStatus,recoveryMetadataCommitProven:true,failedProbeTopicAbsentAfterRecovery:true},
    producerOutcomesDuringOutage:$outcomes[0],
    independentVerification:$report[0]
  }' > "$RUN_DIR/scenario.json"

dc logs --no-color > "$RUN_DIR/compose-logs-final.log" 2>&1 || true
(
  cd "$RUN_DIR"
  tmp_evidence="$(mktemp "${TMPDIR:-/tmp}/rg04-evidence.XXXXXX")"
  trap 'rm -f "$tmp_evidence"' EXIT
  find . -type f ! -name evidence.sha256 -print0 | sort -z | xargs -0 sha256sum > "$tmp_evidence"
  mv "$tmp_evidence" evidence.sha256
)
echo "RG-04 run completed: controller quorum loss and recovery verified; broker health and independent record verification retained."

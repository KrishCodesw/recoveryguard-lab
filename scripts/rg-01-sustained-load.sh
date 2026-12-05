#!/usr/bin/env bash
set -Eeuo pipefail

# Run from the recoveryguard-lab repository root.
# Usage: bash scripts/rg-01-sustained-load.sh <run-id> <topic> [output-dir]

RUN_ID="${1:-}"
TOPIC="${2:-}"
OUTPUT_DIR="${3:-runs}"
JAR="ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar"
COUNT="${RG01_RECORD_COUNT:-100000}"
PAYLOAD_BYTES="${RG01_PAYLOAD_BYTES:-256}"
INTERVAL_MS="${RG01_INTERVAL_MS:-1}"
FAULT_HOLD_SECONDS="${RG01_FAULT_HOLD_SECONDS:-10}"
TIMEOUT_SECONDS="${RG01_TIMEOUT_SECONDS:-180}"
FAILURE_ID="rg-01-${RUN_ID}-follower-stop"
RUN_DIR="$OUTPUT_DIR/$RUN_ID"
MANIFEST="$RUN_DIR/manifest.json"
LEDGER="$RUN_DIR/events.jsonl"
PRODUCER_LOG="$RUN_DIR/producer.log"
REPORT="$OUTPUT_DIR/reports/$RUN_ID-verification.json"
EVIDENCE_BUNDLE="$OUTPUT_DIR/reports/$RUN_ID-evidence.json"

if [[ -z "$RUN_ID" || -z "$TOPIC" ]]; then
  echo "Usage: $0 <run-id> <topic> [output-dir]" >&2
  exit 2
fi
if [[ ! "$RUN_ID" =~ ^[A-Za-z0-9._-]{1,80}$ || ! "$TOPIC" =~ ^[A-Za-z0-9._-]{1,249}$ ]]; then
  echo "Invalid run ID or topic." >&2
  exit 2
fi
for value in "$COUNT" "$PAYLOAD_BYTES" "$TIMEOUT_SECONDS"; do
  if [[ ! "$value" =~ ^[1-9][0-9]*$ ]]; then
    echo "Record count, payload size, and timeout must be positive integers." >&2
    exit 2
  fi
done
if [[ ! "$INTERVAL_MS" =~ ^[0-9]+$ || ! "$FAULT_HOLD_SECONDS" =~ ^[1-9][0-9]*$ ]]; then
  echo "Interval must be non-negative and fault hold must be positive." >&2
  exit 2
fi
if ! command -v jq >/dev/null 2>&1 || ! command -v timeout >/dev/null 2>&1; then
  echo "This script requires jq and GNU timeout." >&2
  exit 2
fi
if [[ ! -s "$JAR" || ! -s "$MANIFEST" ]]; then
  echo "Build the ground-truth JAR and create the run before starting RG-01." >&2
  exit 2
fi

manifest_run_id="$(jq -er '.runId | strings' "$MANIFEST")"
manifest_topic="$(jq -er '.topic | strings' "$MANIFEST")"
if [[ "$manifest_run_id" != "$RUN_ID" || "$manifest_topic" != "$TOPIC" ]]; then
  echo "Run manifest does not match the supplied run ID and topic." >&2
  exit 2
fi

java_path() {
  if command -v cygpath >/dev/null 2>&1; then cygpath -w "$1"; else printf '%s\n' "$1"; fi
}
JAR_PATH="$(java_path "$JAR")"
OUTPUT_DIR_JAVA="$(java_path "$OUTPUT_DIR")"
REPORT_JAVA="$(java_path "$REPORT")"
EVIDENCE_JAVA="$(java_path "$EVIDENCE_BUNDLE")"
mkdir -p "$(dirname "$REPORT")"

failure_started=0
broker_stopped=0
failure_ended=0
producer_pid=""
follower_service=""

cleanup() {
  local exit_code=$?
  trap - EXIT
  if [[ -n "$producer_pid" ]] && kill -0 "$producer_pid" 2>/dev/null; then
    kill "$producer_pid" 2>/dev/null || true
    wait "$producer_pid" 2>/dev/null || true
  fi
  if [[ "$broker_stopped" -eq 1 ]]; then
    echo "Safety cleanup: restarting $follower_service..." >&2
    docker compose start "$follower_service" >/dev/null 2>&1 || true
  fi
  if [[ "$failure_started" -eq 1 && "$failure_ended" -eq 0 ]]; then
    java -jar "$JAR_PATH" failure-end --output-dir "$OUTPUT_DIR_JAVA" \
      --run-id "$RUN_ID" --failure-id "$FAILURE_ID" --result failed \
      --details "RG-01 runner exited before follower recovery completed" >/dev/null 2>&1 || true
  fi
  exit "$exit_code"
}
trap cleanup EXIT

partition_state() {
  local service
  while IFS= read -r service; do
    [[ -n "$service" ]] || continue
    if timeout --signal=TERM 10s docker compose exec -T "$service" \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$service:19092" \
      --describe --topic "$TOPIC" 2>/dev/null; then
      return 0
    fi
  done < <(docker compose ps --status running --services)
  return 1
}

read_partition() {
  partition_state | awk '
    /Partition:/ {
      for (i = 1; i <= NF; i++) {
        if ($i == "Leader:") leader = $(i + 1)
        if ($i == "Replicas:") replicas = $(i + 1)
        if ($i == "Isr:") isr = $(i + 1)
      }
      count++
    }
    END {
      if (count != 1 || leader == "" || replicas == "" || isr == "") exit 1
      print leader, replicas, isr
    }'
}

service_for_broker() {
  case "$1" in
    1) printf '%s\\n' kafka-1 ;;
    2) printf '%s\\n' kafka-2 ;;
    3) printf '%s\\n' kafka-3 ;;
    *) return 1 ;;
  esac
}

controller_id() {
  local service output
  while IFS= read -r service; do
    [[ -n "$service" ]] || continue
    if output="$(timeout --signal=TERM 10s docker compose exec -T "$service" \\
      /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server "$service:19092" \\
      describe --status 2>&1)"; then
      awk '/LeaderId:/ { print $2; found=1; exit } END { if (!found) exit 1 }' <<< "$output"
      return $?
    fi
  done < <(docker compose ps --status running --services)
  return 1
}

isr_count() {
  awk -F, '{ if ($1 == "") print 0; else print NF }' <<< "$1"
}

echo "Checking RG-01 preconditions..."
state="$(read_partition)"
read -r leader replicas isr <<< "$state"
if [[ "$replicas" != "1,2,3" && "$replicas" != "1,3,2" && "$replicas" != "2,1,3" && "$replicas" != "2,3,1" && "$replicas" != "3,1,2" && "$replicas" != "3,2,1" ]]; then
  echo "RG-01 requires replicas 1,2,3. Found: $replicas" >&2
  exit 1
fi
if [[ "$(isr_count "$isr")" -ne 3 ]]; then
  echo "RG-01 requires all three replicas in the ISR before the run. Found: $isr" >&2
  exit 1
fi

# Keep the active KRaft controller online. This experiment must isolate a
# broker-follower outage, not combine it with controller-leader election.
active_controller="$(controller_id)" || {
  echo "Could not read the active KRaft controller before the fault." >&2
  exit 1
}
follower_id=""
for broker_id in 1 2 3; do
  if [[ "$broker_id" != "$leader" && "$broker_id" != "$active_controller" ]]; then
    follower_id="$broker_id"
    break
  fi
done
if [[ -z "$follower_id" ]]; then
  echo "No non-leader, non-controller follower is available. Leader=$leader controller=$active_controller" >&2
  exit 1
fi
follower_service="$(service_for_broker "$follower_id")"
echo "Partition leader: $leader; KRaft controller: $active_controller; selected follower: $follower_id."

echo "Starting bounded workload: $COUNT records, $INTERVAL_MS ms interval."
java -jar "$JAR_PATH" produce --output-dir "$OUTPUT_DIR_JAVA" \
  --run-id "$RUN_ID" --count "$COUNT" --payload-bytes "$PAYLOAD_BYTES" \
  --interval-ms "$INTERVAL_MS" >"$PRODUCER_LOG" 2>&1 &
producer_pid=$!

echo "Waiting for at least 100 confirmed writes before the fault..."
deadline=$((SECONDS + TIMEOUT_SECONDS))
while (( SECONDS < deadline )); do
  confirmed="$(jq -s '[.[] | select(.eventType == "ACK_CONFIRMED")] | length' "$LEDGER" 2>/dev/null || echo 0)"
  if [[ "$confirmed" =~ ^[0-9]+$ ]] && (( confirmed >= 100 )); then break; fi
  if ! kill -0 "$producer_pid" 2>/dev/null; then
    echo "Producer ended before the fault could be injected." >&2
    cat "$PRODUCER_LOG" >&2
    exit 1
  fi
  sleep 1
done
if (( SECONDS >= deadline )); then
  echo "Timed out waiting for the workload to become active." >&2
  exit 1
fi

echo "Recording follower failure: broker $follower_id ($follower_service)."
java -jar "$JAR_PATH" failure-start --output-dir "$OUTPUT_DIR_JAVA" \
  --run-id "$RUN_ID" --failure-id "$FAILURE_ID" --target "$follower_service" \
  --action container-kill --details "Stop one follower while the bounded producer workload continues."
failure_started=1
broker_stopped=1
docker compose kill "$follower_service"

echo "Checking that the leader remains available and ISR shrinks..."
deadline=$((SECONDS + FAULT_HOLD_SECONDS + 30))
outage_confirmed=0
last_state="metadata unavailable"
while (( SECONDS < deadline )); do
  if state="$(read_partition 2>/dev/null)"; then
    read -r current_leader current_replicas current_isr <<< "$state"
    last_state="$state"
    if [[ "$current_leader" == "$leader" && "$(isr_count "$current_isr")" -eq 2 ]]; then
      outage_confirmed=1
      break
    fi
    if [[ "$current_leader" != "$leader" && "$current_leader" != "-1" ]]; then
      echo "Partition leader changed during follower outage. Expected=$leader observed=$current_leader ISR=$current_isr" >&2
      break
    fi
  fi
  sleep 2
done
if [[ "$outage_confirmed" -ne 1 ]]; then
  echo "Could not confirm the required follower-outage state before timeout." >&2
  echo "Expected leader=$leader, ISR count=2; last observed state: $last_state" >&2
  echo "Container state:" >&2
  docker compose ps -a >&2 || true
  echo "Topic description from available brokers:" >&2
  partition_state >&2 || true
  echo "KRaft quorum status:" >&2
  for service in $(docker compose ps --status running --services); do
    timeout --signal=TERM 10s docker compose exec -T "$service" \\
      /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server "$service:19092" \\
      describe --status >&2 && break || true
  done
  exit 1
fi
echo "Confirmed follower outage state: $state"

echo "Restarting follower while workload continues..."
docker compose start "$follower_service"
broker_stopped=0

echo "Waiting for ISR to return to three replicas..."
deadline=$((SECONDS + TIMEOUT_SECONDS))
recovered=0
while (( SECONDS < deadline )); do
  if state="$(read_partition 2>/dev/null)"; then
    read -r current_leader current_replicas current_isr <<< "$state"
    if [[ "$current_leader" != "-1" && "$(isr_count "$current_isr")" -eq 3 ]]; then
      recovered=1
      break
    fi
  fi
  sleep 2
done
if [[ "$recovered" -ne 1 ]]; then
  echo "Follower did not return to the ISR within $TIMEOUT_SECONDS seconds." >&2
  exit 1
fi

java -jar "$JAR_PATH" failure-end --output-dir "$OUTPUT_DIR_JAVA" \
  --run-id "$RUN_ID" --failure-id "$FAILURE_ID" --result completed \
  --details "Follower restarted and returned to the ISR while the workload was active."
failure_ended=1

echo "Waiting for the producer workload to finish..."
producer_status=0
wait "$producer_pid" || producer_status=$?
producer_pid=""
if [[ "$producer_status" -ne 0 ]]; then
  echo "Producer workload failed with exit status $producer_status." >&2
  cat "$PRODUCER_LOG" >&2
  exit 1
fi

echo "Running independent record verification..."
verify_status=0
java -jar "$JAR_PATH" verify --output-dir "$OUTPUT_DIR_JAVA" \
  --run-id "$RUN_ID" --report "$REPORT_JAVA" --evidence-bundle "$EVIDENCE_JAVA" \
  --timeout-ms 120000 || verify_status=$?
if [[ "$verify_status" -ne 0 ]]; then
  echo "RG-01 verification did not PASS. See $REPORT" >&2
  exit 1
fi

jq -e '.status == "PASS" and .missingConfirmedWrites == 0' "$REPORT" >/dev/null
jq -e '
  .schemaVersion == 1
  and .producerAcknowledgements.complete == true
  and .postRecoveryReadback.complete == true
  and .producerAcknowledgements.sourceId != .postRecoveryReadback.sourceId
  and ([.producerAcknowledgements.outcomes[] | select(.outcome == "ACKNOWLEDGED")] | length) > 0
  and ([.postRecoveryReadback.records[]] | length) > 0
' "$EVIDENCE_BUNDLE" >/dev/null
echo "RG-01 PASS: confirmed writes preserved and follower returned to the ISR."
echo "Producer log: $PRODUCER_LOG"
echo "Verification report: $REPORT"

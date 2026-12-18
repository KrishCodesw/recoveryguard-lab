#!/usr/bin/env bash
set -Eeuo pipefail

RUN_ID="$1"
TOPIC="$2"
OUTPUT_DIR="$3"
PROJECT="${RG02_COMPOSE_PROJECT:-recoveryguard-rg02}"
JAR="ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar"
COUNT="${RG02_RECORD_COUNT:-32000}"
PAYLOAD_BYTES="${RG02_PAYLOAD_BYTES:-1024}"
INTERVAL_MS="${RG02_INTERVAL_MS:-10}"
PRODUCER_DEADLINE_SECONDS="${RG02_PRODUCER_DEADLINE_SECONDS:-900}"
THROTTLE_BPS="${RG02_THROTTLE_BYTES_PER_SECOND:-262144}"
HOLD_SECONDS="${RG02_FAULT_HOLD_SECONDS:-8}"
TIMEOUT_SECONDS="${RG02_TIMEOUT_SECONDS:-300}"
BROKERS='[101,102,103,104,105,106]'
INTERNAL="rg02-broker-101:19092,rg02-broker-102:19092,rg02-broker-103:19092,rg02-broker-104:19092,rg02-broker-105:19092,rg02-broker-106:19092"
ADMIN_BOOTSTRAP="$INTERNAL"
EXTERNAL="localhost:29101,localhost:29102,localhost:29103,localhost:29104,localhost:29105,localhost:29106"
RUN_DIR="$OUTPUT_DIR/$RUN_ID"
CONTAINER_RUN_DIR="/tmp/recoveryguard-rg02/$RUN_ID"
MANIFEST="$RUN_DIR/manifest.json"
LEDGER="$RUN_DIR/events.jsonl"
REPORT="$OUTPUT_DIR/reports/$RUN_ID-verification.json"
BUNDLE="$OUTPUT_DIR/reports/$RUN_ID-evidence.json"
FAILURE_ID="rg-02-$RUN_ID-second-broker-failure"

[[ -n "$RUN_ID" && -n "$TOPIC" && -n "$OUTPUT_DIR" ]] || { echo "RUN_ID, TOPIC and OUTPUT_DIR are required." >&2; exit 2; }
[[ "$RUN_ID" =~ ^[A-Za-z0-9._-]{1,80}$ && "$TOPIC" =~ ^[A-Za-z0-9._-]{1,249}$ ]] || { echo "Invalid run ID or topic." >&2; exit 2; }
case "$OUTPUT_DIR" in runs|runs/*) ;; *) echo "OUTPUT_DIR must be under runs/." >&2; exit 2 ;; esac
for value in "$COUNT" "$PAYLOAD_BYTES" "$THROTTLE_BPS" "$HOLD_SECONDS" "$TIMEOUT_SECONDS" "$PRODUCER_DEADLINE_SECONDS"; do
  [[ "$value" =~ ^[1-9][0-9]*$ ]] || { echo "Numeric settings must be positive integers." >&2; exit 2; }
done
[[ "$INTERVAL_MS" =~ ^[0-9]+$ ]] || exit 2
# Bash treats leading-zero integers as octal. Java accepts this value as decimal.
INTERVAL_MS=$((10#$INTERVAL_MS))
if ! command -v jq >/dev/null 2>&1 || ! command -v timeout >/dev/null 2>&1; then
  echo "jq and GNU timeout are required." >&2
  exit 2
fi
[[ -s "$JAR" ]] || { echo "Build the independent ground-truth JAR first." >&2; exit 2; }

to_java_path() {
  if command -v cygpath >/dev/null 2>&1; then cygpath -w "$1"; else printf '%s\n' "$1"; fi
}
JAR_PATH="$(to_java_path "$JAR")"
OUTPUT_JAVA="$(to_java_path "$OUTPUT_DIR")"
REPORT_JAVA="$(to_java_path "$REPORT")"
BUNDLE_JAVA="$(to_java_path "$BUNDLE")"
mkdir -p "$OUTPUT_DIR" "$(dirname "$REPORT")"
[[ ! -e "$RUN_DIR" ]] || { echo "Run output already exists: $RUN_DIR" >&2; exit 2; }

# The ground-truth recorder creates the run directory with CREATE_NEW.
java -jar "$JAR_PATH" create --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" \
  --topic "$TOPIC" --bootstrap-servers "$EXTERNAL" \
  --description "RG-02 real replica reassignment with throttling and a second broker failure." \
  > "$OUTPUT_DIR/reports/$RUN_ID-create.json"
mv "$OUTPUT_DIR/reports/$RUN_ID-create.json" "$RUN_DIR/run-create.json"
jq -e --arg id "$RUN_ID" --arg topic "$TOPIC" '.runId==$id and .topic==$topic' "$MANIFEST" >/dev/null

dc() { MSYS_NO_PATHCONV=1 docker compose --project-name "$PROJECT" -f docker-compose.rg02.yml "$@"; }
admin() {
  local tool="$1"
  shift
  dc exec -T rg02-controller-1 "/opt/kafka/bin/$tool" --bootstrap-server "$ADMIN_BOOTSTRAP" "$@"
}
quorum_status() {
  dc exec -T rg02-controller-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-controller rg02-controller-1:9093 describe --status
}
topic_description() { admin kafka-topics.sh --describe --topic "$TOPIC"; }
broker_service() {
  case "$1" in 101|102|103|104|105|106) printf 'rg02-broker-%s\n' "$1" ;; *) return 1 ;; esac
}
parse_rows() {
  awk '/Partition:/ && /Replicas:/ && /Isr:/ {
    for(i=1;i<=NF;i++){if($i=="Partition:")p=$(i+1);if($i=="Replicas:")r=$(i+1);if($i=="Isr:")s=$(i+1)}
    if(p~/^[0-9]+$/ && r!="" && s!="")print p "|" r "|" s
  }'
}
assignment_json() {
  printf '%s\n' "$1" | parse_rows | jq -Rn --arg topic "$TOPIC" '
    [inputs|select(length>0)|split("|")|{topic:$topic,partition:(.[0]|tonumber),replicas:(.[1]|split(",")|map(tonumber))}]
    | {version:1,partitions:sort_by(.partition)}'
}
state_json() {
  printf '%s\n' "$1" | parse_rows | jq -Rn --arg topic "$TOPIC" '
    [inputs|select(length>0)|split("|")|{topic:$topic,partition:(.[0]|tonumber),
      replicas:(.[1]|split(",")|map(tonumber)),isr:(.[2]|split(",")|map(tonumber))}]
    | sort_by(.partition)'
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
reassignment_status() {
  # --list uses ListPartitionReassignments only. --verify also describes
  # partitions that are no longer moving, which can contact the failed broker.
  admin kafka-reassign-partitions.sh --list
}
reassignment_verify() {
  # Run --verify only after the failed broker has returned. This also clears
  # the temporary broker and topic replication throttles after completion.
  admin kafka-reassign-partitions.sh \
    --reassignment-json-file "$CONTAINER_RUN_DIR/target-reassignment.json" \
    --verify
}
has_target_reassignment() {
  local status="$1"
  local partition
  for partition in 0 1 2 3 4 5; do
    if grep -Fq -- "$TOPIC-$partition: replicas:" <<< "$status"; then
      return 0
    fi
  done
  return 1
}
record_state() {
  local phase="$1" status description now
  status="$(reassignment_status)"
  description="$(topic_description)"
  now="$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)"
  jq -cn --arg phase "$phase" --arg observedAt "$now" --arg reassignmentStatus "$status" --arg metadata "$description" \
    '{phase:$phase,observedAt:$observedAt,reassignmentStatus:$reassignmentStatus,topicDescription:$metadata}' \
    >> "$RUN_DIR/reassignment-timeline.jsonl"
  printf '[%s] %s\n%s\n' "$now" "$phase" "$description" >> "$RUN_DIR/partition-state-timeline.log"
}

producer_pid=""
failed_service=""
stopped=0
failure_started=0
failure_ended=0
cleanup() {
  local status=$?
  trap - EXIT
  if [[ -n "$producer_pid" ]] && kill -0 "$producer_pid" 2>/dev/null; then
    kill "$producer_pid" 2>/dev/null || true
    wait "$producer_pid" 2>/dev/null || true
  fi
  if [[ "$stopped" -eq 1 && -n "$failed_service" ]]; then dc start "$failed_service" >/dev/null 2>&1 || true; fi
  if [[ "$failure_started" -eq 1 && "$failure_ended" -eq 0 ]]; then
    java -jar "$JAR_PATH" failure-end --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" \
      --failure-id "$FAILURE_ID" --result failed --details "RG-02 runner aborted before broker recovery." >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT

echo "Checking the dedicated controller quorum and six broker-only nodes."
quorum_status > "$RUN_DIR/controller-quorum-before.txt"
for id in 101 102 103 104 105 106; do
  service="$(broker_service "$id")"
  dc exec -T "$service" /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "$service:19092" >/dev/null
done
dc ps -a > "$RUN_DIR/topology-before.txt"

echo "Creating the RF=3 test topic with six partitions."
admin kafka-topics.sh --create --topic "$TOPIC" --partitions 6 --replication-factor 3 \
  --config min.insync.replicas=2 --config cleanup.policy=delete --config retention.ms=3600000 \
  > "$RUN_DIR/topic-create.log"

java -jar "$JAR_PATH" produce --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" \
  --count "$COUNT" --payload-bytes "$PAYLOAD_BYTES" --interval-ms "$INTERVAL_MS" \
  --producer-deadline-seconds "$PRODUCER_DEADLINE_SECONDS" \
  > "$RUN_DIR/producer.log" 2>&1 &
producer_pid=$!
(( INTERVAL_MS > 0 )) || {
  echo "RG-02 requires a paced producer so it stays active during reassignment and failure." >&2
  exit 2
}
minimum_tail_by_fraction=$(((COUNT + 4) / 5))
# Reserve 180 seconds for controller/Admin latency, plus the configured
# broker-failure hold. The Lab records several Admin observations during this window.
minimum_tail_by_duration=$(((HOLD_SECONDS + 180) * 1000 + INTERVAL_MS - 1))
minimum_tail_by_duration=$((minimum_tail_by_duration / INTERVAL_MS))
remaining_tail_records="$minimum_tail_by_fraction"
(( minimum_tail_by_duration > remaining_tail_records )) && remaining_tail_records="$minimum_tail_by_duration"
(( remaining_tail_records < COUNT )) || {
  echo "Producer batch is too short for the configured fault hold. Increase RG02_RECORD_COUNT or RG02_INTERVAL_MS." >&2
  exit 2
}
min_confirmed_before_reassignment=$((COUNT - remaining_tail_records))

echo "Waiting for $min_confirmed_before_reassignment confirmed records before reassignment."
echo "Reserving $remaining_tail_records producer records for reassignment, failure sampling, and recovery."
deadline=$((SECONDS+TIMEOUT_SECONDS))
while (( SECONDS<deadline )); do
  count="$(confirmed_count)"
  if (( count>=min_confirmed_before_reassignment )); then break; fi
  kill -0 "$producer_pid" 2>/dev/null || { cat "$RUN_DIR/producer.log" >&2; exit 1; }
  sleep 1
done
(( count>=min_confirmed_before_reassignment )) || {
  echo "Producer did not reach $min_confirmed_before_reassignment confirmed writes." >&2
  exit 1
}
(( count < COUNT )) || {
  echo "Producer completed before reassignment could start." >&2
  exit 1
}
kill -0 "$producer_pid" 2>/dev/null || {
  echo "Producer is not active when reassignment is about to start." >&2
  exit 1
}

initial="$(topic_description)"
printf '%s\n' "$initial" > "$RUN_DIR/partition-state-before.txt"
current="$(assignment_json "$initial")"
jq -e '.partitions|length==6 and all(.[];(.replicas|length)==3)' <<< "$current" >/dev/null
target="$(jq -c --arg topic "$TOPIC" --argjson brokers "$BROKERS" '
  {version:1,partitions:[.partitions[] as $p
    | {topic:$topic,partition:$p.partition,
       replicas:[$brokers[] as $id|select(($p.replicas|index($id))==null)|$id]}]}
' <<< "$current")"
jq -e --argjson brokers "$BROKERS" '
  .version == 1
  and (.partitions | length) == 6
  and all(.partitions[];
    (.replicas | type == "array")
    and (.replicas | length == 3)
    and ((.replicas | unique | length) == 3)
    and all(.replicas[]; type == "number" and ($brokers | index(.)) != null)
  )
' <<< "$target" >/dev/null
printf '%s\n' "$target" | jq . > "$RUN_DIR/target-reassignment.json"
# Keep evidence host-only. Copy only the command input into the controller container.
dc exec -T rg02-controller-1 mkdir -p "$CONTAINER_RUN_DIR"
dc cp "$RUN_DIR/target-reassignment.json" "rg02-controller-1:$CONTAINER_RUN_DIR/target-reassignment.json"

echo "Executing Kafka reassignment with throttle $THROTTLE_BPS bytes/second."
admin kafka-reassign-partitions.sh --execute \
  --reassignment-json-file "$CONTAINER_RUN_DIR/target-reassignment.json" --throttle "$THROTTLE_BPS" \
  > "$RUN_DIR/reassignment-execute.log"

active=0
deadline=$((SECONDS+90))
while (( SECONDS<deadline )); do
  status="$(reassignment_status)"
  printf '%s\n' "$status" >> "$RUN_DIR/reassignment-status.log"
  if has_target_reassignment "$status"; then
    active=1
    break
  fi
  sleep 1
done
if [[ "$active" -ne 1 ]]; then
  echo "Kafka did not report any target partition as still in progress." >&2
  echo "Last reassignment status:" >&2
  printf '%s\n' "$status" >&2
  echo "Current partition metadata:" >&2
  topic_description >&2 || true
  exit 1
fi
record_state "active-before-second-failure"

failed_broker="$(jq -er '.partitions[0].replicas[0]' <<< "$current")"
failed_service="$(broker_service "$failed_broker")"
# A stopped container may no longer resolve through Docker DNS. Keep Kafka
# AdminClient bootstrap discovery on the five brokers that remain online.
live_bootstrap=()
for id in 101 102 103 104 105 106; do
  [[ "$id" == "$failed_broker" ]] || live_bootstrap+=("rg02-broker-$id:19092")
done
ADMIN_BOOTSTRAP="$(IFS=,; echo "${live_bootstrap[*]}")"
printf '%s\n' "$ADMIN_BOOTSTRAP" > "$RUN_DIR/admin-bootstrap-after-second-failure.txt"
count_before="$(confirmed_count)"
java -jar "$JAR_PATH" failure-start --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" \
  --failure-id "$FAILURE_ID" --target "$failed_service" --action container-kill \
  --details "Stop one original replica broker while Kafka reports active reassignment." 
failure_started=1
stopped=1
dc kill "$failed_service" > "$RUN_DIR/second-broker-failure.log"
failure_hold_deadline=$((SECONDS+HOLD_SECONDS))
sleep 1
status="$(reassignment_status)"
printf '%s\n' "$status" > "$RUN_DIR/reassignment-status-during-failure.txt"
has_target_reassignment "$status" || {
  echo "No target partition remained in progress after the second broker failure." >&2
  printf '%s\n' "$status" >&2
  exit 1
}
record_state "second-broker-down"
sample=0
while (( SECONDS < failure_hold_deadline )); do
  sample=$((sample+1))
  record_state "second-broker-down-$sample"
  remaining_hold=$((failure_hold_deadline-SECONDS))
  (( remaining_hold > 0 )) && sleep "$remaining_hold"
done
count_during="$(confirmed_count)"
writes_during=$((count_during-count_before))
(( writes_during>0 )) || { echo "No confirmed writes occurred during the second broker failure." >&2; exit 1; }
kill -0 "$producer_pid" 2>/dev/null || { echo "Producer was not active during the second failure." >&2; exit 1; }

dc start "$failed_service" > "$RUN_DIR/second-broker-restart.log"
stopped=0
ready=0
for _ in {1..90}; do
  if dc exec -T "$failed_service" /opt/kafka/bin/kafka-broker-api-versions.sh \
      --bootstrap-server "$failed_service:19092" >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[[ "$ready" -eq 1 ]] || { echo "Failed broker did not return." >&2; exit 1; }
java -jar "$JAR_PATH" failure-end --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" \
  --failure-id "$FAILURE_ID" --result completed --details "The failed broker returned while reassignment continued."
failure_ended=1

complete=0
deadline=$((SECONDS+TIMEOUT_SECONDS))
while (( SECONDS<deadline )); do
  status="$(reassignment_status)"
  record_state "reassignment-progress"
  printf '%s\n' "$status" > "$RUN_DIR/reassignment-status-latest.txt"
  if ! has_target_reassignment "$status"; then
    complete=1
    break
  fi
  sleep 2
done
[[ "$complete" -eq 1 ]] || {
  echo "Reassignment did not complete before the timeout." >&2
  cat "$RUN_DIR/reassignment-status-latest.txt" >&2
  exit 1
}

# --list reported no active reassignment. Verify final status and remove
# temporary throttles now that all brokers are online again.
verify_status="$(reassignment_verify)"
printf '%s\n' "$verify_status" > "$RUN_DIR/reassignment-verify.log"
final_description="$(topic_description)"
printf '%s\n' "$final_description" > "$RUN_DIR/partition-state-after.txt"
final_assignment="$(assignment_json "$final_description")"
target_sorted="$(jq -cS '.partitions|sort_by(.partition)' "$RUN_DIR/target-reassignment.json")"
final_sorted="$(jq -cS '.partitions|sort_by(.partition)' <<< "$final_assignment")"
[[ "$target_sorted" == "$final_sorted" ]] || { echo "Final replica placement differs from the requested target." >&2; exit 1; }
final_state="$(state_json "$final_description")"
jq -e 'length==6 and all(.[];(.replicas|length)==3 and (.isr|length)==3 and ((.replicas|sort)==(.isr|sort)))' \
  <<< "$final_state" >/dev/null
quorum_status > "$RUN_DIR/controller-quorum-after.txt"
dc ps -a > "$RUN_DIR/topology-after.txt"

wait "$producer_pid"
producer_pid=""
java -jar "$JAR_PATH" verify --output-dir "$OUTPUT_JAVA" --run-id "$RUN_ID" \
  --report "$REPORT_JAVA" --evidence-bundle "$BUNDLE_JAVA" --timeout-ms 120000
jq -e '.status=="PASS" and .scanComplete==true and .confirmedWrites>0
  and .preservedWrites==.confirmedWrites and .missingConfirmedWrites==0
  and .payloadMismatches==0 and .locationMismatches==0 and .duplicateRecordIds==0
  and .unknownOutcomesFound==0 and .unresolvedIntentsFound==0
  and .contradictoryProducerOutcomes==0' "$REPORT" >/dev/null

jq -n --arg runId "$RUN_ID" --arg topic "$TOPIC" --arg failureService "$failed_service" \
  --argjson failedBroker "$failed_broker" --argjson throttle "$THROTTLE_BPS" \
  --argjson hold "$HOLD_SECONDS" --argjson countBefore "$count_before" \
  --argjson countDuring "$count_during" --argjson writesDuring "$writes_during" \
  --argjson target "$target" --argjson finalState "$final_state" --slurpfile report "$REPORT" \
  '{
    schemaVersion:1,scenarioId:"RG-02",runId:$runId,kafkaVersion:"4.4.0",topic:$topic,
    topology:{controllers:["rg02-controller-1","rg02-controller-2","rg02-controller-3"],
      brokers:[101,102,103,104,105,106],controllerAndBrokerRolesSeparated:true},
    reassignment:{mechanism:"kafka-reassign-partitions.sh --execute",
      throttleBytesPerSecond:$throttle,targetAssignment:$target,
      activeBeforeSecondFailure:true,activeDuringSecondFailure:true,
      finalAssignmentMatchesTarget:true,finalPartitionState:$finalState},
    secondBrokerFailure:{brokerId:$failedBroker,service:$failureService,action:"docker compose kill",
      holdSeconds:$hold,confirmedWritesBeforeFailure:$countBefore,
      confirmedWritesAfterFailure:$countDuring,confirmedWritesDuringFailure:$writesDuring},
    independentVerification:$report[0]
  }' > "$RUN_DIR/scenario.json"
(
  cd "$RUN_DIR"
  tmp_evidence="$(mktemp)"
  trap 'rm -f "$tmp_evidence"' EXIT
  find . -type f ! -name evidence.sha256 -print0 | sort -z | xargs -0 sha256sum > "$tmp_evidence"
  mv "$tmp_evidence" evidence.sha256
)
echo "RG-02 PASS: Kafka verified throttled reassignment after a second broker failure and removed the temporary throttle."

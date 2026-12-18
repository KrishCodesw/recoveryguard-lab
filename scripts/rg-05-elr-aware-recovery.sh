#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

RUN_ID="${1:?RUN_ID required}"
TOPIC="${2:?TOPIC required}"
OUTPUT_DIR="${3:?OUTPUT_DIR required}"
PROJECT="${RG05_COMPOSE_PROJECT:-recoveryguard-rg05}"
JAR="ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar"
COUNT="${RG05_RECORD_COUNT:-300}"
TIMEOUT="${RG05_STATE_TIMEOUT_SECONDS:-90}"
BROKERS=(101 102 103 104 105 106)
EXTERNAL="localhost:29101,localhost:29102,localhost:29103,localhost:29104,localhost:29105,localhost:29106"
RUN_DIR="$OUTPUT_DIR/$RUN_ID"
REPORT="$OUTPUT_DIR/reports/$RUN_ID-verification.json"
LEDGER="$RUN_DIR/events.jsonl"
BUNDLE="$OUTPUT_DIR/reports/$RUN_ID-evidence.json"
FAILURE_PREFIX="rg05-$RUN_ID"
DISCONNECTED=()
declare -A BROKER_CID=()
declare -A BROKER_NETWORK=()
FAILURE_IDS=()
FAILURE_ENDED=()

[[ "$RUN_ID" =~ ^[A-Za-z0-9._-]{1,80}$ && "$TOPIC" =~ ^[A-Za-z0-9._-]{1,249}$ ]] || { echo "Invalid run ID or topic." >&2; exit 2; }
case "$OUTPUT_DIR" in runs|runs/*) ;; *) echo "OUTPUT_DIR must be under runs/." >&2; exit 2 ;; esac
[[ "$COUNT" =~ ^[1-9][0-9]*$ && "$TIMEOUT" =~ ^[1-9][0-9]*$ ]] || exit 2
command -v jq >/dev/null && command -v docker >/dev/null
[[ -s "$JAR" ]] || { echo "Build ground-truth JAR first." >&2; exit 2; }
mkdir -p "$OUTPUT_DIR/reports"
[[ ! -e "$RUN_DIR" ]] || { echo "Run directory already exists: $RUN_DIR" >&2; exit 2; }

dc() { MSYS_NO_PATHCONV=1 docker compose --project-name "$PROJECT" -f docker-compose.rg02.yml "$@"; }
internal_bootstrap() {
  local broker endpoint result="" isolated
  for broker in "${BROKERS[@]}"; do
    isolated=0
    for endpoint in "${DISCONNECTED[@]}"; do
      [[ -n "$endpoint" && "$endpoint" == "$broker" ]] && isolated=1
    done
    [[ "$isolated" -eq 1 ]] && continue
    [[ -n "$result" ]] && result+=","
    result+="rg02-broker-$broker:19092"
  done
  [[ -n "$result" ]] || { echo "No reachable broker bootstrap endpoints remain." >&2; return 1; }
  printf "%s\n" "$result"
}
admin() { local bootstrap; bootstrap="$(internal_bootstrap)"; dc exec -T rg02-controller-1 "/opt/kafka/bin/$1" --bootstrap-server "$bootstrap" "${@:2}"; }
describe_topic() {
  local desc="" attempt
  for attempt in 1 2 3 4 5; do
    if desc="$(admin kafka-topics.sh --describe --topic "$TOPIC" 2>/dev/null)" && [[ -n "$desc" ]]; then
      printf '%s\n' "$desc"
      return 0
    fi
    sleep 1
  done
  echo "describe_topic failed after 5 attempts; last error:" >&2
  admin kafka-topics.sh --describe --topic "$TOPIC" 2>&1 | head -20 >&2 || true
  return 1
}
quorum() {
  local status="" attempt
  for ((attempt=0; attempt<3; attempt++)); do
    if status="$(dc exec -T rg02-controller-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-controller rg02-controller-1:9093 describe --status 2>/dev/null)" && [[ -n "$status" ]]; then
      printf '%s\n' "$status"
      return 0
    fi
    sleep 1
  done
  dc exec -T rg02-controller-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-controller rg02-controller-1:9093 describe --status
}
service_for() { case "$1" in 101|102|103|104|105|106) echo "rg02-broker-$1";; *) return 1;; esac; }
container_running() {
  local service="$1" cid
  cid="$(dc ps -a -q "$service")"
  [[ -n "$cid" ]] && [[ "$(docker inspect -f '{{.State.Running}}' "$cid")" == "true" ]]
}
require_broker_processes_running() {
  local broker service
  for broker in "${BROKERS[@]}"; do
    service="$(service_for "$broker")"
    container_running "$service" || {
      echo "Broker process stopped during RG-05 network isolation: $service" >&2
      return 1
    }
    dc exec -T "$service" timeout --signal=TERM 3s bash -c \
      'exec 3<>/dev/tcp/127.0.0.1/19092' >/dev/null 2>&1 || {
      echo "Broker INTERNAL listener stopped during RG-05 network isolation: $service" >&2
      return 1
    }
  done
}
require_controller_quorum() {
  local phase="$1" id service status
  for id in 1 2 3; do
    service="rg02-controller-$id"
    container_running "$service" || {
      echo "Controller process is not running during RG-05: $service" >&2
      return 1
    }
    dc exec -T "$service" timeout --signal=TERM 3s bash -c \
      'exec 3<>/dev/tcp/127.0.0.1/9093' >/dev/null 2>&1 || {
      echo "Controller listener is not ready during RG-05: $service" >&2
      return 1
    }
  done
  status="$(quorum)"
  printf '%s\n' "$status" > "$RUN_DIR/controller-quorum-$phase.txt"
  grep -Eq 'LeaderId:[[:space:]]*[0-9]+' <<< "$status"
  grep -Eq 'MaxFollowerLag:[[:space:]]*0([[:space:]]|$)' <<< "$status"
}
partition_line() { awk '/Partition: 0/ && /Leader:/ && /Replicas:/ && /Isr:/ {print; exit}'; }
field() { awk -v key="$1" '{for(i=1;i<=NF;i++) if($i==key){v=$(i+1);if(v ~ /:$/) exit;gsub(/\[|\]/,"",v);print v;exit}}'; }
snapshot() {
  local phase="$1" desc line now
  desc="$(describe_topic)"
  line="$(printf '%s\n' "$desc" | partition_line)"
  now="$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)"
  printf '%s\n' "$desc" > "$RUN_DIR/partition-state-$phase.txt"
  jq -cn --arg phase "$phase" --arg observedAt "$now" --arg description "$desc" \
    --argjson controllerQuorum "$(quorum | sed -n '/^ClusterId:/,$p' | jq -Rs 'split("\n")|map(select(length>0))')" \
    '{phase:$phase,observedAt:$observedAt,topicDescription:$description,controllerQuorum:$controllerQuorum}' \
    >> "$RUN_DIR/state-timeline.jsonl"
  printf '%s\n' "$line"
}
isr_has() { local value=",$1,"; [[ "$value" == *",$2,"* ]]; }
elr_has() { local value=",$1,"; [[ "$value" == *",$2,"* ]]; }
csv_count() { [[ -z "$1" ]] && { printf '0'; return; }; awk -F, '{print NF}' <<< "$1"; }

container_network() {
  local service="$1" cid
  cid="$(dc ps -q "$service")"
  [[ -n "$cid" ]] || { echo "No container for $service" >&2; return 1; }
  local network
  network="$(docker inspect -f '{{range $name, $value := .NetworkSettings.Networks}}{{$name}}{{end}}' "$cid")"
  [[ -n "$network" ]] || { echo "No Docker network found for $service" >&2; return 1; }
  printf '%s|%s\n' "$cid" "$network"
}
disconnect_broker() {
  local broker="$1" phase="$2" service cid network failure_id
  service="$(service_for "$broker")"
  IFS='|' read -r cid network <<< "$(container_network "$service")"
  BROKER_CID[$broker]="$cid"
  BROKER_NETWORK[$broker]="$network"
  failure_id="$FAILURE_PREFIX-$phase"
  java -jar "$JAR" failure-start --output-dir "$OUTPUT_DIR" --run-id "$RUN_ID" \
    --failure-id "$failure_id" --target "$service" --action network-disconnect \
    --details "Disconnect broker from the Compose data network; container and broker volume remain running."
  docker network disconnect "$network" "$cid"
  DISCONNECTED+=("$broker")
  container_running "$service" || {
    echo "Broker container stopped after network isolation: $service" >&2
    return 1
  }
  dc exec -T "$service" timeout --signal=TERM 3s bash -c \
    'exec 3<>/dev/tcp/127.0.0.1/19092' >/dev/null 2>&1 || {
    echo "Broker INTERNAL listener stopped after network isolation: $service" >&2
    return 1
  }
  FAILURE_IDS+=("$failure_id")
  FAILURE_ENDED+=(0)
  jq -cn --arg phase "$phase" --arg service "$service" --arg container "$cid" \
    --arg network "$network" --argjson broker "$broker" \
    '{phase:$phase,brokerId:$broker,service:$service,containerId:$container,network:$network,action:"network-disconnect"}' \
    >> "$RUN_DIR/network-faults.jsonl"
}
reconnect_broker() {
  local broker="$1" i service cid network
  service="$(service_for "$broker")"
  cid="${BROKER_CID[$broker]:-}"
  network="${BROKER_NETWORK[$broker]:-}"
  if [[ -z "$cid" || -z "$network" ]]; then IFS='|' read -r cid network <<< "$(container_network "$service")"; fi
  docker network connect --alias "$service" "$network" "$cid" || {
    echo "Failed to reconnect broker network endpoint: $service ($cid) to $network" >&2
    return 1
  }
  for i in "${!DISCONNECTED[@]}"; do
    if [[ "${DISCONNECTED[$i]}" == "$broker" ]]; then unset 'DISCONNECTED[i]'; fi
  done
  # Preserve array indices for the failure recorder mapping.
  for i in "${!FAILURE_IDS[@]}"; do
    if [[ "${FAILURE_IDS[$i]}" == "$FAILURE_PREFIX-$CURRENT_PHASE" && "${FAILURE_ENDED[$i]}" == "0" ]]; then
      java -jar "$JAR" failure-end --output-dir "$OUTPUT_DIR" --run-id "$RUN_ID" \
        --failure-id "${FAILURE_IDS[$i]}" --result completed \
        --details "Broker network endpoint restored; broker process and persistent log volume were not restarted."
      FAILURE_ENDED[i]=1
    fi
  done
  jq -cn --arg service "$service" --argjson broker "$broker" \
    '{brokerId:$broker,service:$service,action:"network-reconnect"}' >> "$RUN_DIR/network-recoveries.jsonl"
}
reconnect_all() {
  local broker failed=0
  for broker in "${DISCONNECTED[@]}"; do
    [[ -n "$broker" ]] || continue
    if [[ "$broker" == "${candidate:-}" ]]; then CURRENT_PHASE="elr-candidate-isolation"; elif [[ "$broker" == "${precondition:-}" ]]; then CURRENT_PHASE="precondition-isolation"; else CURRENT_PHASE="isr-broker-$broker"; fi
    reconnect_broker "$broker" || failed=1
  done
  return "$failed"
}
on_err() {
  local rc=$?
  trap - ERR
  echo "RG-05 ERROR: command '$BASH_COMMAND' failed with exit code $rc at $(date -u +%Y-%m-%dT%H:%M:%SZ)" >&2
  echo "--- Current phase: ${CURRENT_PHASE:-unknown} ---" >&2
  echo "--- Disconnected brokers: ${DISCONNECTED[*]:-none} ---" >&2
  echo "--- Last partition state ---" >&2
  describe_topic 2>/dev/null || echo "(describe_topic failed)" >&2
}
cleanup() {
  local status=$?
  trap - EXIT ERR
  if ! reconnect_all; then
    echo "RG-05 CLEANUP ERROR: one or more broker network endpoints could not be restored." >&2
    status=1
  fi
  exit "$status"
}
trap cleanup EXIT
trap on_err ERR

java -jar "$JAR" create --output-dir "$OUTPUT_DIR" --run-id "$RUN_ID" --topic "$TOPIC" \
  --bootstrap-servers "$EXTERNAL" \
  --description "RG-05 ELR-aware recovery: isolate a precondition follower, then an ELR candidate, isolate the final ISR member, and observe ELR election." \
  > "$OUTPUT_DIR/reports/$RUN_ID-create.json"
mv "$OUTPUT_DIR/reports/$RUN_ID-create.json" "$RUN_DIR/run-create.json"
jq -e --arg id "$RUN_ID" --arg topic "$TOPIC" '.runId==$id and .topic==$topic' "$RUN_DIR/manifest.json" >/dev/null

echo "Checking controller quorum and all six broker endpoints."
require_controller_quorum "before-fault"
for broker in "${BROKERS[@]}"; do
  service="$(service_for "$broker")"
  echo "  Checking broker $broker ($service)..."
  dc exec -T "$service" /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "$service:19092" >/dev/null
done
dc ps -a > "$RUN_DIR/topology-before.txt"

echo "Checking finalized ELR feature level."
admin kafka-features.sh describe > "$RUN_DIR/features-before.txt"
grep -F "eligible.leader.replicas.version" "$RUN_DIR/features-before.txt"
grep -E "FinalizedVersionLevel:[[:space:]]*1([^0-9]|$)" "$RUN_DIR/features-before.txt"

echo "Creating topic $TOPIC with RF=3 and min.insync.replicas=2."
admin kafka-topics.sh --create --topic "$TOPIC" --partitions 1 --replication-factor 3 \
  --config min.insync.replicas=2 --config cleanup.policy=delete --config retention.ms=3600000 \
  > "$RUN_DIR/topic-create.log"
echo "Waiting 3 seconds for topic metadata to propagate to all brokers."
sleep 3

echo "Producing $COUNT confirmed writes with acks=all."
java -jar "$JAR" produce --output-dir "$OUTPUT_DIR" --run-id "$RUN_ID" \
  --count "$COUNT" --payload-bytes 256 --interval-ms 0 --producer-deadline-seconds 180 \
  > "$RUN_DIR/producer.log" 2>&1
confirmed="$(jq -Rsc 'split("\n")[:-1] | map(select(length>0)|fromjson) | map(select(.eventType=="ACK_CONFIRMED")) | length' "$LEDGER")"
[[ "$confirmed" -eq "$COUNT" ]] || {
  echo "Expected $COUNT confirmed writes, found $confirmed. Producer log:" >&2
  cat "$RUN_DIR/producer.log" >&2
  exit 1
}

echo "Waiting 5 seconds for all followers to catch up after the bounded workload."
sleep 5

initial="$(describe_topic)"
printf '%s\n' "$initial" > "$RUN_DIR/partition-state-before.txt"
line="$(printf '%s\n' "$initial" | partition_line)"
leader="$(printf '%s\n' "$line" | field Leader:)"
replicas="$(printf '%s\n' "$line" | field Replicas:)"
isr="$(printf '%s\n' "$line" | field Isr:)"
elr="$(printf '%s\n' "$line" | field Elr:)"
last_elr="$(printf '%s\n' "$line" | field LastKnownElr:)"
[[ -n "$leader" && -n "$replicas" && -n "$isr" ]] || { echo "Could not parse initial partition metadata. Partition line: $line" >&2; exit 1; }
[[ "$(tr ',' '\n' <<< "$replicas" | wc -l)" -eq 3 ]] || { echo "Expected 3 replicas, got: $replicas" >&2; exit 1; }
[[ "$(tr ',' '\n' <<< "$isr" | wc -l)" -eq 3 ]] || { echo "Partition did not start with all RF=3 replicas in ISR. ISR: $isr" >&2; exit 1; }
precondition=""
candidate=""
for broker in $(tr ',' ' ' <<< "$replicas"); do
  [[ "$broker" == "$leader" ]] && continue
  if [[ -z "$precondition" ]]; then precondition="$broker"; else candidate="$broker"; fi
done
[[ -n "$precondition" && -n "$candidate" ]] || { echo "Expected two followers in the RF=3 replica set. Leader: $leader, Replicas: $replicas" >&2; exit 1; }
jq -n --arg topic "$TOPIC" --argjson leader "$leader" --argjson candidate "$candidate" \
  --argjson precondition "$precondition" \
  --argjson replicas "$(jq -Rn --arg v "$replicas" '$v|split(",")|map(tonumber)')" \
  --argjson isr "$(jq -Rn --arg v "$isr" '$v|split(",")|map(tonumber)')" \
  --arg elr "$elr" --arg lastKnownElr "$last_elr" \
  '{topic:$topic,partition:0,leaderBefore:$leader,replicas:$replicas,isrBefore:$isr,elrBefore:$elr,lastKnownElrBefore:$lastKnownElr,preconditionBrokerId:$precondition,candidateBrokerId:$candidate}' \
  > "$RUN_DIR/candidate-selection.json"

echo "Precondition broker $precondition and ELR candidate $candidate were fully in ISR after the acknowledged workload."
snapshot "before-fault" >/dev/null

# First reduce ISR from three to min.insync.replicas (two). ELR must remain empty.
CURRENT_PHASE="precondition-isolation"
echo "Isolating precondition broker $precondition (ISR should fall from 3 to 2; ELR must remain empty)."
disconnect_broker "$precondition" "$CURRENT_PHASE"
precondition_removed=0
deadline=$((SECONDS+TIMEOUT))
while (( SECONDS < deadline )); do
  line="$(describe_topic | partition_line)"
  current_isr="$(printf '%s\n' "$line" | field Isr:)"
  current_elr="$(printf '%s\n' "$line" | field Elr:)"
  snapshot "precondition-isolated" >/dev/null
  if ! isr_has "$current_isr" "$precondition" && isr_has "$current_isr" "$candidate" \
    && [[ "$(csv_count "$current_isr")" -eq 2 && -z "$current_elr" ]]; then
    precondition_removed=1
    break
  fi
  sleep 1
done
[[ "$precondition_removed" -eq 1 ]] || {
  echo "Precondition broker $precondition did not leave ISR at size two with ELR empty." >&2
  echo "Current ISR: $current_isr, ELR: $current_elr" >&2
  exit 1
}
printf '%s\n' "$line" > "$RUN_DIR/partition-line-precondition-isolated.txt"
echo "Precondition isolated: ISR=$current_isr, ELR=$current_elr"

# Now reduce ISR below min.insync.replicas. Kafka should add this removed follower to ELR.
CURRENT_PHASE="elr-candidate-isolation"
echo "Isolating ELR candidate $candidate (ISR should fall from 2 to 1; candidate must appear in ELR)."
disconnect_broker "$candidate" "$CURRENT_PHASE"
candidate_removed=0
deadline=$((SECONDS+TIMEOUT))
while (( SECONDS < deadline )); do
  line="$(describe_topic | partition_line)"
  current_isr="$(printf '%s\n' "$line" | field Isr:)"
  current_elr="$(printf '%s\n' "$line" | field Elr:)"
  snapshot "candidate-isolated" >/dev/null
  if ! isr_has "$current_isr" "$candidate" && elr_has "$current_elr" "$candidate" \
    && [[ "$(csv_count "$current_isr")" -eq 1 ]]; then
    candidate_removed=1
    break
  fi
  sleep 1
done
[[ "$candidate_removed" -eq 1 ]] || {
  echo "Candidate $candidate did not enter Elr when ISR fell below min.insync.replicas; refusing to claim ELR eligibility." >&2
  echo "Current ISR: $current_isr, ELR: $current_elr" >&2
  exit 1
}
printf '%s\n' "$line" > "$RUN_DIR/partition-line-candidate-elr.txt"
echo "Candidate entered ELR: ISR=$current_isr, ELR=$current_elr"
jq -n --argjson precondition "$precondition" --argjson candidate "$candidate" \
  --argjson isr "$(jq -Rn --arg v "$current_isr" '$v|split(",")|map(select(length>0)|tonumber)')" \
  --argjson elr "$(jq -Rn --arg v "$current_elr" '$v|split(",")|map(select(length>0)|tonumber)')" \
  '{preconditionBrokerId:$precondition,candidateBrokerId:$candidate,isr:$isr,elr:$elr,candidateObservedInElr:($elr|index($candidate)!=null)}' \
  > "$RUN_DIR/candidate-eligibility.json"

remaining_isr=()
IFS=',' read -r -a isr_members <<< "$current_isr"
for broker in "${isr_members[@]}"; do [[ -n "$broker" ]] && remaining_isr+=("$broker"); done
[[ "${#remaining_isr[@]}" -eq 1 ]] || { echo "Expected exactly one ISR broker after ELR candidate isolation. ISR: $current_isr" >&2; exit 1; }
for broker in "${remaining_isr[@]}"; do
  CURRENT_PHASE="isr-broker-$broker"
  echo "Isolating final ISR broker $broker (ISR should become empty)."
  disconnect_broker "$broker" "$CURRENT_PHASE"
  snapshot "isr-broker-$broker-isolated" >/dev/null
done

all_isr_down=0
deadline=$((SECONDS+TIMEOUT))
while (( SECONDS < deadline )); do
  line="$(describe_topic | partition_line)"
  current_isr="$(printf '%s\n' "$line" | field Isr:)"
  if [[ -z "$current_isr" ]]; then all_isr_down=1; break; fi
  sleep 1
done
[[ "$all_isr_down" -eq 1 ]] || {
  echo "ISR members did not leave ISR after isolation." >&2
  echo "Current ISR: $current_isr" >&2
  exit 1
}
current_leader="$(printf '%s\n' "$line" | field Leader:)"
[[ "$current_leader" == "-1" || "$current_leader" == "none" ]] || {
  echo "Expected no partition leader while ISR is empty; found leader $current_leader." >&2
  echo "Partition state: $line" >&2
  exit 1
}
empty_isr_leader="-1"
printf '%s\n' "$line" > "$RUN_DIR/partition-state-all-isr-isolated.txt"
echo "All ISR members isolated: ISR empty and leader unavailable."
require_broker_processes_running
require_controller_quorum "all-isr-isolated"
snapshot "all-isr-isolated" >/dev/null

CURRENT_PHASE="elr-candidate-isolation"
echo "Reconnecting ELR candidate $candidate (should be elected leader from ELR)."
reconnect_broker "$candidate"
require_controller_quorum "candidate-election"
elected=0
deadline=$((SECONDS+TIMEOUT))
while (( SECONDS < deadline )); do
  line="$(describe_topic | partition_line)"
  current_leader="$(printf '%s\n' "$line" | field Leader:)"
  snapshot "post-candidate-reconnect" >/dev/null
  if [[ "$current_leader" == "$candidate" ]]; then elected=1; break; fi
  sleep 1
done
[[ "$elected" -eq 1 ]] || {
  echo "ELR candidate $candidate did not become leader after reconnect." >&2
  echo "Current leader: ${current_leader:-none}, ISR: $(printf '%s\n' "$line" | field Isr:)" >&2
  exit 1
}
printf '%s\n' "$line" > "$RUN_DIR/partition-state-after-election.txt"
echo "Candidate $candidate elected leader."
jq -n --argjson candidate "$candidate" --argjson leader "$current_leader" \
  --arg emptyLeader "$empty_isr_leader" \
  --arg state "$(cat "$RUN_DIR/partition-state-after-election.txt")" \
  '{candidateBrokerId:$candidate,electedLeaderId:$leader,elrElectionObserved:($candidate==$leader),
    leaderDuringEmptyIsr:$emptyLeader,emptyIsrLeaderUnavailable:($emptyLeader=="-1"),
    brokerProcessesAndLocalListenersStayedRunning:true,controllerQuorumStayedHealthy:true,
    partitionState:$state}' \
  > "$RUN_DIR/elr-election-result.json"

# Restore all isolated ISR brokers, without restarting any broker container.
for broker in "${remaining_isr[@]}"; do
  CURRENT_PHASE="isr-broker-$broker"
  echo "Reconnecting ISR broker $broker."
  reconnect_broker "$broker"
done
CURRENT_PHASE="precondition-isolation"
echo "Reconnecting precondition broker $precondition."
reconnect_broker "$precondition"
for broker in "${BROKERS[@]}"; do
  service="$(service_for "$broker")"
  container_running "$service" || { echo "Broker container did not return: $service" >&2; exit 1; }
  dc exec -T "$service" /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "$service:19092" >/dev/null
done
require_controller_quorum "after-recovery"
final_ok=0
deadline=$((SECONDS+TIMEOUT))
while (( SECONDS < deadline )); do
  line="$(describe_topic | partition_line)"
  final_isr="$(printf '%s\n' "$line" | field Isr:)"
  if [[ "$(tr ',' '\n' <<< "$final_isr" | sed '/^$/d' | wc -l)" -eq 3 ]]; then final_ok=1; break; fi
  sleep 1
done
[[ "$final_ok" -eq 1 ]] || {
  echo "All three replicas did not rejoin ISR after recovery." >&2
  echo "Current ISR: $final_isr" >&2
  exit 1
}
printf '%s\n' "$line" > "$RUN_DIR/partition-state-after-replica-recovery.txt"
echo "All replicas recovered: ISR=$final_isr"

echo "Running independent ledger verification."
java -jar "$JAR" verify --output-dir "$OUTPUT_DIR" --run-id "$RUN_ID" \
  --report "$REPORT" --evidence-bundle "$BUNDLE" --timeout-ms 120000 \
  > "$RUN_DIR/verifier.log"
jq -e --argjson count "$COUNT" '.status=="PASS" and .scanComplete==true and .confirmedWrites==$count and .preservedWrites==$count and .missingConfirmedWrites==0 and .payloadMismatches==0 and .locationMismatches==0 and .duplicateRecordIds==0 and .unknownOutcomesFound==0 and .unresolvedIntentsFound==0 and .contradictoryProducerOutcomes==0' "$REPORT" >/dev/null || {
  echo "Independent verification failed. Report:" >&2
  cat "$REPORT" >&2
  exit 1
}

jq -n --arg runId "$RUN_ID" --arg topic "$TOPIC" --argjson candidate "$candidate" \
  --argjson count "$COUNT" --slurpfile eligibility "$RUN_DIR/candidate-eligibility.json" \
  --slurpfile election "$RUN_DIR/elr-election-result.json" --slurpfile verification "$REPORT" \
  '{schemaVersion:1,scenarioId:"RG-05",runId:$runId,kafkaVersion:"4.4.0",topic:$topic,failureModel:"network-isolation; broker processes and named volumes remain running",candidate:$eligibility[0],election:$election[0],workload:{confirmedWrites:$count,acks:"all",minInsyncReplicas:2},independentVerification:$verification[0]}' > "$RUN_DIR/scenario.json"
(
  cd "$RUN_DIR"
  file_list="$(mktemp)"
  find . -type f ! -name evidence.sha256 -print0 > "$file_list"
  sort -z "$file_list" | xargs -0 sha256sum > evidence.sha256
  rm -f "$file_list"
)
echo "RG-05 PASS: observed ELR candidate $candidate elected leader; independent ledger verification passed."

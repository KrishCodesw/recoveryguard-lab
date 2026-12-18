#!/usr/bin/env bash
set -Eeuo pipefail

RUN_ID="${1:-}"
TOPIC="${2:-}"
OUT="${3:-runs}"
JAR="ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar"
COUNT="${RG08_RECORD_COUNT:-15000}"
INTERVAL_MS="${RG08_INTERVAL_MS:-5}"
GAP_MS="${RG08_OBSERVATION_INTERVAL_MS:-60000}"
HOLD_MS="${RG08_OUTAGE_HOLD_MS:-750}"
MONITOR_MS="${RG08_MONITOR_INTERVAL_MS:-100}"
TIMEOUT="${RG08_TIMEOUT_SECONDS:-90}"
BOOTSTRAP="${RG08_BOOTSTRAP_SERVERS:-localhost:29092,localhost:39092,localhost:49092}"
CAPTURE_DB="${RG08_CAPTURE_DB:-}"
FAILURE_ID="rg-08-${RUN_ID}-short-outage"
DIR="$OUT/$RUN_ID"
MANIFEST="$DIR/manifest.json"
LEDGER="$DIR/events.jsonl"
MONITOR="$DIR/high-frequency.jsonl"
SPARSE="$DIR/sparse-observations.jsonl"
PRODUCER_LOG="$DIR/producer.log"
REPORT="$OUT/reports/$RUN_ID-verification.json"
BUNDLE="$OUT/reports/$RUN_ID-evidence.json"
SCENARIO="$DIR/scenario.json"

[[ -n "$RUN_ID" && -n "$TOPIC" && -s "$JAR" && -s "$MANIFEST" ]] || { echo "run-id, topic, JAR, and manifest are required" >&2; exit 2; }
[[ "$(jq -r .runId "$MANIFEST")" == "$RUN_ID" && "$(jq -r .topic "$MANIFEST")" == "$TOPIC" ]] || { echo "run manifest mismatch" >&2; exit 2; }
for n in "$COUNT" "$GAP_MS" "$HOLD_MS" "$MONITOR_MS" "$TIMEOUT"; do [[ "$n" =~ ^[1-9][0-9]*$ ]] || exit 2; done
[[ "$INTERVAL_MS" =~ ^[0-9]+$ ]] || exit 2
command -v jq >/dev/null && command -v timeout >/dev/null || exit 2
mkdir -p "$(dirname "$REPORT")"
jpath(){ if command -v cygpath >/dev/null 2>&1; then cygpath -w "$1"; else printf '%s\n' "$1"; fi; }
JAR_PATH="$(jpath "$JAR")"
OUT_JAVA="$(jpath "$OUT")"
REPORT_JAVA="$(jpath "$REPORT")"
BUNDLE_JAVA="$(jpath "$BUNDLE")"

producer=""
follower_service=""
stopped=0
failure_started=0
failure_ended=0
cleanup(){
  local status=$?; trap - EXIT
  if [[ -n "$producer" ]] && kill -0 "$producer" 2>/dev/null; then kill "$producer" 2>/dev/null || true; wait "$producer" 2>/dev/null || true; fi
  if [[ "$stopped" -eq 1 ]]; then docker compose start "$follower_service" >/dev/null 2>&1 || true; fi
  if [[ "$failure_started" -eq 1 && "$failure_ended" -eq 0 ]]; then
    java -jar "$JAR_PATH" failure-end --output-dir "$OUT_JAVA" --run-id "$RUN_ID" --failure-id "$FAILURE_ID" --result failed --details "RG-08 aborted" >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT

topic_description(){
  local service
  while IFS= read -r service; do
    [[ -n "$service" ]] || continue
    if MSYS_NO_PATHCONV=1 timeout --signal=TERM 8s docker compose exec -T "$service" /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server "$service:19092" --describe --topic "$TOPIC" 2>/dev/null; then return 0; fi
  done < <(docker compose ps --status running --services)
  return 1
}
read_state(){
  local raw leader_value replicas_value isr_value
  raw="$(topic_description | awk '/Partition:/ {
    for(i=1;i<=NF;i++){if($i=="Leader:")l=$(i+1);if($i=="Replicas:")r=$(i+1);if($i=="Isr:")s=$(i+1)}
    n++
  } END {if(n!=1||l==""||r==""||s=="")exit 1;print l "|" r "|" s}')" || return 1
  IFS='|' read -r leader_value replicas_value isr_value <<< "$raw"
  replicas_value="$(tr ',' '\n' <<< "$replicas_value" | sort -n | paste -sd, -)"
  isr_value="$(tr ',' '\n' <<< "$isr_value" | sort -n | paste -sd, -)"
  printf '%s %s %s\n' "$leader_value" "$replicas_value" "$isr_value"
}
isr_count(){ awk -F, '{if($1=="")print 0;else print NF}' <<< "$1"; }
record_state(){
  local file="$1" type="$2" state="$3" l r i
  read -r l r i <<< "$state"
  jq -cn --arg at "$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)" --arg type "$type" \
    --arg r "$r" --arg i "$i" --argjson l "$l" \
    '{observedAt:$at,type:$type,leader:$l,replicas:$r,isr:$i,isrCount:($i|split(",")|length)}' >> "$file"
}
svc(){ case "$1" in 1) echo kafka-1;; 2) echo kafka-2;; 3) echo kafka-3;; *) return 1;; esac; }

echo "RG-08 preflight."
before="$(read_state)"
read -r leader _ initial_isr <<< "$before"
[[ "$(isr_count "$initial_isr")" -eq 3 ]] || { echo "expected ISR=3; got $before" >&2; exit 1; }
controller="$(timeout --signal=TERM 12s java -jar "$JAR_PATH" controller-id --bootstrap-servers "$BOOTSTRAP" --timeout-ms 10000)"
follower=""
for id in 1 2 3; do if [[ "$id" != "$leader" && "$id" != "$controller" ]]; then follower="$id"; break; fi; done
[[ -n "$follower" ]] || { echo "no separate follower found" >&2; exit 1; }
follower_service="$(svc "$follower")"
echo "Leader=$leader controller=$controller follower=$follower"

java -jar "$JAR_PATH" produce --output-dir "$OUT_JAVA" --run-id "$RUN_ID" \
  --count "$COUNT" --payload-bytes 256 --interval-ms "$INTERVAL_MS" >"$PRODUCER_LOG" 2>&1 &
producer=$!
deadline=$((SECONDS+TIMEOUT))
while ((SECONDS<deadline)); do
  confirmed="$(jq -s '[.[]|select(.eventType=="ACK_CONFIRMED")]|length' "$LEDGER" 2>/dev/null || echo 0)"
  if [[ "$confirmed" =~ ^[0-9]+$ ]] && ((confirmed>=100)); then break; fi
  kill -0 "$producer" 2>/dev/null || { cat "$PRODUCER_LOG" >&2; exit 1; }
  sleep 0.2
done
((SECONDS<deadline)) || { echo "100 confirmed writes not reached" >&2; exit 1; }

# Product integration supplies its active SQLite file. Do not inject the
# fault until the Product has committed its first metadata observation.
if [[ -n "$CAPTURE_DB" ]]; then
  deadline=$((SECONDS+30))
  while ((SECONDS<deadline)); do
    if python3 - "$CAPTURE_DB" <<'PY' >/dev/null 2>&1
import sqlite3, sys
db = sqlite3.connect(sys.argv[1], timeout=1)
try:
    row = db.execute("SELECT COUNT(*) FROM observations").fetchone()
    raise SystemExit(0 if row and row[0] >= 1 else 1)
finally:
    db.close()
PY
    then
      echo "Product baseline observation is committed."
      break
    fi
    sleep 0.2
  done
  ((SECONDS<deadline)) || { echo "Product baseline observation was not committed." >&2; exit 1; }
fi

before="$(read_state)"
record_state "$SPARSE" before "$before"
read -r sparse_leader sparse_replicas sparse_isr <<< "$before"
[[ "$sparse_leader" == "$leader" && "$(isr_count "$sparse_isr")" -eq 3 ]] || { echo "sparse baseline is not healthy" >&2; exit 1; }
sparse_start="$(date +%s)"

java -jar "$JAR_PATH" failure-start --output-dir "$OUT_JAVA" --run-id "$RUN_ID" \
  --failure-id "$FAILURE_ID" --target "$follower_service" --action container-kill \
  --details "Short follower outage between sparse observations. Poll interval ${GAP_MS}ms."
failure_started=1
stopped=1
docker compose kill "$follower_service"

outage=0
deadline=$((SECONDS+TIMEOUT))
while ((SECONDS<deadline)); do
  if state="$(read_state 2>/dev/null)"; then
    record_state "$MONITOR" outage "$state"
    read -r current_leader _ current_isr <<< "$state"
    if [[ "$current_leader" == "$leader" && "$(isr_count "$current_isr")" -eq 2 ]]; then
      outage=1
      outage_at="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
      break
    fi
  fi
  sleep "$(awk -v ms="$MONITOR_MS" 'BEGIN{printf "%.3f",ms/1000}')"
done
[[ "$outage" -eq 1 ]] || { echo "monitor did not observe ISR=2" >&2; exit 1; }
sleep "$(awk -v ms="$HOLD_MS" 'BEGIN{printf "%.3f",ms/1000}')"
kill -0 "$producer" 2>/dev/null || { echo "producer ended during outage" >&2; exit 1; }

docker compose start "$follower_service"
stopped=0
recovered=0
deadline=$((SECONDS+TIMEOUT))
while ((SECONDS<deadline)); do
  if state="$(read_state 2>/dev/null)"; then
    record_state "$MONITOR" recovery "$state"
    read -r current_leader _ current_isr <<< "$state"
    if [[ "$current_leader" == "$leader" && "$(isr_count "$current_isr")" -eq 3 ]]; then
      recovered=1
      recovery_at="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
      break
    fi
  fi
  sleep "$(awk -v ms="$MONITOR_MS" 'BEGIN{printf "%.3f",ms/1000}')"
done
[[ "$recovered" -eq 1 ]] || { echo "monitor did not observe ISR=3" >&2; exit 1; }
kill -0 "$producer" 2>/dev/null || { echo "producer ended before recovery was observed" >&2; exit 1; }
java -jar "$JAR_PATH" failure-end --output-dir "$OUT_JAVA" --run-id "$RUN_ID" \
  --failure-id "$FAILURE_ID" --result completed --details "Lab monitor observed ISR=3->2->3 between sparse samples."
failure_ended=1

gap_sec=$(((GAP_MS+999)/1000))
elapsed=$(( $(date +%s)-sparse_start ))
remaining=$((gap_sec-elapsed))
((remaining<=0)) || sleep "$remaining"
after="$(read_state)"
record_state "$SPARSE" after "$after"
read -r final_leader final_replicas final_isr <<< "$after"
[[ "$final_leader" == "$sparse_leader" && "$final_replicas" == "$sparse_replicas" && "$final_isr" == "$sparse_isr" ]] || {
  echo "sparse before/after states differ: before=$before after=$after" >&2; exit 1;
}

producer_status=0
wait "$producer" || producer_status=$?
producer=""
[[ "$producer_status" -eq 0 ]] || { cat "$PRODUCER_LOG" >&2; exit 1; }
java -jar "$JAR_PATH" verify --output-dir "$OUT_JAVA" --run-id "$RUN_ID" \
  --report "$REPORT_JAVA" --evidence-bundle "$BUNDLE_JAVA" --timeout-ms 120000
jq -e '.status=="PASS" and .missingConfirmedWrites==0 and .payloadMismatches==0
  and .locationMismatches==0 and .duplicateRecordIds==0
  and .contradictoryProducerOutcomes==0 and .rejectedOutcomesFoundInReadback==0' "$REPORT" >/dev/null
[[ "$(jq -s '[.[]|select(.isrCount==2)]|length' "$MONITOR")" -gt 0 ]]
[[ "$(jq -s '[.[]|select(.isrCount==3)]|length' "$MONITOR")" -gt 0 ]]

jq -n --arg runId "$RUN_ID" --arg topic "$TOPIC" --arg follower "$follower_service" \
  --arg outageAt "$outage_at" --arg recoveryAt "$recovery_at" --arg before "$before" \
  --arg after "$after" --argjson leader "$leader" --argjson controller "$controller" \
  --argjson pollGapMs "$GAP_MS" --argjson monitorMs "$MONITOR_MS" \
  --argjson confirmed "$(jq -s '[.[]|select(.eventType=="ACK_CONFIRMED")]|length' "$LEDGER")" \
  --slurpfile report "$REPORT" \
  '{schemaVersion:1,scenarioId:"RG-08",runId:$runId,topic:$topic,kafkaVersion:"4.4.0",
  fault:{follower:$follower,leader:$leader,controller:$controller,outageObservedAt:$outageAt,recoveryObservedAt:$recoveryAt},
  sparseObservationIntervalMs:$pollGapMs,monitorIntervalMs:$monitorMs,
  sparseBefore:$before,sparseAfter:$after,sparseBeforeEqualsAfter:($before==$after),
  highFrequencySawIsrTwo:true,highFrequencySawIsrThree:true,
  confirmedWrites:$confirmed,labVerifier:$report[0]}' > "$SCENARIO"
jq -e '.sparseBeforeEqualsAfter and .highFrequencySawIsrTwo and .highFrequencySawIsrThree and .labVerifier.status=="PASS"' "$SCENARIO" >/dev/null
echo "RG-08 PASS: the Lab monitor observed the outage and recovery; sparse endpoint samples stayed healthy."

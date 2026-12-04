#!/usr/bin/env bash
set -Eeuo pipefail

# Run from the RecoveryGuard Lab repository root.
# Usage: bash scripts/rg-06-ack-uncertainty.sh <run-id> <topic> [output-root]

RUN_ID="${1:-}"
TOPIC="${2:-}"
OUTPUT_ROOT="${3:-runs/rg06}"
JAR="ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar"
BOOTSTRAP_SERVERS="${RG06_BOOTSTRAP_SERVERS:-localhost:8666,localhost:8667,localhost:8668}"
TOXIPROXY_API="${TOXIPROXY_API_URL:-http://localhost:8474}"
REQUEST_TIMEOUT_MS="${RG06_REQUEST_TIMEOUT_MS:-5000}"
DOWNSTREAM_LATENCY_MS="${RG06_DOWNSTREAM_LATENCY_MS:-20000}"
PAYLOAD_BYTES="${RG06_PAYLOAD_BYTES:-256}"
RUNS_DIR="$OUTPUT_ROOT/runs"
REPORT_DIR="$OUTPUT_ROOT/reports"
VERIFICATION_REPORT="$REPORT_DIR/$RUN_ID-verification.json"
EVIDENCE_BUNDLE="$REPORT_DIR/$RUN_ID-evidence.json"

if [[ -z "$RUN_ID" || -z "$TOPIC" ]]; then
  echo "Usage: $0 <run-id> <topic> [output-root]" >&2
  exit 2
fi

if [[ ! "$RUN_ID" =~ ^[A-Za-z0-9._-]{1,80}$ ]]; then
  echo "Invalid run ID. Use 1-80 letters, digits, dots, underscores, or hyphens." >&2
  exit 2
fi

if [[ ! "$TOPIC" =~ ^[A-Za-z0-9._-]{1,249}$ ]]; then
  echo "Invalid topic name." >&2
  exit 2
fi

if [[ ! -s "$JAR" ]]; then
  echo "Ground-truth JAR not found. Build it first:" >&2
  echo "mvn --batch-mode --no-transfer-progress -f ground-truth/pom.xml clean verify" >&2
  exit 2
fi

# Java on Windows requires native paths. Bash and jq keep their normal paths.
java_path() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -w "$1"
  else
    printf '%s\n' "$1"
  fi
}

jq_path() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -w "$1"
  else
    printf '%s\n' "$1"
  fi
}

JAR_PATH="$(java_path "$JAR")"
RUNS_DIR_JAVA="$(java_path "$RUNS_DIR")"
REPORT_JAVA="$(java_path "$VERIFICATION_REPORT")"
EVIDENCE_JAVA="$(java_path "$EVIDENCE_BUNDLE")"

mkdir -p "$RUNS_DIR" "$REPORT_DIR"

if ! docker compose ps --status running --services | grep -Fxq toxiproxy; then
  echo "Toxiproxy is not running. Start the Lab cluster first:" >&2
  echo "docker compose up -d --wait --wait-timeout 240" >&2
  exit 2
fi

echo "=== RG-06: producer acknowledgement uncertainty ==="
echo "Run ID: $RUN_ID"
echo "Topic: $TOPIC"
echo "Fault listener bootstrap: $BOOTSTRAP_SERVERS"
echo "Toxiproxy API: $TOXIPROXY_API"

echo "Creating a unique topic for this run..."
MSYS_NO_PATHCONV=1 docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --create \
  --topic "$TOPIC" \
  --partitions 1 \
  --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000

echo "Creating the independent ground-truth run..."
java -jar "$JAR_PATH" create \
  --output-dir "$RUNS_DIR_JAVA" \
  --run-id "$RUN_ID" \
  --topic "$TOPIC" \
  --bootstrap-servers "$BOOTSTRAP_SERVERS" \
  --producer-idempotence false \
  --producer-retries 0 \
  --description "RG-06 producer acknowledgement uncertainty through a downstream-only response delay"

echo "Sending one confirmed warm-up record, then one uncertain record..."
producer_output="$(java -jar "$JAR_PATH" produce-uncertain \
  --output-dir "$RUNS_DIR_JAVA" \
  --run-id "$RUN_ID" \
  --toxiproxy-api "$TOXIPROXY_API" \
  --request-timeout-ms "$REQUEST_TIMEOUT_MS" \
  --downstream-latency-ms "$DOWNSTREAM_LATENCY_MS" \
  --payload-bytes "$PAYLOAD_BYTES")"
printf '%s\n' "$producer_output"

jq -e '
  .producerOutcome == "UNKNOWN"
  and .expectedTimeoutObserved == true
  and (.leaderBrokerId >= 1 and .leaderBrokerId <= 3)
  and (.uncertainRecordId | type == "string" and length > 0)
' <<< "$producer_output" >/dev/null

echo "Running the independent post-fault record verifier..."
verify_status=0
java -jar "$JAR_PATH" verify \
  --output-dir "$RUNS_DIR_JAVA" \
  --run-id "$RUN_ID" \
  --report "$REPORT_JAVA" \
  --evidence-bundle "$EVIDENCE_JAVA" \
  --timeout-ms 60000 || verify_status=$?

# INCONCLUSIVE is the expected verifier exit status for an unknown producer result.
if [[ "$verify_status" -ne 1 ]]; then
  echo "Expected verifier exit status 1 (INCONCLUSIVE); received $verify_status." >&2
  exit 1
fi

REPORT_JQ="$(jq_path "$VERIFICATION_REPORT")"
EVIDENCE_JQ="$(jq_path "$EVIDENCE_BUNDLE")"

jq -e '
  .status == "INCONCLUSIVE"
  and .scanComplete == true
  and .confirmedWrites == 1
  and .preservedWrites == 1
  and .missingConfirmedWrites == 0
  and .unknownOutcomesFound == 1
  and .unknownOutcomesMissing == 0
  and .consumerGroupJoined == false
  and .offsetsCommitted == false
' "$REPORT_JQ" >/dev/null

jq -e '
  .schemaVersion == 1
  and .producerAcknowledgements.complete == true
  and .postRecoveryReadback.complete == true
  and .producerAcknowledgements.sourceId != .postRecoveryReadback.sourceId
  and ([.producerAcknowledgements.outcomes[] | select(.outcome == "ACKNOWLEDGED")] | length) == 1
  and ([.producerAcknowledgements.outcomes[] | select(.outcome == "UNKNOWN")] | length) == 1
  and ([.postRecoveryReadback.records[]] | length) == 2
' "$EVIDENCE_JQ" >/dev/null

echo "RG-06 LAB PASS: one confirmed write preserved; one unknown outcome found in readback."
echo "Verifier status is INCONCLUSIVE by design. The producer did not receive the acknowledgement."
echo "Verification report: $VERIFICATION_REPORT"
echo "Evidence bundle: $EVIDENCE_BUNDLE"

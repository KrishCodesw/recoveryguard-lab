# RG-01 measurements and Lab JAR

This document records the host baseline, RG-01 measurement methodology, and the runnable ground-truth JAR commands for milestone P10. Measurements that cannot be taken in the current CI workflow are stated as such; no values are estimated.

## 1. Host baseline

RG-01 runs on GitHub Actions `ubuntu-latest` runners. The runner specification is published by GitHub and is not estimated:

| Resource | Value |
|---|---|
| Runner image | ubuntu-22.04 (GitHub-hosted) |
| CPU | 4 vCPU (x86_64) |
| Memory | 16 GB RAM |
| Storage | 14 GB SSD |
| Kafka | Apache Kafka 4.4.0 (`apache/kafka:4.4.0` Docker image) |
| Java | Eclipse Temurin 17 |
| Docker | Docker Engine with Docker Compose v2 |

Source: [GitHub Actions runner specifications](https://docs.github.com/en/actions/using-github-hosted-runners/about-github-hosted-runners).

## 2. RG-01 CI workload

The RG-01 CI workflow (`.github/workflows/rg01-experiment.yml`) uses these parameters:

| Parameter | Value |
|---|---|
| Record count | 10,000 |
| Payload size | 256 bytes |
| Send interval | 5 ms |
| Fault hold | 10 seconds |
| Repetitions | 3 |
| Topic | RF=3, min.insync.replicas=2, 1 partition |

**Decision: keep the CI workload as-is.** No measurement taken in this milestone justifies changing the workload. The workload is sufficient to exercise the follower-stop-and-restart recovery path and to produce a bounded ledger for verification.

## 3. Measurements

### 3.1 Throughput

**Status: computable from the retained ledger artifact.**

The ledger (`events.jsonl`) records every `ACK_CONFIRMED` event with a `recordedAt` ISO-8601 timestamp. Throughput is the count of confirmed writes divided by the time span between the first and last `ACK_CONFIRMED` timestamps.

```bash
python3 -c "
import json, sys
from datetime import datetime
acks = []
for line in sys.stdin:
    e = json.loads(line)
    if e['eventType'] == 'ACK_CONFIRMED':
        acks.append(datetime.fromisoformat(e['recordedAt'].replace('Z', '+00:00')))
if acks:
    span = (acks[-1] - acks[0]).total_seconds()
    print(json.dumps({
        'confirmedWrites': len(acks),
        'firstAck': str(acks[0]),
        'lastAck': str(acks[-1]),
        'spanSeconds': span,
        'throughputRecordsPerSecond': len(acks) / span if span > 0 else None
    }, indent=2))
" < runs/<run-id>/events.jsonl
```

To compute throughput from a specific CI run, download the `rg01-evidence-<run-id>` artifact from the [RG-01 workflow runs](https://github.com/KrishCodesw/recoveryguard-lab/actions/workflows/rg01-experiment.yml) and run the command above against `events.jsonl`.

### 3.2 Producer latency percentiles

**Status: computable from the retained ledger artifact.**

Every event has a `recordedAt` timestamp (ISO-8601, millisecond precision). The `SEND_INTENT` event is recorded immediately before `producer.send()` is called. The `ACK_CONFIRMED` event is recorded in the producer callback when the broker acknowledges the write. The difference between the two `recordedAt` timestamps for the same `recordId` is the end-to-end producer latency for that record.

```bash
python3 -c "
import json, sys
from datetime import datetime
intents = {}
acks = []
for line in sys.stdin:
    e = json.loads(line)
    t = datetime.fromisoformat(e['recordedAt'].replace('Z', '+00:00'))
    if e['eventType'] == 'SEND_INTENT':
        intents[e['recordId']] = t
    elif e['eventType'] == 'ACK_CONFIRMED':
        acks.append((e['recordId'], t))
latencies = sorted([(acks[i][1] - intents[acks[i][0]]).total_seconds() * 1000
                    for i in range(len(acks)) if acks[i][0] in intents])
n = len(latencies)
if n > 0:
    print(json.dumps({
        'count': n,
        'p50Ms': latencies[n // 2],
        'p95Ms': latencies[int(n * 0.95)],
        'p99Ms': latencies[int(n * 0.99)],
        'maxMs': latencies[-1]
    }, indent=2))
" < runs/<run-id>/events.jsonl
```

Note: the `ACK_CONFIRMED` event also contains a `timestamp` field (the Kafka broker timestamp from `RecordMetadata.timestamp()`), which can be used to compute broker-side latency independently of the ledger's `recordedAt`.

### 3.3 Broker resource use (CPU and memory)

**Status: cannot be captured in the current CI workflow.**

The RG-01 runner (`scripts/rg-01-sustained-load.sh`) does not start a `docker stats` sampler or any other resource monitor during the run. The GitHub Actions runner does not expose per-container CPU/memory metrics in the workflow log. Adding this measurement would require modifying the runner to start a background `docker stats --no-stream` sampler that writes to a file in the run directory, and adding an artifact upload step for that file.

This is not estimated. It is recorded as a CI measurement gap.

### 3.4 Replication lag

**Status: cannot be captured in the current CI workflow.**

Replication lag (the difference between the leader's high watermark and each follower's log end offset) is not exposed by `kafka-topics.sh --describe`. Reading it requires either:
- JMX access to the broker's `UnderReplicatedPartitions` and `UnderMinIsrPartitionCount` MBeans, or
- `kafka-log-dirs.sh --describe` to inspect each replica's log end offset, or
- A Kafka consumer that reads from a specific replica (not supported by the standard consumer API).

The current RG-01 runner does none of these. The partition state recorded by the runner (Leader, Replicas, ISR) confirms that ISR shrank to 2 and returned to 3, but it does not quantify how far the recovered follower lagged before rejoining ISR.

This is not estimated. It is recorded as a CI measurement gap.

### 3.5 Recovery time

**Status: computable from the RG-01 runner's state-transition timestamps in the CI logs.**

The runner echoes the ISR state transitions with CI log timestamps:
- `Confirmed follower outage state` — ISR dropped to 2 (follower killed)
- `Restarting follower while workload continues...` — follower container restarted
- The ISR=3 confirmation — follower rejoined ISR

Recovery time = time from `Restarting follower` to the ISR=3 confirmation.

To extract this from a CI run, download the RG-01 workflow run logs and find the timestamps of these two lines in each repetition's output. The GitHub Actions log lines are prefixed with a high-precision UTC timestamp.

Alternatively, if the runner is modified to write state-transition timestamps to a file (like the RG-05 runner's `state-timeline.jsonl`), recovery time can be computed from the artifact directly. The current RG-01 runner does not write a state timeline file.

### 3.6 Summary of measurement status

| Measurement | Status in current CI |
|---|---|
| Host baseline | Recorded (GitHub Actions runner spec) |
| Throughput | Computable from ledger artifact |
| Producer latency percentiles | Computable from ledger artifact |
| Broker resource use (CPU/memory) | **Cannot be captured** — no `docker stats` sampler in runner |
| Replication lag | **Cannot be captured** — no JMX or log-dirs query in runner |
| Recovery time | Computable from CI log timestamps; not in artifact |

## 4. Runnable ground-truth JAR

The ground-truth module produces a runnable shaded JAR via the `maven-shade-plugin` (configured in `ground-truth/pom.xml`). The main class is `com.recoveryguard.lab.groundtruth.GroundTruthCli`.

### 4.1 Build commands

```bash
# Build the shaded JAR and run unit tests
mvn --batch-mode --no-transfer-progress -f ground-truth/pom.xml clean verify

# The JAR is produced at:
#   ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar
```

### 4.2 JAR commands

```bash
# Show help (exits 0)
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar --help

# Create a run manifest
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
  --topic <topic> --bootstrap-servers <host:port> \
  --output-dir runs --run-id <run-id> --description "<text>"

# Produce confirmed writes
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar produce \
  --run-id <run-id> --count <N> --output-dir runs \
  --payload-bytes 256 --interval-ms 5 --producer-deadline-seconds 300

# Verify records independently
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar verify \
  --run-id <run-id> --output-dir runs \
  --report reports/<run-id>-verification.json \
  --evidence-bundle reports/<run-id>-evidence.json \
  --timeout-ms 120000

# Show the ledger for a run
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar show-ledger \
  --run-id <run-id> --output-dir runs

# Query the active KRaft controller ID
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar controller-id \
  --bootstrap-servers <host:port> --timeout-ms 10000
```

### 4.3 CI verification

The `GroundTruthCliTest.java` includes a JUnit test (`helpCommandReturnsZeroAndPrintsCommandList`) that verifies `GroundTruthCli.execute(new String[]{"--help"})` returns 0 and that the output contains the expected command list (`Commands:`, `controller-id`, `produce`, `verify`, `show-ledger`). This test runs in the existing `mvn verify` step of the `ground-truth.yml` workflow.

This satisfies the P10 "Done when: ground-truth CI passes and the JAR runs --help" gate.

### 4.4 Sample outputs

See:
- [Sample ledger](sample-ledger.jsonl) — synthetic `SEND_INTENT`, `ACK_CONFIRMED`, and `PRODUCE_BATCH_COMPLETED` events with a valid SHA-256 hash chain. No secrets, no real broker data, no real offsets.
- [Sample verifier report](sample-verifier-report.json) — synthetic `PASS` report with all fields populated. No secrets, no real offsets.

## 5. What was deliberately not done

- The RG-01 CI workload was not changed. No measurement justified a change.
- The RG-01 runner was not modified to add `docker stats` sampling or JMX queries. Those are CI measurement gaps, stated as such, not worked around.
- The ground-truth `pom.xml` was not changed; the shade plugin was already configured before P10.
- The `GroundTruthCli.java` was not changed; `--help` was already supported before P10.
- The `ground-truth.yml` workflow was not modified (the GitHub App used for this PR does not have `workflows` permission). The `--help` check is implemented as a JUnit test instead, which runs in the existing `mvn verify` step. A separate workflow-level `--help` smoke step can be added manually by a user with push access to workflow files.
- No Product code was changed.

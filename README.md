# RecoveryGuard Lab

**Independent Kafka recovery test and experiment environment**

RecoveryGuard Lab is the controlled engineering environment used to test Kafka recovery behaviour and to validate RecoveryGuard evidence against an independent source of truth.

The Lab contains the Kafka cluster definition, test workloads, failure-injection procedures, ground-truth recorder, and record verifier. It is not part of the RecoveryGuard product runtime.

> **Environment status (2026-12-12):** Lab acceptance passed for RG-00 (three repetitions), RG-01 (three repetitions), RG-02 (three clean repetitions; 96,000/96,000 confirmed writes preserved), RG-06 (five repetitions), and RG-08 (five repetitions). RG-04 P7 implementation is added; its three-run CI acceptance is pending. RG-05 has a live Kafka 4.4.0 ELR preflight and an implemented network-isolation recovery runner. The preflight confirmed finalized ELR level 1 and independently verified 100/100 baseline writes. The first recovery attempt ([run 48965581657](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/48965581657)) failed because the runner isolated the intended candidate while ISR still had two members, so Kafka did not add it to ELR. The runner now isolates a precondition follower first, then the intended candidate to reduce ISR below `min.insync.replicas`, and requires an observed ELR election. Three corrected repetitions are pending CI. Do not treat implementation as accepted until all three retained evidence bundles pass. See [RG-05 feasibility review](docs/rg-05-feasibility.md). RG-03 is BLOCKED until broker data and KRaft metadata use separate storage and a faultable data volume is available. RG-07 is BLOCKED until the Lab has independent VMs or cloud/Kubernetes availability zones. RG-09 is BLOCKED until transactional workloads, coordinator failure injection, and independent `read_committed` verification are available. Product integration passed five RG-06 evaluations and five RG-08 comparisons in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604). RG-02 Product-side comparison has not run. Lab acceptance is not a Product release claim.

## 1. Lab responsibilities

- Provide a repeatable Kafka test topology.
- Apply controlled failures through explicit operator scripts.
- Record experiment configuration and operator failure events.
- Generate unique test records with an independent acknowledgement ledger.
- Verify confirmed writes after recovery.
- Preserve experiment reports and logs outside the product repository.
- Provide independent results for product integration tests.

## 2. Repository structure

| Path | Responsibility |
|---|---|
| `docker-compose.yml` | Three-broker KRaft cluster and isolated FAULT listener |
| `config/toxiproxy.json` | Per-broker Toxiproxy routes for RG-06 response-delay tests |
| `ground-truth/` | Producer, durable event ledger, failure recorder, and record verifier |
| `scripts/smoke-test.sh` | Basic cluster and replication smoke test |
| `scripts/rg-00-leader-failure.sh` | RG-00 active leader failure injection; waits for confirmed writes before the fault |
| `scripts/rg-01-sustained-load.sh` | RG-01 sustained writes during a non-leader, non-controller follower outage |
| `scripts/rg-06-ack-uncertainty.sh` | RG-06 producer acknowledgement uncertainty experiment |
| `scripts/rg-08-observation-gap.sh` | RG-08 short follower outage between sparse metadata observations |
| `docs/stage-3.6-scenario-specification.md` | Scenario catalogue, evidence requirements, and experiment plan |
| `docs/rg-05-feasibility.md` | RG-05 ELR feasibility decision and required runtime/storage evidence |
| `.github/workflows/rg05-preflight.yml` | Live Kafka 4.4.0 ELR feature-level and partition-state preflight with independent baseline verification |
| `scripts/rg-05-elr-aware-recovery.sh` | ELR candidate observation, network-isolated multi-failure election, and independent ledger verification |
| `.github/workflows/rg05-elr-recovery.yml` | Three isolated RG-05 recovery repetitions with retained evidence |
| `.github/workflows/rg00-experiment.yml` | Three isolated RG-00 leader-failure repetitions |
| `.github/workflows/rg01-experiment.yml` | Three isolated RG-01 follower-recovery repetitions |
| `.github/workflows/rg02-reassignment.yml` | Three isolated RG-02 throttled reassignment and second-broker-failure repetitions |
| `.github/workflows/rg04-controller-quorum-loss.yml` | Three isolated RG-04 dedicated-controller quorum-loss repetitions |
| `.github/workflows/lab-smoke.yml` | Cluster smoke, record verification, and five RG-06 repetitions |
| `.github/workflows/rg08-observation-gap.yml` | Five isolated RG-08 repetitions with retained evidence |
| `.github/workflows/` | Lab build and scenario CI |

Run outputs belong in local `runs/` and `reports/` directories. Do not commit broker data, generated records, credentials, or run output.

## 3. Test cluster

The Compose file starts three Apache Kafka 4.4.0 nodes. Each node has broker and controller roles. The three nodes form a KRaft controller quorum.

| Setting | Value |
|---|---|
| Kafka image | `apache/kafka:4.4.0` |
| Nodes | 3 |
| Process roles | broker, controller |
| Controller quorum | 3 voters |
| Default replication factor | 3 |
| Minimum in-sync replicas | 2 |
| Listener security | PLAINTEXT for local testing |
| Broker log storage | Temporary filesystem |
| Fault proxy | Toxiproxy 2.12.0; isolated client path |

This topology is for local development and controlled experiments. It is not a production deployment template. Plaintext listeners must not be exposed to untrusted networks or used with production data.

### Host endpoints

| Node | Host endpoint |
|---|---|
| kafka-1 | `localhost:29092` |
| kafka-2 | `localhost:39092` |
| kafka-3 | `localhost:49092` |

Inside the Compose network, use `kafka-1:19092`, `kafka-2:19092`, and `kafka-3:19092`.

The isolated RG-06 listener uses host endpoints `localhost:8666`, `localhost:8667`, and `localhost:8668`. Toxiproxy's control API uses `localhost:8474`. Normal Product Observer traffic must continue to use the standard Kafka endpoints, not the fault listener.

### Start and check

Run from the repository root:

```bash
docker compose up -d --wait --wait-timeout 240
bash scripts/smoke-test.sh
```

The smoke test checks three replicas and three ISR members for each test partition. It then produces and reads a test record.

### Stop and reset

```bash
docker compose down
```

Broker data uses a temporary filesystem. It survives a container restart but is removed when the container is removed. A new cluster after container removal starts with clean broker data.

## 4. Ground-truth recorder

The `ground-truth/` Maven module is independent of product implementation. It provides:

- a Kafka producer for controlled workloads;
- unique record identities and payload hashes;
- a durable send-intent and acknowledgement ledger;
- operator-recorded failure events; and
- a record verifier that compares Kafka records with the external ledger.

The recorder must not import RecoveryGuard product classes or use a product verdict as its ground-truth result.

### Requirements

- JDK 17
- Maven 3.9 or later
- Docker Engine with Docker Compose
- Running Lab Kafka cluster
- A new, non-compacted topic for each experiment run
- Retention long enough to complete the experiment and verification
- Bash, `jq`, and GNU `timeout` for the failure-injection script

### Build

Run from the repository root:

```bash
mvn --batch-mode --no-transfer-progress -f ground-truth/pom.xml clean verify
```

Executable JAR:

```text
ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar
```

### Create a topic

Use a new topic for each run. The recorder does not create or alter Kafka topics.

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --create \
  --topic rg-00-run-001 \
  --partitions 1 \
  --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config cleanup.policy=delete \
  --config retention.ms=86400000
```

### Create a run

```bash
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
  --output-dir runs \
  --run-id rg-00-run-001 \
  --topic rg-00-run-001 \
  --bootstrap-servers localhost:29092 \
  --description "RG-00 active leader failure"
```

This creates a run manifest and append-only `events.jsonl` ledger under `runs/<run-id>/`. The ledger is stored outside Kafka and outside the broker containers.

## 5. Workload and acknowledgement semantics

Example producer command:

```bash
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar produce \
  --output-dir runs \
  --run-id rg-00-run-001 \
  --count 10000 \
  --payload-bytes 512 \
  --interval-ms 1
```

The confirmed-write workload uses:

- `acks=all`;
- `enable.idempotence=true`; and
- `retries=Integer.MAX_VALUE`.

Each record has a unique key and a SHA-256 payload hash. The recorder writes a durable send-intent batch before sending it. A successful producer callback is recorded as `ACK_CONFIRMED`, with topic, partition, offset, timestamp, and payload hash. Producer errors are recorded as `OUTCOME_UNKNOWN`. An unknown outcome must not be treated as a confirmed rejection or a confirmed write.

The actual throughput depends on host resources, broker load, payload size, and acknowledgement latency.

## 6. RG-00: active partition-leader failure

RG-00 uses one partition, replication factor 3, and `min.insync.replicas=2`. The injector discovers the current partition leader, records the failure start, kills that broker container, waits for a replacement leader, restarts the failed broker, and waits for ISR to return to three replicas.

Use a new topic and run ID for each experiment.

Start the producer in the background, then run the failure injector:

```bash
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar produce \
  --output-dir runs \
  --run-id rg-00-run-001 \
  --count 10000 \
  --payload-bytes 512 \
  --interval-ms 1 \
  > rg-00-run-001-producer.log 2>&1 &
producer_pid=$!

bash scripts/rg-00-leader-failure.sh rg-00-run-001 rg-00-run-001
wait "$producer_pid"
```

The injector has safety checks for the run manifest, topic, partition count, replica set, ISR, and broker mapping. It attempts to restart the failed broker if the script exits while the broker is stopped. Do not stop the other brokers during RG-00.

Verify after the producer has finished:

```bash
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar verify \
  --output-dir runs \
  --run-id rg-00-run-001 \
  --report reports/rg-00-run-001-verification.json \
  --timeout-ms 60000
```

Keep the manifest, ledger, producer log, verifier report, Kafka configuration, and relevant container logs with the experiment record.

## 6.1 RG-01: sustained load during follower recovery

RG-01 uses the current three-broker profile. It stops one follower while a bounded producer workload continues, restarts the follower, waits for ISR restoration, and verifies the full confirmed-write ledger.

Use a new topic and run ID. Create the topic and run as shown in Sections 4 and 5. Use a producer count and interval that keep the workload active during the fault and recovery window.

```bash
docker compose up -d --wait --wait-timeout 240
mvn --batch-mode --no-transfer-progress -f ground-truth/pom.xml clean verify

docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --create --topic rg01-run-001 --partitions 1 --replication-factor 3 \
  --config min.insync.replicas=2 --config cleanup.policy=delete \
  --config retention.ms=86400000

java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
  --output-dir runs --run-id rg01-run-001 --topic rg01-run-001 \
  --bootstrap-servers localhost:29092 --description "RG-01 sustained load during follower recovery"

bash scripts/rg-01-sustained-load.sh rg01-run-001 rg01-run-001
```

The runner requires all three replicas to be in the ISR before the test. It selects a follower, waits for at least 100 confirmed writes, stops that follower, checks that the leader remains available and the ISR shrinks to two, then restarts the follower while the workload continues. It verifies confirmed writes after the producer completes.

Configuration is controlled by environment variables:

| Variable | Default | Purpose |
|---|---:|---|
| `RG01_RECORD_COUNT` | 100000 | Total bounded workload |
| `RG01_PAYLOAD_BYTES` | 256 | Payload size |
| `RG01_INTERVAL_MS` | 1 | Delay between sends |
| `RG01_FAULT_HOLD_SECONDS` | 10 | Minimum follower outage |
| `RG01_TIMEOUT_SECONDS` | 180 | Recovery and startup timeout |

The runner is an initial implementation. It does not establish a host-specific high-load level or a measured baseline by itself. Record host capacity, baseline throughput, latency percentiles, CPU, memory, disk, and network data before making a performance claim. Do not mark RG-01 complete until at least three clean repetitions pass and the measurements are preserved.

## 6.2 RG-06: producer acknowledgement uncertainty

RG-06 tests a real request/response uncertainty case. The test client connects through a dedicated Kafka `FAULT` listener. Kafka advertises a separate proxy endpoint for each broker. Toxiproxy delays only downstream traffic (`broker -> producer`) on the proxy for the current partition leader. The request path (`producer -> broker`) remains available.

The runner first writes one confirmed warm-up record. This opens the leader connection and records a known acknowledgement. It then installs a downstream latency toxic, sends one new record with `acks=all`, `retries=0`, and `enable.idempotence=false`, and waits for the producer request timeout. The Lab records the producer result as `OUTCOME_UNKNOWN`. It attempts to remove the named toxic in a `finally` path, including when the create request fails or its response is lost.

The independent verifier then reads the topic. The expected result is:

- one confirmed warm-up write preserved;
- one unknown producer outcome found in readback;
- zero missing confirmed writes; and
- verifier status `INCONCLUSIVE`.

The `INCONCLUSIVE` status is the correct result. The producer did not receive the acknowledgement, even though the record is present. Do not convert this outcome to `PASS` or to a data-loss claim.

Run it with a unique topic and run ID:

```bash
docker compose up -d --wait --wait-timeout 240
mvn --batch-mode --no-transfer-progress -f ground-truth/pom.xml clean verify
bash scripts/rg-06-ack-uncertainty.sh rg06-run-001 rg06-topic-001 /tmp/rg06-output
```

The script writes the manifest and ledger under `<output-root>/runs/<run-id>/`. It writes the verification report and evidence bundle under `<output-root>/reports/`. Keep all run output for review. Do not reuse the topic or run ID.

## 6.3 RG-08: short outage between sparse observations

RG-08 checks an observation gap. The Lab starts a sustained producer workload. It selects a follower that is not the partition leader or active KRaft controller. It stops that follower for a short period, then restarts it. A Lab monitor samples the ISR every 100 ms. The sparse endpoint state is recorded before and after the outage with a 30-second interval.

The required evidence is:

- sparse before and after states are equal;
- the high-frequency monitor observes ISR changing from three replicas to two and back to three;
- the producer completes 15,000 confirmed writes;
- the independent verifier preserves all confirmed writes; and
- missing writes, payload mismatches, location mismatches, duplicates, unresolved outcomes, and contradictions are zero.

Run the experiment with a unique topic and run ID. The default CI profile uses a 5 ms producer interval, 750 ms minimum outage hold, and 100 ms monitor interval:

```bash
RG08_RECORD_COUNT=15000 \
RG08_INTERVAL_MS=5 \
RG08_OBSERVATION_INTERVAL_MS=60000 \
RG08_MONITOR_INTERVAL_MS=100 \
RG08_OUTAGE_HOLD_MS=750 \
  bash scripts/rg-08-observation-gap.sh rg08-run-001 rg08-topic-001 /tmp/rg08-output
```

The runner records the fault timeline, high-frequency states, sparse states, producer ledger, independent readback, and verification report. It does not claim that RecoveryGuard observed the missing intermediate transition. The Lab-only workflow passed five clean repetitions in run [47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838). The retained artifact is `rg08-evidence-47519668838-1`. Each repetition preserved 15,000 of 15,000 confirmed writes with zero record mismatches. Product integration passed all five RG-08 comparisons in [run 47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and [run 47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604).

### RG-02 — throttled reassignment and second broker failure

The Lab workflow [47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601) completed three isolated repetitions. Its retained artifact is `rg02-evidence` (artifact ID `16050209439`). The earlier main-branch workflow [47628225997](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47628225997) also completed three repetitions (artifact ID `15979252529`).

Each repetition used a declared throttle of 262,144 bytes/second, recorded active reassignment during the second broker failure, completed the target placement, and passed independent verification:

| Repetition | Failed broker | Confirmed writes preserved | Verifier |
|---|---:|---:|---|
| 1 | 105 | 32,000 / 32,000 | `PASS` |
| 2 | 101 | 32,000 / 32,000 | `PASS` |
| 3 | 104 | 32,000 / 32,000 | `PASS` |
| **Total** | — | **96,000 / 96,000** | **All pass** |

All six partitions matched the target replica placement and returned to three ISR members. Kafka verification cleared the temporary broker and topic throttles. The evidence artifact contains the run manifests, independent ledgers, failure events, reassignment timelines, final partition states, verifier reports, and SHA-256 manifests. All six brokers were healthy after recovery, and the workflow cleanup step succeeded.

These results close the P2 assertions. They do not measure per-replica byte lag or prove a separate below-ingress throttle-stall subtest.

## 6.4 RG-04: KRaft controller quorum loss

RG-04 uses the dedicated-controller profile in `docker-compose.rg02.yml`: three controller-only nodes and six broker-only nodes. Controller metadata logs use project-scoped named volumes so they survive a controller stop/start. Broker logs remain temporary. Each run has a unique Compose project, and cleanup removes its volumes. The runner checks process roles, the initial three-voter quorum, and all broker health before it stops two controllers. It does not use the three-node combined profile.

The producer runs across the fault. The runner records every producer outcome appended during the outage, even if the producer finishes before the hold ends. It keeps `OUTCOME_UNKNOWN` separate from `ACK_CONFIRMED`. If an outcome remains unknown, the verifier reports `INCONCLUSIVE`; it does not report a write loss. It also tests a metadata mutation through the remaining controller. That mutation must fail while the controller majority is down. The runner then restores both controllers, checks quorum and partition ISR recovery, and verifies the confirmed-write ledger.

Run three repetitions through the GitHub Actions workflow. For a local run, build the ground-truth module and use a unique run ID and topic:

```bash
mvn --batch-mode --no-transfer-progress -f ground-truth/pom.xml clean verify
mkdir -p runs
chmod 0777 runs

RG04_RECORD_COUNT=5000 \
RG04_PAYLOAD_BYTES=512 \
RG04_INTERVAL_MS=10 \
RG04_QUORUM_OUTAGE_SECONDS=12 \
  bash scripts/rg-04-controller-quorum-loss.sh \
    rg04-local-001 rg04-local-topic-001 runs/rg04-local
```

The runner creates the ground-truth manifest, an RG-04 scenario manifest, and the append-only ledger for the run. It retains the fault clock, controller status, broker topology snapshots, metadata-probe output, producer outcomes during the outage, verifier report, evidence bundle, and SHA-256 manifest. It attempts to restore all controllers before it removes the Compose project. If it cannot confirm quorum and broker health, it leaves the topology running and reports the cleanup warning.

**Acceptance status:** P7 implementation and workflow are present. Do not mark RG-04 accepted until three isolated repetitions pass and their workflow run and artifact links are added to the scenario specification.

## 7. Record verifier results

The verifier reads the topic from the beginning using manual partition assignment. It does not join a consumer group or commit offsets. It compares confirmed writes by record ID, payload hash, partition, and offset. It also reports unknown outcomes, duplicates, and records that are not in the ledger.

| Status | Meaning |
|---|---|
| `PASS` | Every confirmed write was found once at its recorded location with its expected payload hash |
| `INTEGRITY_FAILURE` | A confirmed write is missing, changed, duplicated, or has an inconsistent location or producer outcome |
| `INCONCLUSIVE` | At least one producer outcome remains unknown or unresolved |
| `INCOMPLETE` | The scan did not reach all captured end offsets, or the run has no confirmed writes |

A `PASS` applies to the topic scan and run configuration. It does not prove KRaft quorum health, replica placement, reassignment completion, or application-level correctness.

## 8. Ledger integrity

The event ledger uses a SHA-256 hash chain. It detects edits to existing events, reordering, and removal of an event from the middle of the chain.

A hash chain alone cannot detect removal of a complete final suffix unless the expected terminal hash or event count is stored independently. It cannot prevent an actor who can rewrite the complete ledger and recompute the chain. An incomplete final line is rejected.

The recorder synchronizes evidence files and their containing directory before it reports successful creation. The filesystem must support directory synchronization.

## 9. Lab and product boundary

- Lab owns failure injection and independent ground truth.
- Product owns Observer behaviour, evidence contracts, and verdict implementation.
- Lab must not import product implementation classes.
- Product must not import or depend on Lab code, images, packages, or build outputs.
- Any shared contract must be versioned, approved, and pinned.
- Lab results must be generated independently of product verdicts.

## 10. CI

The Lab workflows build and test the ground-truth module. They run the Kafka smoke test, three RG-00 repetitions, three RG-01 repetitions, five RG-06 acknowledgement-uncertainty repetitions, and five RG-08 observation-gap repetitions. Each run uses unique topics and run IDs. CI results validate only the test paths that each workflow executes.

## 11. Experiment records

For each experiment, retain:

- unique run ID and scenario ID;
- Kafka image and broker version;
- Compose configuration and cluster topology;
- topic configuration and partition layout;
- producer settings and workload size;
- failure target, action, and operator timestamps;
- product Observer version and configuration, when used;
- ground-truth ledger and verifier report;
- Kafka and container logs;
- run status, deviations, and interpretation.

Do not compare runs when their relevant configuration differs without recording that difference.

## 12. Lab documentation

- [Lab architecture](docs/architecture.md)
- [Lab operations guide](docs/operations.md)
- [Experiment record template](docs/experiment-record-template.md)
- [Stage 3.6 scenario specification](docs/stage-3.6-scenario-specification.md)

The scenario specification records the experiment catalogue, evidence gaps, execution order, acceptance criteria, and current validated RG-00, RG-01, RG-06, and RG-08 Lab results.

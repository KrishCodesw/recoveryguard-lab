# RecoveryGuard Lab

**Independent Kafka recovery test and experiment environment**  
**Last reviewed:** 2026-12-16

RecoveryGuard Lab is the controlled engineering environment used to test Kafka recovery behaviour and to validate RecoveryGuard evidence against an independent source of truth.

The Lab contains the Kafka cluster definition, test workloads, failure-injection procedures, ground-truth recorder, and record verifier. It is not part of the RecoveryGuard product runtime — the Product never imports Lab code, and the Lab never uses Product verdicts as ground truth.

## What is the Lab?

RecoveryGuard Lab provides a repeatable, isolated Kafka environment for running controlled failure experiments. It starts Kafka clusters using Docker Compose, drives producer workloads through an independent ground-truth recorder, injects controlled failures (broker outages, controller quorum loss, network faults, reassignment throttles), and verifies records after recovery using an external acknowledgement ledger.

Each experiment produces:

- A **run manifest** with topology, Kafka version, configuration, workload, fault, timing, and software revisions
- An **append-only acknowledgement ledger** (SHA-256 hash chain) recording every send intent and producer outcome
- A **record verifier report** comparing Kafka records against the external ledger after recovery
- An **evidence bundle** with logs, topology snapshots, and verification output

The Lab is designed so that every claim is backed by independent evidence. Unknown producer outcomes remain unknown — they are never converted into acknowledgements or rejections.

## Evidence flow

```
Docker Compose Kafka 4.4.0 KRaft
             |
             | Ground-truth producer workload
             v
Durable acknowledgement ledger (SHA-256 hash chain)
             ^
             |
Controlled failure injection (broker, controller, proxy, reassignment)
             |
             v
Record verifier (manual partition assignment, no consumer group, no offset commit)
             |
             | Independent verdict
             v
PASS / INTEGRITY_FAILURE / INCONCLUSIVE / INCOMPLETE
             |
             v
Product integration comparison
```

## Lab responsibilities

- Provide a repeatable Kafka test topology
- Apply controlled failures through explicit operator scripts
- Record experiment configuration and operator failure events
- Generate unique test records with an independent acknowledgement ledger
- Verify confirmed writes after recovery
- Preserve experiment reports and logs outside the product repository
- Provide independent results for product integration tests

## Test cluster

The Compose file starts three Apache Kafka 4.4.0 nodes. Each node has both broker and controller roles. The three nodes form a KRaft controller quorum.

| Setting | Value |
|---|---|
| Kafka image | `apache/kafka:4.4.0` |
| Nodes | 3 |
| Process roles | `broker,controller` on all 3 nodes |
| Controller quorum | 3 voters |
| Default replication factor | 3 |
| Minimum in-sync replicas | 2 |
| Listener security | PLAINTEXT for local testing |
| Broker log storage | Temporary filesystem |
| Fault proxy | Toxiproxy 2.12.0; isolated client path |

This topology is for local development and controlled experiments. It is **not** a production deployment template. Plaintext listeners must not be exposed to untrusted networks or used with production data. The default profile publishes Kafka host ports 29092, 39092, and 49092, plus Toxiproxy fault ports 8666, 8667, and 8668, without an explicit loopback host binding. Do not run this profile on a host or network that untrusted users can reach. The Toxiproxy control API port 8474 is loopback-bound. The dedicated-controller profile uses loopback-bound Kafka host ports.

### Host endpoints

| Node | Host endpoint |
|---|---|
| kafka-1 | `localhost:29092` |
| kafka-2 | `localhost:39092` |
| kafka-3 | `localhost:49092` |

Inside the Compose network, use `kafka-1:19092`, `kafka-2:19092`, and `kafka-3:19092`.

The isolated RG-06 fault listener uses host endpoints `localhost:8666`, `localhost:8667`, and `localhost:8668`. Toxiproxy's control API uses `localhost:8474`. Normal Product Observer traffic must continue to use the standard Kafka endpoints, not the fault listener.

### Start and check

Run from the repository root:

```bash
docker compose up -d --wait --wait-timeout 240
bash scripts/smoke-test.sh
```

The smoke test checks three replicas and three ISR members for each test partition. It then produces and reads a test record.

### Stop and reset

```bash
docker compose down --volumes --remove-orphans
```

Broker data uses a temporary filesystem. It disappears when the container stops (not just when removed) and is removed when the container is removed. A new cluster after container removal starts with clean broker data. Do not restart brokers expecting logs to remain.

## Ground-truth recorder

The `ground-truth/` Maven module is independent of the Product implementation. It provides:

- A Kafka producer for controlled workloads
- Unique record identities and payload hashes
- A durable send-intent and acknowledgement ledger
- Operator-recorded failure events
- A record verifier that compares Kafka records with the external ledger

The recorder must not import RecoveryGuard Product classes or use a Product verdict as its ground-truth result.

### Requirements

- JDK 17
- Maven 3.9 or later
- Docker Engine with Docker Compose
- Running Lab Kafka cluster
- A new, non-compacted topic for each experiment run
- Retention long enough to complete the experiment and verification
- Bash, `jq`, and GNU `timeout` for the failure-injection scripts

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

## Workload and acknowledgement semantics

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

- `acks=all`
- `enable.idempotence=true`
- `retries=Integer.MAX_VALUE`

Each record has a unique key and a SHA-256 payload hash. The recorder writes a durable send-intent batch before sending it. A successful producer callback is recorded as `ACK_CONFIRMED`, with topic, partition, offset, timestamp, and payload hash. Producer errors are recorded as `OUTCOME_UNKNOWN`. An unknown outcome must not be treated as a confirmed rejection or a confirmed write.

## Scenario guide (RG-00 through RG-09)

Each scenario below states its objective, topology, preconditions, expected evidence, and acceptance status.

### RG-00 — Active partition-leader failure

**Objective:** Kill the active partition leader; observe replacement leader and full ISR recovery; verify all confirmed writes.

**Topology:** 3-node combined KRaft, RF=3, min ISR=2.

**Procedure:**
1. Create a topic and run with a unique topic and run ID.
2. Start the producer in the background.
3. Run the failure injector — it discovers the current partition leader, records the failure start, kills that broker container, waits for a replacement leader, restarts the failed broker, and waits for ISR to return to three replicas.
4. Verify after the producer finishes.

```bash
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar produce \
  --output-dir runs --run-id rg-00-run-001 --topic rg-00-run-001 \
  --bootstrap-servers localhost:29092 --count 10000 --payload-bytes 512 --interval-ms 1 \
  > rg-00-run-001-producer.log 2>&1 &
producer_pid=$!

bash scripts/rg-00-leader-failure.sh rg-00-run-001 rg-00-run-001
wait "$producer_pid"

java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar verify \
  --output-dir runs --run-id rg-00-run-001 \
  --report reports/rg-00-run-001-verification.json --timeout-ms 60000
```

**Status:** Accepted — 3 repetitions; 30,000/30,000 confirmed writes preserved.

### RG-01 — Sustained load during follower recovery

**Objective:** Stop a non-leader follower while confirmed writes continue; restart it; measure ISR restoration and record integrity.

**Topology:** 3-node combined KRaft, RF=3, min ISR=2.

**Configuration (environment variables):**

| Variable | Default | Purpose |
|---|---|---|
| `RG01_RECORD_COUNT` | 100000 | Total bounded workload |
| `RG01_PAYLOAD_BYTES` | 256 | Payload size |
| `RG01_INTERVAL_MS` | 1 | Delay between sends |
| `RG01_FAULT_HOLD_SECONDS` | 10 | Minimum follower outage |
| `RG01_TIMEOUT_SECONDS` | 180 | Recovery and startup timeout |

**Status:** Accepted — 3 repetitions; 30,000/30,000 confirmed writes preserved. The runner is an initial implementation; it does not establish host-specific high-load measurements. Three clean repetitions and preserved measurements are required for full acceptance.

### RG-02 — Throttled reassignment + second broker failure

**Objective:** Start reassignment with a declared throttle; inject a second broker failure during reassignment; observe progress, ISR, and final placement.

**Topology:** 3 dedicated controllers + 6 broker-only nodes (`docker-compose.rg02.yml`).

**Status:** Accepted — 3 repetitions; 96,000/96,000 confirmed writes preserved. Declared throttle: 262,144 bytes/second. All six partitions matched target replica placement and returned to three ISR members.

### RG-03 — Log-directory failure and storage replacement

**Status:** BLOCKED — requires separate metadata and broker-data storage plus a controlled real disk or volume failure test. This infrastructure is not available in the current Lab.

### RG-04 — KRaft controller quorum loss

**Objective:** Gracefully stop two controller-only nodes while all six brokers remain healthy. Prove metadata writes fail without a majority. Restore controller 2 first. Prove a metadata write succeeds with controllers 1 and 2. Then restore controller 3.

**Topology:** 3 controller-only nodes + 6 broker-only nodes (`docker-compose.rg02.yml`).

**Status:** ACCEPTED — three isolated repetitions passed. The workflow verified all three evidence bundles and retained run manifests, ledgers, reports, and logs. [CI run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526); artifact `rg04-evidence-49649246526-1` (ID `16933112068`).

### RG-05 — ELR-aware recovery

**Objective:** Isolate one follower, then the intended ELR candidate, then the final ISR member. Prove ISR=0 and leader=-1. Restore only the observed ELR candidate and prove that Kafka elects it. Restore all replicas and verify every confirmed write.

**Topology:** 3 controller-only nodes + 6 broker-only nodes (`docker-compose.rg02.yml`); network isolation only.

**Status:** ACCEPTED — three isolated repetitions passed. The workflow verified ELR candidate eligibility, election after ISR reached zero, replica recovery to ISR=3, and independent ledger verification. [CI run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386); artifact `rg05-elr-recovery-evidence` (ID `16933106146`).

### RG-06 — Producer acknowledgement uncertainty

**Objective:** Test a real request/response uncertainty case where the producer does not receive an acknowledgement.

**Topology:** 3-node combined KRaft with dedicated FAULT listener through Toxiproxy.

**Expected result:** One confirmed warm-up write preserved; one unknown producer outcome found in readback; zero missing confirmed writes; verifier status `INCONCLUSIVE`.

**Status:** Accepted — 5 repetitions; unknown outcome retained in each run.

### RG-07 — Rack or availability-zone loss

**Status:** BLOCKED — requires independent physical or cloud failure domains. Local rack labels are not an availability-zone test.

### RG-08 — Observation gaps

**Objective:** Create short-lived transitions between sparse polls and compare the actual fault timeline with the observed timeline.

**Topology:** 3-node combined KRaft.

**Default CI profile:** 5 ms producer interval, 750 ms minimum outage hold, 100 ms monitor interval.

**Status:** Accepted — 5 repetitions; 75,000/75,000 confirmed writes preserved; ISR 3→2→3 observed inside the sparse observation gap.

### RG-09 — Transaction coordinator recovery

**Status:** BLOCKED — requires transactional workloads, coordinator failure injection, and independent `read_committed` verification.

## Repository structure

| Path | Responsibility |
|---|---|
| `docker-compose.yml` | Three-broker KRaft cluster and isolated FAULT listener |
| `docker-compose.rg02.yml` | Six-broker reassignment profile (3 controllers + 6 brokers) |
| `config/toxiproxy.json` | Per-broker Toxiproxy routes for RG-06 response-delay tests |
| `ground-truth/` | Producer, durable event ledger, failure recorder, and record verifier |
| `scripts/smoke-test.sh` | Basic cluster and replication smoke test |
| `scripts/rg-00-leader-failure.sh` | RG-00 active leader failure injection |
| `scripts/rg-01-sustained-load.sh` | RG-01 sustained writes during follower outage |
| `scripts/rg-06-ack-uncertainty.sh` | RG-06 producer acknowledgement uncertainty |
| `scripts/rg-08-observation-gap.sh` | RG-08 short outage between sparse observations |
| `scripts/rg-04-controller-quorum-loss.sh` | RG-04 dedicated-controller quorum-loss injection |
| `scripts/rg-05-elr-aware-recovery.sh` | RG-05 ELR-aware recovery runner |
| `docs/stage-3.6-scenario-specification.md` | Scenario catalogue, evidence requirements, and experiment plan |
| `docs/rg-05-feasibility.md` | RG-05 ELR feasibility decision and required evidence |
| `docs/architecture.md` | Lab architecture and Product boundary |
| `docs/operations.md` | Local operations |
| `docs/experiment-record-template.md` | Experiment record format |
| `.github/workflows/` | Lab build and scenario CI |

Run outputs belong in local `runs/` and `reports/` directories. Do not commit broker data, generated records, credentials, or run output.

## Lab ↔ Product boundary

- **Lab owns** workload generation, failure injection, the independent acknowledgement ledger, readback, and ground-truth verification.
- **Product owns** Observer behaviour, evidence contracts, and verdict implementation.
- Lab must **not** import Product implementation classes.
- Product must **not** import or depend on Lab code, images, packages, or build outputs.
- Any shared contract must be versioned, approved, and pinned.
- Lab results must be generated independently of Product verdicts.

## CI workflows

| Workflow | What it runs |
|---|---|
| `lab-smoke.yml` | Cluster smoke, record verification, five RG-06 repetitions |
| `rg00-experiment.yml` | Three isolated RG-00 leader-failure repetitions |
| `rg01-experiment.yml` | Three isolated RG-01 follower-recovery repetitions |
| `rg02-reassignment.yml` | Three isolated RG-02 throttled reassignment repetitions |
| `rg04-controller-quorum-loss.yml` | Three isolated RG-04 controller-quorum-loss repetitions |
| `rg05-preflight.yml` | Live Kafka 4.4.0 ELR feature-level and partition-state preflight |
| `rg05-elr-recovery.yml` | Three isolated RG-05 ELR-aware recovery repetitions |
| `rg08-observation-gap.yml` | Five isolated RG-08 observation-gap repetitions |

## Experiment records

For each experiment, retain:

- Unique run ID and scenario ID
- Kafka image and broker version
- Compose configuration and cluster topology
- Topic configuration and partition layout
- Producer settings and workload size
- Failure target, action, and operator timestamps
- Product Observer version and configuration, when used
- Ground-truth ledger and verifier report
- Kafka and container logs
- Run status, deviations, and interpretation

Do not compare runs when their relevant configuration differs without recording that difference.

## Documentation

- [Lab architecture](docs/architecture.md)
- [Lab operations guide](docs/operations.md)
- [Experiment record template](docs/experiment-record-template.md)
- [Stage 3.6 scenario specification](docs/stage-3.6-scenario-specification.md)
- [RG-05 feasibility review](docs/rg-05-feasibility.md)

## Related repository

[RecoveryGuard Product](https://github.com/KrishCodesw/recoveryguard) contains the read-only Kafka metadata observer, SQLite evidence store, verdict engine, and version 5 JSON report CLI. It is not a Lab runtime dependency.

## License

[Apache License 2.0](LICENSE)

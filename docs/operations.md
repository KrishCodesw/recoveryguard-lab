# Lab Operations Guide

This guide defines the operator workflow for the local RecoveryGuard Lab.

## 1. Prerequisites

- Docker Engine
- Docker Compose v2
- JDK 17
- Maven 3.9 or later
- Bash
- `jq`
- GNU `timeout` for the RG-00 and RG-01 failure scripts

The failure-injection scripts use Bash and GNU command-line tools. Confirm that these tools are available in the shell before running a scenario.

## 2. Start the cluster

From the repository root:

```bash
docker compose up -d --wait --wait-timeout 240
docker compose ps
```

The cluster uses these host endpoints:

- `localhost:29092`
- `localhost:39092`
- `localhost:49092`

Inside the Compose network, use the service endpoints on port `19092`.

For RG-06 only, use the isolated fault listener endpoints `localhost:8666`, `localhost:8667`, and `localhost:8668`. Toxiproxy's control API is `http://localhost:8474`. Do not use these fault endpoints for normal Product Observer capture.

## 3. Run the smoke test

```bash
bash scripts/smoke-test.sh
```

The smoke test checks broker availability, replication factor, ISR membership, and a basic produce/read operation. It is a cluster readiness check, not a recovery correctness test.

## 4. Build the ground-truth tool

```bash
mvn --batch-mode --no-transfer-progress -f ground-truth/pom.xml clean verify
```

The executable JAR is written to:

```text
ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar
```

## 5. Prepare a run

Use a new topic and unique run ID for every experiment. Set topic retention to a value that exceeds the expected run and verification duration. Do not use a compacted topic for the current record verifier workflow.

Create the topic using the scenario-specific partition count and replication settings. The recorder does not create or alter topics.

Create the run manifest before starting the producer:

```bash
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
  --output-dir runs \
  --run-id <run-id> \
  --topic <topic-name> \
  --bootstrap-servers localhost:29092 \
  --description "<scenario description>"
```

Use a unique run ID with letters, numbers, dots, underscores, or hyphens.

## 6. Produce the workload

```bash
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar produce \
  --output-dir runs \
  --run-id <run-id> \
  --count <record-count> \
  --payload-bytes <payload-size>
```

Record the exact producer command and retain its output. If a producer process runs in the background, wait for it to finish before verification.

## 7. Failure injection and recovery

Follow the scenario-specific procedure. Record failure start before the fault action and record failure end after the component has returned or the scenario has reached its defined terminal state.

Do not inject an unreviewed failure into a shared or production Kafka cluster. The scripts are designed for the local disposable Compose environment.

For RG-00, use:

```bash
bash scripts/rg-00-leader-failure.sh <run-id> <topic-name>
```

The script checks the run manifest, topic replica set, and ISR before it stops the active partition leader. When `RG00_PRODUCER_PID` is set, it also waits for at least 100 durable `ACK_CONFIRMED` ledger events while the producer is active. It records the leader, replica set, ISR, and pre-fault confirmed-write count. It attempts to restart the broker if it exits while the broker is stopped.


For RG-01, create a new one-partition topic with replication factor 3 and `min.insync.replicas=2`. Then create a new ground-truth run. Start the bounded sustained workload and follower fault runner:

```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092 \
  --create --topic <topic-name> \
  --partitions 1 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config cleanup.policy=delete \
  --config retention.ms=3600000

java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar create \
  --output-dir runs --run-id <run-id> --topic <topic-name> \
  --bootstrap-servers localhost:29092 \
  --description "RG-01 sustained workload during follower recovery"

RG01_RECORD_COUNT=10000 RG01_INTERVAL_MS=5 RG01_FAULT_HOLD_SECONDS=10 \
  bash scripts/rg-01-sustained-load.sh <run-id> <topic-name> runs
```

The runner reads the active KRaft controller ID through the Kafka Admin API. It selects a replica that is neither the partition leader nor the active controller. It waits for at least 100 durable confirmed writes before it stops the follower. It requires the original partition leader to remain active and the ISR to fall from three members to two. It restarts the follower while writes continue. It then requires ISR=3 and verifies every confirmed write.

The default workload is 100,000 records. The CI profile uses 10,000 records. Change the workload rate only after a baseline measurement on the target host. A local Compose test is not proof of production-scale throughput.
### RG-04 Product validation mode

RG-04 normally restores the dedicated-controller topology and removes its containers and volumes after the run. Product integration can require the same Kafka cluster after the Lab has created and verified its evidence.

Set `RG04_KEEP_TOPOLOGY=1` to preserve the topology after a successful RG-04 run. The runner still restores all controllers and checks broker health first. It preserves the topology only when the scenario exits with status 0 and those health checks pass. A failed scenario does not use this option to keep the topology.

Use a fixed Compose project name so Product validation and cleanup can address the same cluster:

```bash
RG04_COMPOSE_PROJECT=recoveryguard-p13-rg04 \
RG04_KEEP_TOPOLOGY=1 \
  bash scripts/rg-04-controller-quorum-loss.sh <run-id> <topic-name> runs
```

After a successful run, check for:

```text
runs/<run-id>/topology-preserved-for-product-validation.txt
```

The marker records the Compose project, Kafka version, cluster ID, and host bootstrap endpoints. Product can connect through `localhost:29101` to `localhost:29106`. It must validate the Lab evidence against this same cluster. Do not start a second Kafka topology for that validation.

After Product validation and evidence collection, remove the preserved topology:

```bash
docker compose --project-name recoveryguard-p13-rg04 \
  -f docker-compose.rg02.yml down --volumes --remove-orphans
```

Do not leave a preserved topology running after the integration job.

## 8. Run RG-06 acknowledgement uncertainty

Build the ground-truth JAR, start the Lab cluster, and run the isolated fault scenario:

```bash
docker compose up -d --wait --wait-timeout 240
mvn --batch-mode --no-transfer-progress -f ground-truth/pom.xml clean verify
bash scripts/rg-06-ack-uncertainty.sh <run-id> <unique-topic> runs/<run-id>
```

RG-06 uses a separate Kafka listener that routes client connections through Toxiproxy. It delays broker-to-producer responses on the current partition leader. It does not delay the producer request path.

The runner uses one confirmed warm-up record, then sends one record with `acks=all`, `retries=0`, and idempotence disabled. It records the send intent before the send. The expected producer result is `OUTCOME_UNKNOWN`.

The producer records the selected proxy configuration before fault injection. The append-only ledger records `RG06_FAULT_START`, `RG06_FAULT_ACTIVATED`, and `RG06_FAULT_END`. These events include the target broker, proxy and toxic names, full proxy configuration, downstream stream, latency, jitter, toxicity, and fault start/end timestamps. The runner attempts toxic removal even if the toxic-creation request fails or its response is lost. A run is not clean if the ledger cannot confirm toxic removal.

The independent verifier must find the warm-up record and the unknown record. It must report one confirmed write preserved, one unknown outcome found, zero missing confirmed writes, and status `INCONCLUSIVE`.

Do not interpret `INCONCLUSIVE` as data loss or as a pass. Preserve the manifest, event ledger, verification report, and evidence bundle.

## 9. Verify records

Run verification after the producer has completed and the scenario has reached the required state:

```bash
java -jar ground-truth/target/ground-truth-0.1.0-SNAPSHOT.jar verify \
  --output-dir runs \
  --run-id <run-id> \
  --report reports/<run-id>-verification.json \
  --timeout-ms 60000
```

Review the full JSON report. Do not interpret `INCONCLUSIVE` or `INCOMPLETE` as a pass or as proven data loss.

## 10. Preserve the run

Retain the run manifest, event ledger, producer output, verifier report, Compose configuration, Kafka logs, and any product Observer report. Keep generated run data outside Git.

## 11. Stop and reset

```bash
docker compose down
```

The broker log directories use a temporary filesystem. Container removal deletes broker data. Confirm that all required experiment evidence is saved before removing containers.

## 12. Operational safety

- Use this environment only for controlled tests.
- Do not connect production data.
- Do not expose plaintext listeners to untrusted networks.
- Do not run fault scripts against a cluster other than the intended Lab.
- Use a new topic and run ID for each experiment.
- Preserve failed and inconclusive runs. Do not overwrite them with a later successful run.

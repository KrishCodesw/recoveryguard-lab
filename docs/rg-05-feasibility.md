# RG-05 ELR feasibility spike

**Decision: BLOCKED — runtime proof is still required.**  
**Review time-box:** 60 minutes of repository and Kafka 4.4.0 API review. No Kafka container was started and no fault sequence was executed in this GitHub-only documentation pass.  
**Scope:** Documentation only. No Compose, broker configuration, workload, script, Product, or verdict changes.

## 1. Decision summary

The published Kafka 4.4.0 contract supports the required observation path:

- ELR is enabled by default on newly formatted clusters from Kafka 4.1 onward.
- The finalized feature is named `eligible.leader.replicas.version`; feature level 1 is the ELR-enabled level.
- `kafka-features.sh describe` reports supported and finalized feature levels.
- Kafka 4.4.0 `TopicPartitionInfo` exposes `elr()` and `lastKnownElr()`.
- The Kafka topic describe output/API can expose the partition ELR fields.

This proves Kafka 4.4.0 has the required feature and API surface. It does **not** prove that the Lab's running Compose cluster has finalized ELR level 1, that the running broker image returns both partition fields, or that the proposed failure sequence creates and elects an ELR candidate.

**RG-05 is therefore BLOCKED, not FEASIBLE.** The remaining blockers are (1) a real run against the pinned `apache/kafka:4.4.0` image, with retained feature-level and partition-state output, and (2) broker storage that survives the required broker stop/start sequence. **Owner: Krish Jain (Lab milestone owner)** will collect the live preflight and recovery evidence before this milestone can be accepted. Do not mark RG-05 complete from API documentation alone.

## 2. Repository preflight findings

The following are direct observations from the current Lab configuration files on the base commit:

| Item | Observed configuration |
|---|---|
| Kafka image | `apache/kafka:4.4.0` |
| Standard profile | Three combined broker/controller nodes |
| Advanced profile | Three controller-only nodes and six broker-only nodes |
| Advanced profile topic defaults | RF=3 and min ISR=2 |
| Advanced profile unclean election | `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE=false` |
| ELR feature override | No explicit `eligible.leader.replicas.version` override in either Compose file |
| Partition ELR observation | Not yet run against the Lab cluster |

Files inspected: `docker-compose.yml`, `docker-compose.rg02.yml`, `AGENTS.md`, `README.md`, and `docs/stage-3.6-scenario-specification.md`.

The three combined-node profile is not suitable for the full multi-failure test. Stopping two of its three nodes also removes the controller majority. Use the existing dedicated-controller/six-broker profile for any RG-05 recovery attempt. Keep all three controllers running.

The broker services in `docker-compose.rg02.yml` mount `/tmp/kraft-broker-logs` as container `tmpfs`. This storage does not survive a container stop. A stop/start of a broker therefore deletes that broker's partition log files. The three controller services use separate named volumes backed by host tmpfs; those controller volumes do not preserve broker data. This storage layout is a hard blocker for Candidate A and Candidate B as written.

The absence of an explicit ELR override is not proof of the finalized feature level. Kafka documents the default for newly formatted clusters, but the live cluster must still be queried.

## 3. Runtime preflight commands

These commands are the required first runtime check. Run from the Lab repository root. They are recorded here as commands to execute, **not as completed commands**. This preflight alone does not test broker restart or storage durability.

Start the dedicated-controller/six-broker profile:

```bash
docker compose -p rg05 -f docker-compose.rg02.yml up -d --wait --wait-timeout 240
```

Inspect the Kafka image and broker/controller health:

```bash
docker compose -p rg05 -f docker-compose.rg02.yml ps
docker compose -p rg05 -f docker-compose.rg02.yml exec -T rg02-broker-101 \
  /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server rg02-broker-101:19092
```

Inspect the finalized feature level through the broker endpoint:

```bash
docker compose -p rg05 -f docker-compose.rg02.yml exec -T rg02-broker-101 \
  /opt/kafka/bin/kafka-features.sh --bootstrap-server rg02-broker-101:19092 describe
```

The required output is a feature row for `eligible.leader.replicas.version` with `SupportedMaxVersion: 1` and `FinalizedVersionLevel: 1`. A supported maximum of 1 with finalized level 0 means the API is supported but ELR is not active. A missing feature row or command/API error is a failed preflight, not an empty or healthy result.

Create a disposable topic only after the feature query passes:

```bash
docker compose -p rg05 -f docker-compose.rg02.yml exec -T rg02-broker-101 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server rg02-broker-101:19092 \
  --create --topic rg05-preflight --partitions 1 --replication-factor 3 \
  --config min.insync.replicas=2 --config cleanup.policy=delete \
  --config retention.ms=3600000
```

Inspect the partition:

```bash
docker compose -p rg05 -f docker-compose.rg02.yml exec -T rg02-broker-101 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server rg02-broker-101:19092 \
  --describe --topic rg05-preflight
```

The output must include the partition's `Elr` and `LastKnownElr` fields. Empty values at baseline are valid observations; they do not prove that ELR is disabled. The feature-level query is the enablement check.

### Preflight command output record

| Command | Output observed in this spike |
|---|---|
| Compose startup and `ps` | NOT RUN |
| Broker API versions | NOT RUN |
| `kafka-features.sh describe` | NOT RUN |
| Topic creation | NOT RUN |
| Topic partition ELR fields | NOT RUN |

No sample output is presented as a Lab result. The only observed outputs in this spike are the configuration values in Section 2 and the API definitions in Section 6.

## 4. Failure sequences assessed

No failure sequence was executed in this spike. The following are candidate sequences for a later controlled run.

### Candidate A — retain a caught-up out-of-ISR replica, then fail the ISR

**Status: INVALID with the current broker storage.** The sequence below stops and later restarts the candidate broker. Its `/tmp/kraft-broker-logs` tmpfs is lost when the container stops. The candidate will not retain the records that made it eligible. Do not run this sequence on the current Compose profile and interpret the result as ELR recovery.

Preconditions:

- Use the dedicated-controller/six-broker profile.
- Keep all three controllers healthy for the full sequence.
- Create one partition with RF=3 and topic `min.insync.replicas=2`.
- Confirm the three assigned replicas are in the ISR.
- Record leader, replica IDs, ISR, ELR, last-known ELR, and the high watermark.
- Use a unique topic and independent ground-truth run ID.

Proposed sequence:

1. Produce a bounded set of records with `acks=all` and idempotence enabled.
2. Stop producing. Wait until the partition's high watermark and the follower's log end offset show that the selected follower is caught up.
3. Isolate that follower without stopping its container. Use a controlled network fault that prevents broker communication but leaves the container and its tmpfs mounted. Observe it leave the ISR. Query and retain the partition's ELR and last-known ELR fields. Confirm the candidate's local log files remain present.
4. Do not change topic or cluster `min.insync.replicas`. Kafka documents that changing min ISR clears ELR state.
5. Stop the current leader and the remaining ISR replica. Keep all three dedicated controllers and the other broker-only nodes running.
6. Restore network access to the candidate broker. Do not stop or recreate its container. Observe whether Kafka elects it through the ELR path.
7. Record the leader, ISR, ELR, last-known ELR, and feature level after each transition.
8. Verify the complete confirmed-write ledger independently. Record any unknown producer outcomes as unknown.

This is a hypothesis to test, not a claimed deterministic sequence. A valid ELR result requires evidence that the candidate appeared in the ELR field before the election and that the recovered candidate became leader while no ISR member was available. A leader change without that evidence is not an ELR proof.

### Candidate B — continue writes while one follower is unavailable

**Status: INVALID with the current broker storage if the follower is stopped and restarted.** Use network isolation without stopping the container, or use a separate experimental Compose setup with persistent broker log volumes.

1. Start with RF=3 and min ISR=2.
2. Isolate one follower at the network layer. Keep its container running and confirm its log files remain present.
3. Continue a bounded `acks=all` workload while ISR has two members.
4. Observe whether the offline follower becomes ELR-eligible.
5. Stop the workload and preserve the ELR fields.
6. Isolate the remaining ISR members without stopping their containers. Restore network access to the candidate and inspect election state. If the experiment requires broker process/container restarts, use the separate persistent-storage setup described below.

This may fail to produce an ELR candidate because the offline follower may be behind the high watermark. If so, record the exact offsets and state. Do not label the result an ELR recovery.

### Required storage correction before any stop/start experiment

Choose one of these methods before attempting either candidate sequence:

- **Preferred for a restart test:** create a separate RG-05 Compose override/profile that mounts a distinct named volume or bind mount at each broker's `/tmp/kraft-broker-logs`. Verify that the broker's log directory is on that persistent mount. Keep the existing RG-02 profile unchanged. The experiment must use a unique Compose project and unique storage names, and its cleanup must not remove shared Lab data.
- **Alternative for a no-restart test:** use network isolation while the broker container remains running. Verify that the container remains running and that the candidate's log directory remains populated before restoring connectivity. This tests a network fault, not a process or host failure.

Before fault injection, record the candidate broker's container ID, mount information, and partition log-directory contents. After the fault and recovery, verify that the same broker storage still contains the expected log segments and that its log end offset is still at or beyond the recorded high watermark. If this check fails, discard the run as invalid. Do not count a restarted empty broker as an ELR-eligible candidate.

### Sequences explicitly rejected

- **Three-node combined profile with two broker failures:** it also loses the KRaft controller majority. It cannot isolate a broker/partition ELR recovery from controller-quorum loss.
- **Generic unclean leader election:** it is not ELR evidence and must not be used as a substitute.
- **Changing min ISR during the run:** Kafka documents that a topic min ISR change clears ELR state. Such a change invalidates the observation.

## 5. Reproducibility assessment

| Question | Current answer |
|---|---|
| Can Kafka 4.4.0 support ELR? | Yes, by published Kafka 4.4.0 documentation and API. |
| Can the feature level be inspected? | Yes, with `kafka-features.sh describe`. Live result not collected. |
| Can partition ELR and last-known ELR be observed? | Yes, with the Kafka 4.4.0 Admin API; live Lab result not collected. |
| Does the current Lab have a suitable topology? | The six-broker, dedicated-controller profile is suitable in principle, but its broker tmpfs storage is not suitable for stop/start recovery. |
| Do broker logs survive container stop/start in the current profile? | No. Broker logs use container tmpfs. |
| Has an ELR-eligible sequence been reproduced? | No. |
| Is deterministic recovery established? | No. |
| Decision | **BLOCKED** pending live preflight and repeated fault runs. |

A later experiment must first add and validate a separate persistent broker-storage setup, or select a network-only fault method that does not stop broker containers. It must complete one dry run. It must then complete at least three isolated repetitions with unique topics and run IDs. Preserve the feature output, partition-state snapshots, broker/controller topology, failure timeline, producer ledger, and independent readback report for every run. Failed and inconclusive runs must also be retained.

## 6. Kafka 4.4.0 references

1. [Kafka 4.4 — Eligible Leader Replicas](https://kafka.apache.org/44/operations/eligible-leader-replicas/) — ELR behavior, default on new clusters from 4.1, feature upgrade notes, and observation through topic description.
2. [Kafka 4.4 — TopicPartitionInfo Javadoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/common/TopicPartitionInfo.html) — `elr()` and `lastKnownElr()` methods.
3. [Kafka 4.4 — Admin Javadoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/admin/Admin.html) — Admin topic description API.
4. [KIP-966 — Eligible Leader Replicas](https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas) — metadata fields and ELR design.

## 7. Scope boundary

This spike changes no Lab runtime configuration and adds no scenario runner. It does not change Product code, Product evidence schemas, verdict rules, or scenario acceptance status. RG-05 remains open and blocked until the broker-storage blocker is addressed and live runtime evidence is collected.

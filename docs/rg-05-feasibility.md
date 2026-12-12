# RG-05 ELR feasibility spike

**Decision: FEASIBLE for controlled network-isolation testing; three-run recovery acceptance is pending.**  
**Review time-box:** 60 minutes of repository and Kafka 4.4.0 API review. Live Kafka preflight was executed in GitHub Actions; the fault sequence is now implemented and awaiting its first CI run.  
**Scope:** Live Kafka preflight, per-broker storage correction, ELR-aware network-fault runner, and three-repetition workflow. No Product or verdict changes.

## 1. Decision summary

The published Kafka 4.4.0 contract supports the required observation path:

- ELR is enabled by default on newly formatted clusters from Kafka 4.1 onward.
- The finalized feature is named `eligible.leader.replicas.version`; feature level 1 is the ELR-enabled level.
- `kafka-features.sh describe` reports supported and finalized feature levels.
- Kafka 4.4.0 `TopicPartitionInfo` exposes `elr()` and `lastKnownElr()`.
- The Kafka topic describe output/API can expose the partition ELR fields.

This proves Kafka 4.4.0 has the required feature and API surface. It does **not** prove that the Lab's running Compose cluster has finalized ELR level 1, that the running broker image returns both partition fields, or that the proposed failure sequence creates and elects an ELR candidate.

**RG-05 is therefore BLOCKED, not FEASIBLE.** The broker-storage configuration blocker has now been addressed in the P9 branch: each of the six broker services has its own project-scoped named volume at `/tmp/kraft-broker-logs`, separate from the controller volumes. The existing RG-02 CI workflow is triggered by this Compose change and exercises broker stop/start with independent record verification. This configuration is not considered validated until that workflow passes. Remaining blockers are (1) a real run against the pinned `apache/kafka:4.4.0` image with retained finalized-feature and partition-state output, (2) an observed ELR candidate under a controlled fault, and (3) a valid multi-failure recovery run with independent ledger verification. **Owner: Krish Jain (Lab milestone owner)** will collect the live preflight and recovery evidence before this milestone can be accepted. Do not mark RG-05 complete from API documentation alone.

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

The original broker `tmpfs` configuration did not survive container stop/start. The P9 branch replaces it with six distinct Compose-project-scoped named volumes, one per broker, mounted at `/tmp/kraft-broker-logs` and backed by tmpfs with UID/GID 1000. Unlike container `tmpfs`, the named volume remains mounted across a container stop/start. It is intentionally not host-reboot-durable and is deleted only by project-scoped `down --volumes`. The controller volumes remain separate. The first CI attempt exposed a volume ownership issue (`Permission denied`); the volume options now set UID/GID 1000. The rerun must prove the corrected mount works and preserve records across restart. Do not treat the storage correction as proven until that workflow passes. The volumes are removed only by explicit project cleanup with `down --volumes`.

The absence of an explicit ELR override is not proof of the finalized feature level. Kafka documents the default for newly formatted clusters, but the live cluster must still be queried.

## 3. Runtime preflight commands

The P9 branch adds [`.github/workflows/rg05-preflight.yml`](../.github/workflows/rg05-preflight.yml). Its live run [48964571348](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/48964571348) passed: finalized ELR feature level 1; partition `Elr` and `LastKnownElr` fields present; 100 confirmed writes, 100 preserved, zero missing, zero mismatches. The baseline `Elr` and `LastKnownElr` values were empty. Retained evidence is uploaded as `rg05-preflight-evidence` (artifact ID 16613051685). This is a baseline/preflight only, not an ELR election proof.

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

## 4. Implemented ELR-aware recovery runner\n\n[`scripts/rg-05-elr-aware-recovery.sh`](../scripts/rg-05-elr-aware-recovery.sh) implements a controlled network-isolation sequence. It creates a unique RF=3 topic with `min.insync.replicas=2`, writes a bounded `acks=all` workload, confirms all three replicas are in ISR, and selects a non-leader follower only after the producer completes. It disconnects that follower from the Compose data network without stopping its container, waits until it leaves ISR and is explicitly present in `Elr`, then disconnects both remaining ISR brokers. The three dedicated controllers remain running. It reconnects the candidate and requires its broker ID to become the partition leader before restoring the other replicas. The script records before/during/after partition state and controller quorum, failure start/end markers, network endpoint identity, run manifest, independent verifier report, evidence bundle, and SHA-256 checksums. Cleanup reconnects any isolated broker even after an error.\n\n[`.github/workflows/rg05-elr-recovery.yml`](../.github/workflows/rg05-elr-recovery.yml) runs three unique topics and run IDs sequentially on one isolated topology. A repetition fails closed if the candidate never appears in `Elr`, if the candidate does not become leader, if all replicas do not recover, or if the independent ledger verifier reports missing or mismatched records. The first three-run CI result is pending; no recovery outcome is claimed yet.\n\n## 5. Failure sequences assessed

No failure sequence was executed in this spike. The following are candidate sequences for a later controlled run.

### Candidate A — retain a caught-up out-of-ISR replica, then fail the ISR

**Status: NOT YET VALIDATED.** The P9 branch now mounts a distinct UID/GID-1000 tmpfs-backed named volume for each broker. First pass the broker stop/start persistence check in RG-02 CI and inspect the candidate's mount and log segments before/after restart. Until then, do not interpret a stop/start sequence as ELR recovery.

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
3. Isolate that follower without stopping its container. Use a controlled network fault that prevents broker communication while leaving the container and its named broker volume mounted. Observe it leave the ISR. Query and retain the partition's ELR and last-known ELR fields. Confirm the candidate's named-volume mount and local log files remain present.
4. Do not change topic or cluster `min.insync.replicas`. Kafka documents that changing min ISR clears ELR state.
5. Stop the current leader and the remaining ISR replica. Keep all three dedicated controllers and the other broker-only nodes running.
6. Restore network access to the candidate broker. Do not stop or recreate its container. Observe whether Kafka elects it through the ELR path.
7. Record the leader, ISR, ELR, last-known ELR, and feature level after each transition.
8. Verify the complete confirmed-write ledger independently. Record any unknown producer outcomes as unknown.

This is a hypothesis to test, not a claimed deterministic sequence. A valid ELR result requires evidence that the candidate appeared in the ELR field before the election and that the recovered candidate became leader while no ISR member was available. A leader change without that evidence is not an ELR proof.

### Candidate B — continue writes while one follower is unavailable

**Status: NOT YET VALIDATED.** The P9 branch adds per-broker tmpfs-backed named volumes; confirm stop/start persistence in CI before using this candidate. Network isolation without stopping the container remains an alternative, but it is a different fault model.

1. Start with RF=3 and min ISR=2.
2. Isolate one follower at the network layer. Keep its container running and confirm its log files remain present.
3. Continue a bounded `acks=all` workload while ISR has two members.
4. Observe whether the offline follower becomes ELR-eligible.
5. Stop the workload and preserve the ELR fields.
6. Isolate the remaining ISR members without stopping their containers. Restore network access to the candidate and inspect election state. If the experiment requires broker process/container restarts, use the separate persistent-storage setup described below.

This may fail to produce an ELR candidate because the offline follower may be behind the high watermark. If so, record the exact offsets and state. Do not label the result an ELR recovery.

### Required storage correction before any stop/start experiment

Choose one of these methods before attempting either candidate sequence:

- **Broker storage correction added in P9:** `docker-compose.rg02.yml` now mounts a distinct local named volume at each broker's `/tmp/kraft-broker-logs`. Verify with `docker inspect` that the expected volume is mounted and that the same broker log files/offsets remain after stop/start. Use a unique Compose project; `down --volumes` must only remove that project's volumes.
- **Alternative for a no-restart test:** use network isolation while the broker container remains running. Verify that the container remains running and that the candidate's log directory remains populated before restoring connectivity. This tests a network fault, not a process or host failure.

Before fault injection, record the candidate broker's container ID, mount information, and partition log-directory contents. After the fault and recovery, verify that the same broker storage still contains the expected log segments and that its log end offset is still at or beyond the recorded high watermark. If this check fails, discard the run as invalid. Do not count a restarted empty broker as an ELR-eligible candidate.

### Sequences explicitly rejected

- **Three-node combined profile with two broker failures:** it also loses the KRaft controller majority. It cannot isolate a broker/partition ELR recovery from controller-quorum loss.
- **Generic unclean leader election:** it is not ELR evidence and must not be used as a substitute.
- **Changing min ISR during the run:** Kafka documents that a topic min ISR change clears ELR state. Such a change invalidates the observation.

## 6. Reproducibility assessment

| Question | Current answer |
|---|---|
| Can Kafka 4.4.0 support ELR? | Yes, by published Kafka 4.4.0 documentation and API. |
| Can the feature level be inspected? | Yes. Live CI observed finalized level 1 in run 48964571348. |
| Can partition ELR and last-known ELR be observed? | Yes. Both fields were present in the live baseline topic description; both values were empty before faults. |
| Does the current Lab have a suitable topology? | Yes for network-only broker isolation: six broker-only nodes and three dedicated controllers. |
| Do broker logs survive container stop/start in the P9 branch? | Configured as distinct tmpfs-backed named volumes with Kafka UID/GID ownership; RG-02 restart/readback CI remains a separate validation. RG-05 runner does not restart broker containers. |
| Has an ELR-eligible sequence been reproduced? | Pending the new three-run workflow; no pass claimed yet. |
| Is deterministic recovery established? | No. |
| Decision | **FEASIBLE** for the implemented network-isolation experiment; acceptance pending three clean runs. |

The live feature and partition-state preflight is complete. The runner avoids broker process/container restarts and instead isolates broker network endpoints, preserving the running broker process and its mounted log volume. The workflow now attempts three isolated repetitions with unique topics and run IDs. Preserve feature output, partition-state snapshots, broker/controller topology, failure timeline, producer ledger, independent readback report, and checksums for every run. Failed and inconclusive runs must also be retained.

## 7. Kafka 4.4.0 references

1. [Kafka 4.4 — Eligible Leader Replicas](https://kafka.apache.org/44/operations/eligible-leader-replicas/) — ELR behavior, default on new clusters from 4.1, feature upgrade notes, and observation through topic description.
2. [Kafka 4.4 — TopicPartitionInfo Javadoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/common/TopicPartitionInfo.html) — `elr()` and `lastKnownElr()` methods.
3. [Kafka 4.4 — Admin Javadoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/admin/Admin.html) — Admin topic description API.
4. [KIP-966 — Eligible Leader Replicas](https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas) — metadata fields and ELR design.

## 8. Scope boundary

P9 changes the dedicated-controller profile's broker log storage and adds a network-isolation RG-05 runner plus a three-repetition workflow. It does not change Product code, Product evidence schemas, or verdict rules. RG-05 acceptance remains pending the three retained candidate-election and independent-verification results.

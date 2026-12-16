# RG-05 ELR feasibility spike

**Last reviewed:** 2026-12-16  

**Decision: ACCEPTED for the defined controlled network-isolation scenario.**  
**Review and validation:** Kafka 4.4.0 ELR preflight passed. The corrected runner passed three isolated recovery repetitions in [CI run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386). All three evidence bundles passed workflow checks. Retained artifact: `rg05-elr-recovery-evidence` (artifact ID `16933106146`).  
**Scope:** Live Kafka preflight, per-broker storage correction, ELR-aware network-fault runner, and three-repetition workflow. No Product or verdict changes.

## 1. Decision summary

The published Kafka 4.4.0 contract supports the required observation path:

- ELR is enabled by default on newly formatted clusters from Kafka 4.1 onward.
- The finalized feature is named `eligible.leader.replicas.version`; feature level 1 is the ELR-enabled level.
- `kafka-features.sh describe` reports supported and finalized feature levels.
- Kafka 4.4.0 `TopicPartitionInfo` exposes `elr()` and `lastKnownElr()`.
- The Kafka topic describe output/API can expose the partition ELR fields.

This proves Kafka 4.4.0 has the required feature and API surface. The live `rg05-preflight.yml` CI run confirmed finalized level 1, exposed the partition ELR fields, and independently verified 100/100 baseline writes. Baseline `Elr` and `LastKnownElr` values were empty before any failure, which is expected. The first recovery run failed because the runner isolated the intended candidate while the ISR still had two members. With `min.insync.replicas=2`, this does not add the removed replica to ELR.

**RG-05 is ACCEPTED for the defined controlled network-isolation experiment.** CI run 49649246386 completed all three repetitions. The workflow verified candidate eligibility, candidate election after ISR became empty, restoration of all replicas, and independent ledger verification. The original broker-storage stop/start concern is avoided by this scenario's network-only fault model; the broker processes and their mounted log volumes remain running. The per-broker named-volume change is retained for RG-02 restart testing.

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
| Compose startup and `ps` | PASS in live preflight run 48964571348 |
| Broker API versions | PASS in live preflight run 48964571348 |
| `kafka-features.sh describe` | PASS; `eligible.leader.replicas.version` finalized at level 1 |
| Topic creation | PASS; unique RF=3 topic created |
| Topic partition ELR fields | PASS; both `Elr` and `LastKnownElr` present and empty at baseline |

No sample output is presented as a Lab result. The only observed outputs in this spike are the configuration values in Section 2 and the API definitions in Section 6.

## 4. Implemented ELR-aware recovery runner

[`scripts/rg-05-elr-aware-recovery.sh`](../scripts/rg-05-elr-aware-recovery.sh) implements a controlled network-isolation sequence on the dedicated-controller/six-broker profile. It creates a unique RF=3 topic with `min.insync.replicas=2`, writes a bounded `acks=all` workload, and confirms that all three replicas are in the ISR.

The runner selects two followers:
1. It isolates the precondition follower. The ISR must fall from three to two. The intended candidate must remain in the ISR, and ELR must remain empty.
2. It isolates the intended candidate. The ISR must fall from two to one. The runner requires the candidate broker ID to appear in the actual `Elr` field.
3. It isolates the final ISR member. The ISR must become empty and the partition leader must become -1. All three controllers must remain healthy. All six broker containers and their local INTERNAL listeners must remain active.
4. It reconnects the candidate. The candidate must become the partition leader while the other brokers remain isolated.
5. It reconnects the other brokers and waits for all three replicas to return to the ISR.

This order follows Kafka's ELR update rule. Kafka adds replicas removed from the current ISR to ELR when the proposed ISR falls below `min.insync.replicas`. The previous runner isolated the candidate first. That reduced ISR from three to two, which did not cross the minimum. The candidate therefore did not enter ELR.

The runner records partition state before, during, and after each transition; controller quorum; broker process and local INTERNAL listener checks; failure start/end markers; network endpoint identity; the run manifest; independent verifier report; evidence bundle; and SHA-256 checksums. It requires ISR=0 and leader=-1 before candidate restoration. Cleanup reconnects every isolated broker and fails the run if an endpoint cannot be restored.

[`.github/workflows/rg05-elr-recovery.yml`](../.github/workflows/rg05-elr-recovery.yml) runs three unique topics and run IDs on one isolated topology. A repetition fails closed if the precondition state is invalid, the candidate does not appear in `Elr`, the candidate does not become leader, all replicas do not recover, or the independent ledger verifier reports missing or mismatched records. Failed and incomplete run evidence is retained.

## 5. Failure sequences assessed

The first recovery attempt ran in [CI run 48965581657](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/48965581657). It failed in repetition 1 because broker 101 left the ISR but did not enter ELR. The preflight had passed, but the runner's fault order did not cross the min-ISR threshold. The corrected sequence is now implemented as described in Section 4. The corrected sequence passed three isolated repetitions in CI run [49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386). The workflow verified candidate eligibility, election, replica recovery, and independent ledger evidence.

### Candidate A — stage ISR reduction, then isolate an ELR candidate

**Status: ACCEPTED; three isolated runtime repetitions passed in CI run 49649246386.**

Preconditions:
- Use the dedicated-controller/six-broker profile.
- Keep all three controllers healthy for the full sequence.
- Create one partition with RF=3 and topic `min.insync.replicas=2`.
- Confirm the three assigned replicas are in the ISR.
- Record leader, replica IDs, ISR, ELR, last-known ELR, and the high watermark.
- Use a unique topic and independent ground-truth run ID.
- Complete the bounded `acks=all` workload before fault injection. Do not produce during the isolation sequence.

Sequence:
1. Select two followers. Record one as the precondition follower and the other as the ELR candidate.
2. Isolate the precondition follower at the network layer. Keep its container and broker log volume running. Wait for ISR=2. Confirm the candidate remains in ISR and ELR is empty.
3. Isolate the intended ELR candidate. Wait for ISR=1. Confirm the candidate is absent from ISR and present in ELR.
4. Isolate the final ISR member. Wait for ISR=0 and leader=-1. Confirm all six broker containers and their local INTERNAL listeners remain active. Confirm the three-controller KRaft quorum remains healthy.
5. Reconnect only the ELR candidate. Observe and record whether Kafka elects it as leader from ELR.
6. Reconnect the remaining brokers. Wait for ISR=3.
7. Verify the complete confirmed-write ledger independently. Record any unknown producer outcomes as unknown.

A valid ELR result requires evidence that the candidate appeared in ELR before election, ISR reached zero with leader=-1, and the candidate became leader after only its network endpoint was restored. A leader change without this evidence is not an ELR proof. The runner checks that all broker processes and local INTERNAL listeners remain active during network isolation. The first failed attempt did not satisfy step 3 because it isolated the candidate before the ISR fell below min ISR.
 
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
| Has an ELR-eligible sequence been reproduced? | Yes. Three isolated repetitions passed in CI run 49649246386. |
| Is deterministic recovery established? | No. |
| Decision | **ACCEPTED** for the defined network-isolation experiment; three repetitions and evidence checks passed. |

The live feature and partition-state preflight is complete. The runner avoids broker process/container restarts and instead isolates broker network endpoints, preserving the running broker process and its mounted log volume. The workflow completed three isolated repetitions with unique topics and run IDs; all three passed. Preserve feature output, partition-state snapshots, broker/controller topology, failure timeline, producer ledger, independent readback report, and checksums for every run. Failed and inconclusive runs must also be retained.

## 7. Kafka 4.4.0 references

1. [Kafka 4.4 — Eligible Leader Replicas](https://kafka.apache.org/44/operations/eligible-leader-replicas/) — ELR behavior, default on new clusters from 4.1, feature upgrade notes, and observation through topic description.
2. [Kafka 4.4 — TopicPartitionInfo Javadoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/common/TopicPartitionInfo.html) — `elr()` and `lastKnownElr()` methods.
3. [Kafka 4.4 — Admin Javadoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/admin/Admin.html) — Admin topic description API.
4. [KIP-966 — Eligible Leader Replicas](https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas) — metadata fields and ELR design.

## 8. Scope boundary

P9 changes the dedicated-controller profile's broker log storage and adds a network-isolation RG-05 runner plus a three-repetition workflow. It does not change Product code, Product evidence schemas, or verdict rules. RG-05 is accepted for the defined network-isolation scenario. Three retained candidate-election and independent-verification results are recorded in CI run 49649246386.

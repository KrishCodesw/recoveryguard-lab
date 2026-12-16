# Stage 3.6 — Controlled Failure Scenario Specification

**Status:** Active experiment specification; execution status recorded in Section 11  
**Date:** 2026-11-27  
**Last reviewed:** 2026-12-16  
**Scope:** Task 3.6.1 only. This document defines the experiments. It does not implement failure injection or change RecoveryGuard product behavior.

## 1. Objective

Stage 3.6 must test failures that occur during real Kafka recovery work. It must not stop at a broker restart test.

The central question is:

> After a failure and automated recovery, can an independent validator prove that acknowledged data, partition state, replica placement, and the required Kafka control-plane state are correct?

A successful process restart or a healthy broker count is not sufficient proof.

This document uses the term **confirmed write** only for a record for which the producer received a successful Kafka acknowledgement and the external ledger durably recorded that result. A producer timeout does not prove that Kafka rejected the write. Kafka documents that a network error can occur before or after the broker commits a record, so the result can be unknown to the producer.

## 2. Research basis and limits

These scenarios are grounded in documented Kafka and operator behavior:

- Kafka's design documentation describes ISR-based replication and the uncertainty that exists when a producer does not receive the acknowledgement response.
- Kafka 4.4 documents replica reassignment, reassignment throttles, reassignment verification, and the risk that a throttle below the incoming write rate can stop replication progress.
- Kafka 4.4 documents KRaft controller quorum requirements. A majority of controllers must be available. Kafka also states that combined broker/controller mode is intended for small environments and does not isolate the controller role.
- Kafka 4.4 supports Eligible Leader Replicas (ELR). ELR state can affect leader selection. New clusters use ELR by default from Kafka 4.1. The test must inspect the actual ELR state; it must not assume the old unclean-election path.
- Strimzi documents broker storage failures, failed volume mounts, PVC problems, and broker replacement as operational recovery cases.
- Kafka supports rack-aware replica assignment through `broker.rack`.

These sources prove that the mechanisms and failure classes exist. They do **not** prove that no other product can validate them. Do not claim that RecoveryGuard solves an unsolved problem until the product and research-gap review is complete.

## 3. Current Lab baseline

The current Lab repository has this configuration:

| Property | Current value |
|---|---|
| Kafka image | Apache Kafka 4.4.0 |
| Nodes | 3 |
| Process roles | `broker,controller` on all 3 nodes |
| KRaft quorum | 3 combined nodes |
| Default replication factor | 3 |
| Minimum ISR | 2 |
| Broker log path | `/tmp/kraft-combined-logs` |
| Storage | 512 MiB tmpfs per broker |
| Listener security | PLAINTEXT |
| Existing smoke test | 3 partitions, RF=3, ISR=3, one `acks=all` write and read |

### 3.1 What the current Lab can test

- Basic leader failover.
- Broker outage and return.
- A moderate continuous producer workload.
- Record verification against an external ledger.
- Producer acknowledgement uncertainty, if the test harness can drop the response path.
- ELR behavior, after a capability preflight confirms the active feature and the Admin API can expose the needed state.

### 3.2 What the current Lab cannot isolate

- **Controller-only quorum loss:** all nodes are combined broker/controllers. Stopping two nodes also removes two brokers. A separate profile with 3 dedicated controllers and at least 3 dedicated brokers is required.
- **Independent data-disk failure:** the current broker log path also holds the KRaft metadata log because `metadata.log.dir` is not set. The current tmpfs layout must not be filled or removed as a data-only disk test.
- **Real PVC replacement:** the current Compose Lab is not a Kubernetes/Strimzi deployment. This requires a separate Kubernetes profile.
- **Real availability-zone failure:** rack labels in one local machine are only a placement simulation. They do not reproduce independent physical or cloud failure domains.

Do not run a destructive storage test against the current shared log path. Do not use `docker compose down` as a routine recovery step during these tests; it removes the current broker data.

## 4. Common experiment rules

Every run must use the following controls.

### 4.1 Workload

- Use a unique topic for each run.
- Use a fixed partition count and replication factor recorded in the run manifest.
- Use `acks=all` and `enable.idempotence=true` for the confirmed-write workload.
- Set and record `min.insync.replicas`. The initial baseline is RF=3 and min ISR=2.
- Disable log compaction for test topics. Set retention long enough to finish verification. Verify records before retention can remove them.
- Use unique record IDs and payload hashes. Use a fixed partition or a deterministic key when the test needs a known partition.
- Record producer configuration, topic configuration, Kafka version, and broker configuration for every run.

### 4.2 External ground truth

The Lab must own the ground-truth system. It must not import RecoveryGuard classes, call RecoveryGuard verdict code, or use a RecoveryGuard verdict as an expected result.

The ledger must be stored outside Kafka and outside the broker containers. It must record an append-only event for each record:

- `SEND_INTENT`: record ID and payload hash created before the send.
- `ACK_CONFIRMED`: producer received success; include topic, partition, offset, timestamp, and producer result.
- `SEND_TIMEOUT`, `SEND_ERROR`, or `OUTCOME_UNKNOWN`: producer did not receive a confirmed success.
- Failure injector events: target node, action, start time, end time, and result.

Flush the ledger to durable host storage after each acknowledgement result. If the producer receives an acknowledgement but the Lab process stops before the ledger records it durably, classify that record as **unknown**. Do not classify it as a confirmed write.

The verifier must read the test topic from the beginning after recovery. It must not commit offsets. It must compare record IDs and payload hashes with the external ledger.

### 4.3 Result rules

| Ledger state | Record after recovery | Result |
|---|---|---|
| `ACK_CONFIRMED` | Present once with matching hash | Preserved |
| `ACK_CONFIRMED` | Missing | Data-integrity failure |
| `ACK_CONFIRMED` | Present with a different hash | Data-integrity failure |
| `ACK_CONFIRMED` | Present more than once | Duplicate; evaluate against the stated delivery contract |
| `OUTCOME_UNKNOWN` | Present | Record exists; producer outcome was unknown |
| `OUTCOME_UNKNOWN` | Missing | Inconclusive; do not call it acknowledged-write loss |
| `SEND_ERROR` before send acceptance | Missing | Expected rejection |

A run passes only when its stated safety conditions hold and the final state remains stable for the configured observation window. A run that has not completed reassignment, replica catch-up, or controller recovery is **incomplete**, not a successful recovery.

### 4.4 Evidence independence

The Lab ledger and verifier are the ground truth. RecoveryGuard is the system under test.

The Lab must record its expected result before it reads the RecoveryGuard verdict. A test result must not be changed to match the product output.

## 5. Scenario registry

The first six scenarios form the primary Stage 3.6 experiment set. RG-00 is a baseline. RG-01 to RG-05 cover the main recovery risks. RG-06 tests the limit of what an independent validator can infer from producer outcomes.

---

## RG-00 — Abrupt leader failure and normal ISR recovery

**Priority:** Baseline  
**Lab profile:** Current 3-node profile

### Question

Does an abrupt leader failure preserve confirmed writes and restore the expected replica state?

### Preconditions

- One partition, RF=3, min ISR=2.
- All three replicas are in the ISR.
- Producer uses `acks=all` and idempotence.
- External ledger is active.

### Sequence

1. Produce a fixed warm-up set and verify all records.
2. Record the current leader, ISR, replicas, and broker list.
3. Kill the leader process without a graceful shutdown.
4. Keep the producer workload active, subject to normal Kafka acknowledgement behavior.
5. Observe leader election and ISR changes.
6. Restart the failed broker.
7. Wait for the replica to catch up and rejoin the ISR.
8. Compare all confirmed writes with the topic contents.

### Expected safe result

- A new leader is elected from an eligible replica.
- No confirmed write is missing or has a changed payload hash.
- The recovered broker rejoins the correct replica set.
- The partition reaches the configured stable state.

### Failure signals

- A confirmed write is missing.
- A partition remains without a usable leader after the recovery window.
- The broker returns but the expected replica does not recover.
- The run reports success while replica recovery is still incomplete.

---

## RG-01 — High write load during broker outage and replica catch-up

**Priority:** Critical  
**Lab profile:** Current 3-node profile, subject to host capacity

### Real failure mechanism

A broker outage reduces the available ISR. The recovering follower must catch up while producers continue to write. CPU, disk, and network pressure can delay recovery and can cause further ISR changes.

### Question

Can Kafka restore the missing replica while the surviving brokers continue to process a high write rate, without losing confirmed writes or declaring recovery too early?

### Preconditions

- RF=3 and min ISR=2.
- All replicas start in the ISR.
- A workload baseline has been measured on the same host.
- Workload rates are defined as measured fractions of that baseline, not as invented enterprise throughput numbers.

### Sequence

1. Measure a stable baseline for throughput and producer latency.
2. Start continuous writes at a selected rate.
3. Abruptly stop one follower.
4. Keep the workload running while the ISR shrinks.
5. Restart the follower while writes continue.
6. Measure catch-up progress, ISR changes, producer latency, and recovery time.
7. Repeat at multiple workload levels, including a host-safe high-load level.
8. Verify every confirmed write and the final replica state.

### Expected safe result

- Confirmed writes remain present.
- The recovering follower makes measurable catch-up progress.
- The replica returns to the ISR.
- The final state remains stable during the observation window.

### Failure signals

- Confirmed writes are missing or changed.
- The recovering follower makes no progress within the configured deadline.
- ISR membership repeatedly shrinks and expands.
- The cluster is called recovered before the follower catches up.

### Measurements

Record producer throughput, p50/p95/p99 acknowledgement latency, broker CPU and memory, disk usage, network throughput, ISR membership, under-replicated partitions, replica fetcher lag where available, and time to restore the full ISR.

### Initial Lab implementation

The Lab runner `scripts/rg-01-sustained-load.sh` starts a bounded confirmed-write workload, waits for at least 100 durable acknowledgements, stops one follower, checks that the leader remains available and the ISR shrinks, then restarts the follower while production continues. It waits for ISR restoration and verifies the confirmed-write ledger.

This runner is an initial implementation only. It does not measure the required host-specific baseline or prove a high-load level by itself. Preserve the producer log and verifier report. Record throughput, latency percentiles, broker resource use, replication lag, and recovery time in the experiment record. Require at least three clean repetitions before marking RG-01 complete.

Do not describe a test as high-performance unless the measured workload and host limits are included in the report.

---

## RG-02 — Throttled replica reassignment plus a second broker failure

**Priority:** Critical  
**Lab profile:** Advanced profile with at least 6 brokers

### Real failure mechanism

Replica reassignment consumes network and disk capacity. Kafka documents that a throttle below the incoming write rate can prevent reassignment replication from making progress. A second broker failure during this operation can leave the cluster with fewer safe placement options.

### Question

Can the system detect incomplete or stalled reassignment and validate the final replica state after another broker fails during movement?

### Preconditions

- At least 6 broker nodes, so the test has destination capacity.
- RF=3, min ISR=2.
- A partition has three source replicas and at least one destination broker outside its current assignment.
- The reassignment plan and throttle settings are recorded.
- Continuous producer load is active.

### Sequence

1. Record the current assignment, ISR, leader, and target assignment.
2. Start reassignment for selected partitions.
3. Apply a controlled replication throttle.
4. Run a subtest where the throttle is below the measured incoming write rate. Verify whether lag stops decreasing.
5. Raise the throttle to a value that allows progress.
6. While reassignment is active and before completion, fail a broker that hosts a replica for an affected partition.
7. Continue observing reassignment, ISR, leadership, and producer results.
8. Restore the failed broker.
9. Allow reassignment to complete or record why it remains incomplete.
10. Verify the final assignment and all confirmed writes.

### Expected safe result

- The Lab can identify whether replica movement is making progress.
- The second failure does not cause loss of confirmed writes.
- No partition is reported as fully recovered while it has an incomplete reassignment or an unsafe replica state.
- The final assignment matches the recorded target only after Kafka reports completion.
- Temporary replication throttles are removed after completion.

### Failure signals

- Confirmed writes are missing or changed.
- Reassignment is stalled but reported as complete.
- A target replica is absent from the final assignment.
- A partition is declared recovered while under-replicated or still moving.
- Throttles remain after the operation has completed.

### Important constraint

The current 3-broker RF=3 Lab has no spare broker for a meaningful replica-movement test. Do not simulate this scenario by pretending that the 3-node smoke test is a reassignment test.

---

## RG-03 — Broker log-directory failure and storage replacement

**Priority:** High  
**Status:** BLOCKED. The current Compose profile stores broker data and KRaft metadata together. It cannot isolate a data-only disk or volume failure.  
**Infrastructure to unblock:** Configure separate broker data and metadata paths on separate mounts. Add a dedicated, faultable data volume and retain the original volume for comparison. Use a separate Kubernetes/Strimzi profile for PVC replacement tests.  
**Owner:** Krish Jain  
**Lab profile:** Separate-storage profile; Strimzi/PVC version is a later extension

### Real failure mechanism

A broker can fail because of a full disk, unavailable log directory, failed volume mount, or lost persistent volume. A replacement broker can become process-healthy before all of its replicas have been rebuilt.

### Question

Can the system distinguish broker process recovery from recovery of the broker's partition data?

### Preconditions

- Broker data logs and KRaft metadata logs must use separate paths.
- The data path must use a dedicated volume that can be failed or replaced without deleting the metadata path.
- The original volume must be retained for forensic comparison.
- The test must not fill the current shared `/tmp/kraft-combined-logs` directory.

### Sequence

1. Start with RF=3 and all replicas in the ISR.
2. Produce and verify a confirmed record set.
3. Inject a data-log-directory failure or make the broker's data volume unavailable.
4. Record offline partitions, broker state, and storage errors.
5. Restore the original volume in one run.
6. In a separate run, attach a clean replacement data volume while preserving the broker identity and metadata storage as required by the selected setup.
7. Observe replica rebuild and ISR restoration.
8. Verify all confirmed writes from the surviving replicas.

### Expected safe result

- The test identifies offline or unavailable replicas.
- A broker process being online does not count as data recovery.
- Replicas return only after the data has been restored or rebuilt.
- No confirmed write is missing from the recovered topic.

### Lab limitation

The current Compose profile puts the KRaft metadata log in the first broker log directory because `metadata.log.dir` is not configured. First create a separate metadata path and separate data path. A true PVC deletion/replacement test needs a Kubernetes/Strimzi profile and must be reported separately from a local Docker simulation.

---

## RG-04 — KRaft controller quorum loss while brokers are otherwise healthy

**Status: ACCEPTED — three isolated repetitions passed in [CI run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526).** Retained evidence: `rg04-evidence-49649246526-1` (artifact ID `16933112068`).

**Priority:** High  
**Lab profile:** Dedicated-controller profile from RG-02: three controller-only nodes and six separate broker-only nodes  
**Implementation:** `scripts/rg-04-controller-quorum-loss.sh`  
**Workflow:** `.github/workflows/rg04-controller-quorum-loss.yml`  
**Acceptance repetitions:** Three isolated runs

### Real failure mechanism

KRaft requires a majority of its controller voters. With two of three dedicated controllers stopped, the controller quorum cannot commit metadata changes. Broker processes and existing data paths can remain available. This separates control-plane availability from broker data-plane availability.

### Question

Can the Lab prove a controller-majority outage while all broker-only nodes remain healthy, preserve producer outcomes without converting unknown results into confirmed writes, and verify the cluster after quorum restoration?

### Preconditions

- Use the RG-02 Compose profile with three controller-only services and six broker-only services. Controller metadata logs must use project-scoped named volumes so they survive stop/start; broker log storage remains unchanged.
- Verify `KAFKA_PROCESS_ROLES=controller` on all controller targets.
- Verify `KAFKA_PROCESS_ROLES=broker` on all broker nodes.
- Confirm all three controller voters and all six brokers are healthy before fault injection.
- Confirm an active controller and the three-voter quorum before the run.
- Use a unique topic per run, RF=3, and min ISR=2.
- Start the independent ground-truth ledger and wait for at least 100 durable `ACK_CONFIRMED` events before the fault.

### Sequence

1. Record the topology, controller quorum state, broker health, topic metadata, and run manifest.
2. Start a paced producer with `acks=all` and idempotence enabled.
3. Record the fault start from the Lab runner host clock and the independent failure ledger.
4. Gracefully stop two controller-only services. Do not stop or restart any broker.
5. Confirm both target controllers are stopped and all six broker-only nodes remain healthy.
6. Attempt a metadata mutation while one controller remains. It must fail while the majority is unavailable. Retain the command output.
7. Keep the producer workload running across the fault. Record all producer ledger events added during the quorum-outage window. The process may finish during the outage; this is not a failure if all requested intents and outcomes are retained.
8. Keep `ACK_CONFIRMED` as confirmed. Keep `OUTCOME_UNKNOWN` and unresolved intents unknown. Do not infer a failed write from a timeout.
9. Start controller 2 first. Wait for its listener, then require a metadata mutation to succeed with controllers 1 and 2. Retain the probe output.
10. Start controller 3 only after the two-controller quorum commits the probe. Wait for all three listeners and zero follower lag.
11. Record the fault end after the three-voter quorum is restored. Verify all six brokers, topic metadata, and ISR recovery.
12. Complete the producer workload and compare every confirmed write with independent Kafka readback.
13. Retain the manifest, append-only event ledger, producer log, fault-clock events, controller status, both metadata probes, topology snapshots, verifier report, and SHA-256 evidence manifest.

### Expected safe result

- The failed targets are controller-only nodes. A combined broker/controller failure is not an RG-04 result.
- Two of three controller voters are stopped during the fault.
- All six broker-only nodes remain running and pass broker API health checks during the fault.
- The metadata mutation probe fails while the controller majority is unavailable.
- Controller 2 rejoins first. A metadata mutation succeeds with controllers 1 and 2, proving that a two-voter majority has returned.
- Controller 3 rejoins only after that metadata write succeeds. The final three-voter quorum reports zero follower lag.
- The test topic returns to six partitions with RF=3 and ISR=3.
- Every `ACK_CONFIRMED` record is present once with its expected payload hash and location.
- Unknown producer outcomes remain unknown. They are not counted as acknowledged-write loss. If unknown outcomes remain, the verifier reports INCONCLUSIVE; this is not converted into PASS or integrity failure. The run still requires zero missing confirmed writes and zero contradictory outcomes.
- No missing confirmed write, payload mismatch, location mismatch, duplicate ID, or contradictory producer outcome is accepted.
- Three isolated repetitions are required. Each repetition uses a separate Compose project, run ID, topic, and manifest.

### Failure and interruption rules

- Fail preflight if a target is not controller-only, if any broker is not broker-only, or if the initial quorum is not healthy.
- Fail the run if any broker container stops or an internal broker listener becomes unreachable during the controller outage.
- Fail the run if the metadata mutation succeeds during the outage.
- On interruption, stop the producer. Restore controller 2 first and require a successful metadata write with controller 1. Then restore controller 3. Wait for a healthy three-voter quorum and broker API responses before removing the Compose project and its temporary volumes.
- If quorum or broker health cannot be confirmed, leave the topology running and report **BLOCKED**. Do not force volume cleanup.
- Preserve failed and inconclusive run evidence. Do not report a partial set of repetitions as acceptance.

### Lab limitation

The RG-02 profile uses project-scoped named volumes for controller metadata logs. This is required because stopping a container clears tmpfs data. Each run uses a unique Compose project and removes its volumes only after recovery is verified.

During the outage, broker liveness is checked through process state and TCP listener reachability. Full broker API health is checked before and after the fault. This is a local container experiment. It isolates Kafka process roles, but it does not simulate independent physical hosts, power domains, or availability zones.

---

## RG-05 — ELR-aware leader recovery after multiple failures

**Status: ACCEPTED — three isolated recovery repetitions passed in [CI run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386).** Retained evidence: `rg05-elr-recovery-evidence` (artifact ID `16933106146`).

The live Kafka 4.4.0 preflight passed. It confirmed finalized ELR feature level 1, exposed the partition `Elr` and `LastKnownElr` fields, and independently verified 100/100 baseline writes. The first recovery attempt ([run 48965581657](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/48965581657)) failed in its first repetition. The runner isolated the intended candidate while ISR still had two members. Since `min.insync.replicas=2`, that transition did not add the candidate to ELR.

The runner now uses the required sequence:
1. Isolate a precondition follower. Require ISR=2, with the intended candidate still in ISR and ELR empty.
2. Isolate the intended candidate. Require ISR=1 and require the candidate in the actual `Elr` field.
3. Isolate the final ISR member. Require ISR=0 and leader=-1 while all three dedicated controllers remain healthy.
4. Confirm all six broker processes and their local INTERNAL listeners remain running. Reconnect only the candidate. Require Kafka to elect it as leader from ELR.
5. Restore the other brokers. Require ISR=3 and pass independent ledger verification.

The workflow ran three unique topics and run IDs. All three repetitions passed the evidence-bundle checks. It retained manifests, state timelines, failure markers, verifier reports, evidence bundles, and checksums. This accepts the defined RG-05 network-isolation scenario. It does not prove broker-process failure, host failure, or storage failure.

**Decision:** ACCEPTED for the defined controlled network-isolation experiment. Three ELR elections, replica recovery, and independent ledger-verification passes are recorded in CI run 49649246386.

**Priority:** Advanced  
**Lab profile:** Kafka 4.4.0; dedicated controllers and six brokers; network isolation only

### Real failure mechanism

Kafka adds a replica removed from the current ISR to ELR when the proposed ISR falls below `min.insync.replicas`. A transition from ISR=3 to ISR=2 does not cross a minimum of two. The candidate must be removed on the next transition, from ISR=2 to ISR=1.

### Question

Can RecoveryGuard identify which replica was eligible for election and validate the recovered data after the controller selects an ELR candidate?

### Preconditions

- Record the Kafka version, metadata version, and ELR feature state.
- Confirm that the Admin API used by the Lab can read ELR state for the test partition.
- Capture ISR, ELR, leader, replicas, and relevant configuration before every injected failure.
- Do not change `min.insync.replicas` during the test.
- Use `acks=all` and the external confirmed-write ledger.
- Keep all three KRaft controllers healthy during broker isolation.

### Expected safe result

- The test records actual ELR state. It does not infer ELR membership from replica assignment or ISR membership.
- The candidate appears in ELR before the election.
- The partition has no leader while ISR is empty.
- The elected leader is the recorded ELR candidate after its network endpoint is restored.
- Broker processes and local INTERNAL listeners remain running during network isolation.
- All replicas return to ISR after network recovery.
- Confirmed writes remain present.
- If no safe leader can be elected, record the run as unavailable or incomplete. Do not call it a successful recovery.

### Important correction

Do not use a generic forced unclean-election test as a substitute for this scenario. A leader change without prior ELR evidence is not an ELR proof.

## RG-06 — Producer acknowledgement uncertainty during failover

**Priority:** High  
**Lab profile:** Current 3-node profile plus controlled network fault injection

### Real failure mechanism

A record can be committed by Kafka while the acknowledgement response is lost. The producer then sees a timeout or network error and cannot know from that response alone whether the record was committed.

### Question

Can the validator avoid a false data-loss verdict when the producer outcome is unknown, while still detecting a confirmed acknowledged write that is missing after recovery?

### Preconditions

- The external ledger records `SEND_INTENT` before send and the producer result after the callback.
- A network proxy or fault injector can drop the producer response path without silently changing the Kafka request path.
- Use unique record IDs and idempotent producer settings.
- The test report separates confirmed acknowledgements from timeouts and unknown outcomes.

### Sequence

1. Send a record and record `SEND_INTENT`.
2. Allow the request to reach Kafka.
3. Drop or delay the acknowledgement response.
4. Record the producer's timeout or unknown result.
5. Recover the connection and, in a separate subtest, retry according to the producer configuration.
6. Trigger or combine with a broker failover.
7. Scan the topic and compare record IDs, hashes, and duplicate counts.
8. Classify only durably recorded successful acknowledgements as confirmed writes.

### Expected safe result

- Confirmed writes are present after recovery.
- Unknown outcomes remain unknown unless the verifier finds the record.
- A missing record with only an unknown producer result is not reported as acknowledged-write loss.
- Duplicate records are measured separately and evaluated against the selected producer/application delivery contract.

This scenario is important for preventing false positive integrity failures. It tests the evidence boundary of RecoveryGuard, not only Kafka's replication behavior.

### Current Lab implementation path

The Lab implementation uses an isolated Kafka `FAULT` listener and one Toxiproxy route per broker. Kafka advertises the proxy endpoint for the FAULT listener. The normal PLAINTEXT and PLAINTEXT_HOST listeners remain available for the Product Observer and other Lab tools.

The RG-06 runner performs this controlled sequence:

1. Create a unique one-partition topic with RF=3 and min ISR=2.
2. Create the run manifest with the actual producer profile: `acks=all`, `enable.idempotence=false`, and `retries=0`.
3. Send and durably record one confirmed warm-up write. This opens the producer connection to the current partition leader.
4. Read the current partition leader from Kafka metadata.
5. Add a Toxiproxy latency toxic to the selected broker's **downstream** stream only.
6. Send one new record. The request path remains open. Broker responses are delayed beyond the producer request timeout.
7. Record the result as `OUTCOME_UNKNOWN` when the producer receives a timeout.
8. Remove the toxic in a cleanup path.
9. Read the topic independently and export the normal record-integrity evidence bundle.

The current runner uses a 5-second producer request timeout and a 20-second downstream response delay. The runner checks that the delay is greater than the request timeout.

The expected Lab result is one confirmed write preserved, one unknown outcome found in readback, zero missing confirmed writes, and verifier status `INCONCLUSIVE`. This is the correct result: Kafka stored the record, but the producer did not receive the acknowledgement.

The runner provides one execution per unique run ID and topic. The Stage 3.6 timing-sensitive acceptance requirement still needs at least five completed repetitions after a dry run. Do not mark RG-06 complete until repeated runs pass and Product evaluates the exported bundle without converting the unknown outcome to a positive integrity verdict or a data-loss claim.

---

## 6. Additional scenarios for a later expansion

These are worth testing, but they must not delay the first controlled experiment set.

### RG-07 — Rack or availability-zone loss

**Status:** BLOCKED. The current Lab runs on one host. A local rack label does not create an independent failure domain and cannot prove an availability-zone outage.  
**Infrastructure to unblock:** Use separate VMs or Kubernetes worker nodes in distinct physical or cloud availability zones. Set `broker.rack` from the real zone mapping and provide controlled isolation of one complete zone.  
**Owner:** Krish Jain

Use brokers with explicit `broker.rack` labels and RF=3. Remove one simulated rack and verify replica placement and data availability. A local rack label is not proof of a real availability-zone outage. Use separate VMs or a cloud/Kubernetes environment before claiming an AZ-level test.

### RG-08 — Observation gaps and short-lived state changes

Run rapid leader/ISR changes between RecoveryGuard snapshots. Confirm that the timeline does not invent transitions. Measure the time between observations. If an important transition could have occurred between snapshots, the evidence must show that limitation.

### RG-09 — Transaction coordinator and transaction-state recovery

**Status:** BLOCKED. The Lab has no transactional workload, transaction-outcome ledger, or coordinator failure procedure.  
**Infrastructure to unblock:** Add an isolated Kafka profile with transactional producers, a replicated `__transaction_state` topic, controlled coordinator/broker failure injection, and an independent `read_committed` verifier that records committed, aborted, and unresolved outcomes.  
**Owner:** Krish Jain

Use transactional producers and `read_committed` verification. Fail the transaction coordinator or a broker hosting replicas of `__transaction_state`. Compare committed, aborted, and unresolved transaction outcomes. This requires a separate application-level contract and should be designed after the non-transactional ground-truth system is stable.

## 7. Evidence required from RecoveryGuard

The current Observer collects cluster and partition metadata. It does not read Kafka records. That boundary must remain in place.

The experiments will identify whether the following evidence is available:

| Evidence | Why it matters | Current product position |
|---|---|---|
| Broker membership and controller identity | Identify broker and controller changes | Existing Observer metadata |
| Partition leader, replicas, ISR | Identify partition state changes | Existing Observer snapshot |
| ELR candidates | Explain ELR leader selection | Not confirmed in current snapshot model |
| Adding/removing replicas and reassignment state | Detect an unfinished movement | Not confirmed in current snapshot model |
| Log-directory state | Detect storage failure | Not confirmed in current snapshot model |
| KRaft quorum status and metadata lag | Separate control-plane failure from broker health | Not confirmed in current snapshot model |
| Rack/failure-domain mapping | Evaluate placement after zone loss | Requires configuration evidence |
| Replication lag and progress | Determine whether catch-up is advancing | Requires metrics or another approved evidence source |
| Record IDs and payload hashes | Prove record survival | External Lab oracle; optional customer evidence for product checks |

Do not expand the Observer or change product schemas as part of this scenario-specification task. Record every evidence gap. Stage 4 will decide which checks and evidence sources belong in the product.

## 8. Execution order

1. **RG-00:** Establish the basic failure and ledger workflow.
2. **RG-06:** Prove that confirmed and unknown producer outcomes are handled correctly.
3. **RG-01:** Add sustained workload and replica catch-up.
4. **RG-02:** Add reassignment, throttling, and a second failure.
5. **RG-05:** Validate ELR-aware recovery after the feature preflight is complete.
6. **RG-04:** Build the dedicated-controller profile and test quorum loss.
7. **RG-03:** Build the separate-storage profile, then the Strimzi/PVC extension.

RG-07 and RG-08 can run as cross-cutting tests. RG-09 is a later extension.

## 9. Acceptance criteria for Stage 3.6

Stage 3.6 is complete only when:

- The ground-truth recorder and record verifier work independently of RecoveryGuard.
- Every primary scenario has a versioned run manifest and a repeatable failure sequence.
- Every run records its Kafka version, configuration, topology, workload, fault timeline, and final state.
- Every confirmed write is checked after recovery.
- Unknown producer outcomes are not misclassified as confirmed writes.
- RecoveryGuard evidence is compared with the independent Lab result.
- Evidence gaps are documented. The test does not fill gaps with assumptions.
- Each scenario has repeated runs. Use at least 3 successful repetitions for deterministic scenarios and at least 5 for scenarios with timing-sensitive behavior, after a dry run.
- No test relies on a product verdict as its own ground truth.

## 10. Sources

1. Apache Kafka 4.4 — [Design and replication semantics](https://kafka.apache.org/44/design/design/)
2. Apache Kafka 4.4 — [Basic operations and replica reassignment](https://kafka.apache.org/44/operations/basic-kafka-operations/)
3. Apache Kafka 4.4 — [KRaft configuration and controller quorum](https://kafka.apache.org/44/operations/kraft/)
4. Apache Kafka 4.4 — [Eligible Leader Replicas](https://kafka.apache.org/44/operations/eligible-leader-replicas/)
5. Apache Kafka 4.4 — [Broker configuration, including broker.rack](https://kafka.apache.org/44/configuration/broker-configs/)
6. Apache Kafka 4.4 — [Topic configuration and min.insync.replicas](https://kafka.apache.org/44/configuration/topic-configs/)
7. Apache Kafka — [KIP-966: Eligible Leader Replicas](https://cwiki.apache.org/confluence/display/KAFKA/KIP-966%3A+Eligible+Leader+Replicas)
8. Strimzi — [Deploying and Managing Strimzi: broker storage recovery](https://strimzi.io/docs/operators/latest/full/deploying)
9. LinkedIn Cruise Control — [Troubleshooting self-healing and replica movement](https://github.com/linkedin/cruise-control/wiki/Troubleshooting)

---

## 11. Execution status and validated baseline

The following Lab results are from GitHub Actions. RG-00, RG-01, RG-06, and RG-08 used the three-node combined broker/controller KRaft Compose profile with Apache Kafka `apache/kafka:4.4.0`. These results apply only to this profile and the recorded workloads. Product integration evidence is listed separately below.

### RG-00 — abrupt partition-leader failure

The current Lab run `47515998490` completed three isolated repetitions. Each repetition used a unique topic and run ID, started a 10,000-record producer workload, waited until the independent ledger recorded at least 100 confirmed writes, killed the active partition leader, observed a replacement leader, restarted the failed broker, and waited for ISR=3.

| Measurement | Repetition 1 | Repetition 2 | Repetition 3 | Total |
|---|---:|---:|---:|---:|
| Confirmed writes | 10,000 | 10,000 | 10,000 | 30,000 |
| Preserved writes | 10,000 | 10,000 | 10,000 | 30,000 |
| Missing confirmed writes | 0 | 0 | 0 | 0 |
| Payload mismatches | 0 | 0 | 0 | 0 |
| Location mismatches | 0 | 0 | 0 | 0 |
| Duplicate record IDs | 0 | 0 | 0 | 0 |
| Unknown outcomes | 0 | 0 | 0 | 0 |
| Contradictory outcomes | 0 | 0 | 0 | 0 |
| Untracked records | 0 | 0 | 0 | 0 |
| Verifier status | `PASS` | `PASS` | `PASS` | — |

The workflow retained three manifests, three append-only event ledgers, producer logs, failure-injector logs, verifier reports, and evidence bundles. The artifact is `rg00-evidence-47515998490-1`.

### RG-01 — sustained writes during follower outage and recovery

The current Lab run `47515998505` completed three isolated repetitions. Each repetition used a unique topic and run ID, selected a follower that was neither the active partition leader nor the active KRaft controller, waited for at least 100 confirmed writes, stopped the follower, confirmed the leader remained available and ISR fell from three members to two, then restarted the follower while writes continued.

| Measurement | Repetition 1 | Repetition 2 | Repetition 3 | Total |
|---|---:|---:|---:|---:|
| Confirmed writes | 10,000 | 10,000 | 10,000 | 30,000 |
| Preserved writes | 10,000 | 10,000 | 10,000 | 30,000 |
| Missing confirmed writes | 0 | 0 | 0 | 0 |
| Payload mismatches | 0 | 0 | 0 | 0 |
| Location mismatches | 0 | 0 | 0 | 0 |
| Duplicate record IDs | 0 | 0 | 0 | 0 |
| Unknown outcomes | 0 | 0 | 0 | 0 |
| Unresolved intents | 0 | 0 | 0 | 0 |
| Contradictory outcomes | 0 | 0 | 0 | 0 |
| Rejected outcomes found in readback | 0 | 0 | 0 | 0 |
| Untracked records | 0 | 0 | 0 | 0 |
| Verifier status | `PASS` | `PASS` | `PASS` | — |

The workflow retained three manifests, event ledgers, producer logs, verifier reports, and evidence bundles. The artifact is `rg01-evidence-47515998505-1`. The CI workload is 10,000 records with a 5 ms producer interval. It is not a high-throughput benchmark. The current Lab does not record all throughput percentiles, CPU, disk, network, and replication-lag measurements required for a performance study.

### RG-06 — producer acknowledgement uncertainty

The current Lab run `47515998412` completed five isolated repetitions through Toxiproxy. Each run had one producer-confirmed warm-up write and one record whose broker-side acceptance was not acknowledged to the producer.

| Measurement | Each repetition | Total over 5 runs |
|---|---:|---:|
| Confirmed writes | 1 | 5 |
| Preserved confirmed writes | 1 | 5 |
| Missing confirmed writes | 0 | 0 |
| Unknown outcomes found in readback | 1 | 5 |
| Unknown outcomes missing | 0 | 0 |
| Contradictory outcomes | 0 | 0 |
| Verifier status | `INCONCLUSIVE` | `INCONCLUSIVE` |

`INCONCLUSIVE` is the expected result. The Lab must not claim that the unknown record was acknowledged or lost. The five-run artifact is `rg06-evidence-47515998412-1`.

### RG-08 — follower outage inside a sparse observation gap

The Lab run [47519668838](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47519668838) completed five isolated repetitions. Each run used a unique run ID and topic. The runner selected a follower that was neither the partition leader nor the active KRaft controller. It kept the producer active, stopped the follower for a controlled short outage, and restarted it. A 100 ms Lab monitor observed ISR=2 and then ISR=3. The sparse endpoint states, 60 seconds apart, were equal.

| Measurement | Each repetition | Total over 5 runs |
|---|---:|---:|
| Confirmed writes | 15,000 | 75,000 |
| Preserved confirmed writes | 15,000 | 75,000 |
| Missing confirmed writes | 0 | 0 |
| Payload mismatches | 0 | 0 |
| Location mismatches | 0 | 0 |
| Duplicate record IDs | 0 | 0 |
| Unknown outcomes | 0 | 0 |
| Unresolved intents | 0 | 0 |
| Contradictory outcomes | 0 | 0 |
| Verifier status | `PASS` | `PASS` |

The artifact `rg08-evidence-47519668838-1` contains five manifests, event ledgers, high-frequency observation files, sparse endpoint observations, producer logs, scenario reports, and independent verification bundles. Each verifier report has `scanComplete=true` and preserves all 15,000 confirmed writes. The Lab experiment passed. It does not, by itself, prove that Product correctly reports the observation gap.

### Product integration status

Product integration passed five RG-06 evidence evaluations and five RG-08 comparisons. The retained runs are [47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and [47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604). The RG-06 Product evaluations returned data-integrity `INCONCLUSIVE`, matching the Lab ground truth. The five RG-08 comparisons passed. Product observed equal sparse endpoint states and did not invent the short-lived ISR transition between polls.

These runs establish Product integration for the tested RG-06 and RG-08 paths only. They do not establish RG-02 Product integration, Product release readiness, or completion of other scenarios. Later Product main runs for P3, P4, and P5 had cancelled or failed Observer integration conclusions; those runs do not replace these retained passing RG-06/RG-08 results.

### RG-02 — throttled reassignment and second broker failure

Workflow run [47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601) completed three isolated repetitions on 2026-12-07. The retained artifact is `rg02-evidence` (artifact ID `16050209439`). An earlier main-branch run, [47628225997](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47628225997), also completed three repetitions and retained artifact `rg02-evidence` (artifact ID `15979252529`).

The validated profile used Kafka 4.4.0, three dedicated controllers, six broker-only nodes, six partitions, RF=3, min ISR=2, and a declared replication throttle of 262,144 bytes/second. Each repetition produced 32,000 records with `acks=all` and idempotence enabled.

| Repetition | Run ID | Broker stopped during reassignment | Confirmed writes during failure | Preserved confirmed writes | Verifier |
|---|---|---:|---:|---:|---|
| 1 | `ci-rg02-47798412601-1-1` | 105 | 1,975 | 32,000 / 32,000 | `PASS` |
| 2 | `ci-rg02-47798412601-1-2` | 101 | 1,477 | 32,000 / 32,000 | `PASS` |
| 3 | `ci-rg02-47798412601-1-3` | 104 | 1,408 | 32,000 / 32,000 | `PASS` |
| **Total** | **3 isolated runs** | — | **4,860** | **96,000 / 96,000** | **All pass** |

For every repetition:

- The manifest and `kafka-reassign-partitions.sh --execute` output record the declared throttle.
- Kafka reported target partitions as active before and during the second broker failure. The append-only reassignment timeline records the active state, the second-broker-down state, and the later completion state.
- The independent failure ledger records the stopped broker and a completed recovery event.
- Kafka's reassignment verification reported all six partitions complete and cleared broker-level and topic-level throttles.
- Final replica placement matched the recorded target. All six partitions had three replicas and three ISR members.
- The independent verifier completed its scan. It found no missing confirmed writes, payload or location mismatches, duplicate IDs, unknown outcomes, unresolved intents, contradictory outcomes, or untracked records.
- The post-run topology showed all six brokers healthy. The workflow's final Compose cleanup step succeeded.

The artifacts contain the manifests, event ledgers, reassignment and partition-state timelines, producer logs, final placement, verifier reports, and SHA-256 evidence manifests.

**Scope note:** These results close the P2 assertions above. They do not measure per-replica byte lag or prove a separate below-ingress throttle-stall subtest. Do not infer either result from this experiment.

### Scenario implementation status

| Scenario | Lab implementation | Validated evidence | Current status |
|---|---|---|---|
| RG-00 | Leader failure runner and independent ledger/verifier | Three clean 10,000-record repetitions; 30,000/30,000 confirmed writes preserved | Lab acceptance passed |
| RG-01 | Sustained-load follower outage runner with Admin API controller preflight | Three clean 10,000-record repetitions; 30,000/30,000 confirmed writes preserved | Lab acceptance passed; Product integration passed for one run |
| RG-02 | Six-broker dedicated-controller profile; throttled reassignment runner and independent ledger/verifier | Three clean 32,000-record repetitions; 96,000/96,000 confirmed writes preserved; second broker failure during active reassignment; final target placement and throttle cleanup verified; runs [47798412601](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47798412601) and [47628225997](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/47628225997) | Lab acceptance passed for P2 assertions; Product integration not run |
| RG-03 | Not implemented | None | BLOCKED — shared data/metadata path; requires isolated data-volume fault testing |
| RG-04 | Dedicated-controller runner with role preflight, controller-majority stop, metadata-mutation probe, producer-outcome capture, staged quorum restoration, and independent ledger verification | Three isolated repetitions passed; evidence bundles verified and retained in [run 49649246526](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246526); artifact `16933112068` | ACCEPTED for the defined local dedicated-controller experiment |
| RG-05 | Live ELR preflight, network-isolation recovery runner, and three-repetition workflow | Three isolated repetitions passed; ELR candidate elections, replica recovery, and independent ledger evidence verified in [run 49649246386](https://github.com/KrishCodesw/recoveryguard-lab/actions/runs/49649246386); artifact `16933106146` | ACCEPTED for the defined network-isolation experiment; see [feasibility review](rg-05-feasibility.md) |
| RG-06 | Toxiproxy acknowledgement-uncertainty runner | Five Lab repetitions; five confirmed writes preserved and five unknown outcomes found | Lab acceptance passed; five-run Product integration passed in [47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and [47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604) |
| RG-07 | Not implemented | None | BLOCKED — one-host topology; requires independent VMs or cloud/Kubernetes AZs |
| RG-08 | Short follower-outage and observation-gap runner | Five isolated runs; 75,000/75,000 confirmed writes preserved; high-frequency monitor observed ISR 3→2→3 while sparse endpoints matched | Lab acceptance passed; five-run Product integration passed in [47523018475](https://github.com/KrishCodesw/recoveryguard/actions/runs/47523018475) and [47612092604](https://github.com/KrishCodesw/recoveryguard/actions/runs/47612092604) |
| RG-09 | Not implemented | None | BLOCKED — no transaction test infrastructure; requires transactional workload, coordinator fault injection, and independent `read_committed` verification |

The current Compose topology has three combined broker/controller nodes and temporary broker storage. It cannot prove dedicated-controller quorum failure, independent data-disk failure or PVC replacement, or a real availability-zone failure. Do not report a local container stop or metadata label as a real storage or AZ failure.

### Product and Lab boundaries

- Lab owns producer workloads, failure injection, the independent ledger, readback, and ground-truth verdict.
- Product collects Kafka metadata through Admin APIs and evaluates supplied evidence.
- Product does not read Kafka records to prove record integrity.
- The product must not depend on Lab code or build artifacts.
- Lab status is not a Product release claim. Product release readiness remains open.

## 12. Change and approval gates

Do not implement every scenario in one change. Before each new scenario:

1. Approve the scenario objective and acceptance criteria.
2. Confirm the Lab topology can isolate the intended fault.
3. Define the independent ground-truth events and unknown-outcome rules.
4. Identify the product evidence required and document any gaps.
5. Add a unique run manifest and repeatable failure procedure.
6. Run the required repetitions and preserve all results, including failed and inconclusive runs.

Product evidence schemas and verdict rules require separate approval in the RecoveryGuard product repository. Lab changes do not authorize product contract changes.

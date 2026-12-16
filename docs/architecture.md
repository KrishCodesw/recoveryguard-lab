# RecoveryGuard Lab Architecture

**Document type:** Test-system architecture  
**Status:** Current Lab implementation

## 1. Purpose

RecoveryGuard Lab is an independent test system for controlled Kafka failure experiments. It provides a repeatable Kafka topology, a workload generator, an external acknowledgement ledger, failure-event recording, and a record verifier.

The Lab provides independent evidence to evaluate product observations. It does not contain or execute RecoveryGuard product implementation.

## 2. Architecture

```mermaid
flowchart TB
    subgraph Lab["RecoveryGuard Lab"]
      C[Docker Compose]
      K1[Kafka broker/controller 1]
      K2[Kafka broker/controller 2]
      K3[Kafka broker/controller 3]
      W[Ground-truth workload producer]
      L[(External acknowledgement ledger)]
      F[Failure injector]
      V[Record verifier]
      R[Run manifest and reports]
      C --> K1
      C --> K2
      C --> K3
      W --> K1
      W --> K2
      W --> K3
      W --> L
      F --> K1
      F --> K2
      F --> K3
      L --> V
      K1 --> V
      K2 --> V
      K3 --> V
      V --> R
    end
    P[RecoveryGuard product Observer] -. "separate test integration" .-> K1
    P -.-> K2
    P -.-> K3
```

The product Observer is an external test participant. It is not a Lab dependency. The ground-truth verifier does not consume product verdicts.

## 3. Kafka topology

The Lab has two main local Compose profiles. They use Apache Kafka 4.4.0.

### Three-node combined profile

The default Compose environment runs three nodes. Each node has both broker and controller roles. All three nodes take part in the KRaft controller quorum.

| Property | Value |
|---|---|
| Kafka image | `apache/kafka:4.4.0` |
| Nodes | 3 |
| Process roles | broker and controller on all nodes |
| Controller quorum | 3 voters |
| Default replication factor | 3 |
| Minimum in-sync replicas | 2 |
| Host listeners | PLAINTEXT; published ports are not explicitly loopback-bound |
| Broker log directory | Temporary filesystem |

This profile supports the combined-node scenarios. It is not a production reference architecture.

### Dedicated-controller and six-broker profile

`docker-compose.rg02.yml` runs three controller-only nodes and six broker-only nodes. It separates controller quorum faults from broker faults. RG-02, RG-04, and RG-05 use this profile.

| Property | Value |
|---|---|
| Controllers | 3 controller-only nodes |
| Brokers | 6 broker-only nodes |
| Controller quorum | 3 voters |
| Default replication factor | 3 |
| Minimum in-sync replicas | 2 |
| RG-04 fault | Stop two controller-only nodes; keep all brokers healthy |
| RG-05 fault | Network-isolate replicas; keep broker processes running |
| Host listeners | PLAINTEXT, bound to loopback |

RG-04 is accepted for this local dedicated-controller experiment. It does not prove separate physical hosts or availability zones.

RG-05 is accepted for the controlled network-isolation experiment. It does not prove broker-process, host, or storage failure.

Neither profile models a production security setup, real rack/AZ failure domains, or Strimzi/Kubernetes operation.

## 4. Ground-truth subsystem

The `ground-truth/` Maven module contains:

| Component | Responsibility |
|---|---|
| `WorkloadProducer` | Produces uniquely identified records |
| `DurableEventWriter` | Writes durable event records |
| `EventLedger` | Maintains the append-only run ledger |
| `FailureRecorder` | Records operator-defined failure events |
| `RecordVerifier` | Reads topic records and compares them with the ledger |
| `RunStore` | Creates and loads run manifests and evidence files |
| `GroundTruthCli` | Exposes recorder operations through the command line |

The ledger is stored on the host, outside the Kafka broker containers. It is independent of product storage and verdict code.

## 5. Experiment lifecycle

1. Start the Kafka cluster and run the smoke test.
2. Create a fresh topic with an explicit replication and retention policy.
3. Create a unique experiment run and manifest.
4. Start the ground-truth producer.
5. Record the failure start.
6. Inject the failure using the scenario procedure.
7. Restore the failed component and record the failure end.
8. Wait for the producer to finish.
9. Run the record verifier.
10. Preserve the manifest, ledger, report, logs, and configuration.

A run must not reuse a topic from an earlier experiment. Topic reuse can introduce records that are not part of the current ledger and invalidate the result.

## 6. Independence and trust model

The Lab is the independent test oracle for controlled experiments. It must not use RecoveryGuard's verdict output to decide whether records were preserved.

The ledger records producer intents and outcomes. The verifier compares confirmed acknowledgements with records found in Kafka. Unknown producer outcomes remain explicit.

The ledger hash chain detects certain changes to the ledger. It does not provide cryptographic source authentication or protection against an actor who can rewrite the complete ledger and recompute the chain.

## 7. Current limits

- The current cluster uses combined broker/controller nodes.
- The current cluster uses plaintext listeners.
- Broker data is temporary and is removed when containers are removed.
- RG-00 covers active partition-leader failure in its recorded configuration.
- The current topology does not establish behaviour for every Kafka failure mode.
- The verifier's PASS result is limited to the topic scan and run manifest.
- KRaft quorum health, reassignment correctness, application invariants, and platform orchestration require separate evidence and scenarios.

## 8. Change control

Changes to topology, failure scripts, workload semantics, ledger schema, verifier rules, and run manifest fields must include updated documentation and tests.

Each experiment result must identify the exact topology and configuration used. Do not apply a result from one profile to a different Kafka deployment without additional tests.

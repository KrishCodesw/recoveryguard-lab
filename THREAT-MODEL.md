# RecoveryGuard Lab Threat Model

**Repository:** `recoveryguard-lab` (independent Kafka recovery test environment)
**Status:** Companion to `SECURITY-AUDIT-REPORT.md`
**Date:** Tue Dec 15 2026
**Method:** Cloudflare security-audit threat-model format.

---

## 1. Who can attack

| Actor | Access assumed | Motivation in this Lab |
|---|---|---|
| Local host operator / experiment runner | Runs scripts, creates runs, can read/write `runs/` and `reports/` | Usually trusted; may make mistakes or act carelessly |
| Local host user / process (non-operator) | Reaches `localhost` ports and `0.0.0.0` bound Toxiproxy ports | May read ledger/reports, inject toxics, disrupt Kafka |
| Process inside a Kafka or Toxiproxy container | Reaches other containers on the Compose network via PLAINTEXT | May read/modify inter-broker and controller traffic |
| Compromised build dependency / Docker image | Reaches the Maven build or container registry at image-pull time | May inject malicious code into the shaded JAR or broker container |
| Network attacker on the host LAN | Reaches `0.0.0.0` bound ports (8666-8668) if host firewall permits | May inject faults, disrupt the FAULT listener, DoS |

**Out of scope (deliberately not defended):** Remote internet attackers, production multi-tenancy, privileged container escape, host kernel compromise, physical access to the host. The Lab is a local, disposable test environment; its PLAINTEXT listeners must not be exposed to untrusted networks.

---

## 2. Properties that must hold

These are the security/reliability properties the Lab design intends to preserve. A finding must show that one of these can be violated.

| ID | Property | Rationale |
|---|---|---|
| P-1 | **Ledger append-only integrity** — `events.jsonl` SHA-256 hash chain cannot be extended, truncated, or rewritten without detection by the same-JVM writer | Ground truth depends on an untampered send-intent/outcome record |
| P-2 | **Producer outcome fidelity** — `ACK_CONFIRMED`, `OUTCOME_UNKNOWN`, and `SEND_ERROR` are recorded exactly as the producer observed them; unknown outcomes are never converted to confirmed or rejected | Unknown outcomes must remain unknown (AGENTS.md rule 6) |
| P-3 | **Run directory isolation** — `runId` is path-sanitized (`SAFE_RUN_ID`) and run directories cannot escape the configured output directory | Prevents path traversal and run-to-run contamination |
| P-4 | **Output confinement** — verification reports and evidence bundles are written outside the run directory | Prevents ledger/manifest corruption by report output |
| P-5 | **No consumer-group coupling** — verifier uses manual partition assignment, `enable.auto.commit=false`, no group ID, no offset commit | Verifier does not alter Kafka consumer offsets or group state |
| P-6 | **Fault injection is operator-controlled and reversible** — toxics and container kill/start are initiated by the operator and cleaned up in `finally`/trap blocks | Experiments must leave the topology restorable |
| P-7 | **Producer deadline bounding** — workload and uncertain producers have bounded deadlines; no unbounded blocking | Prevents indefinite hangs during failure scenarios |
| P-8 | **Lab–Product independence** — Lab never imports Product code or consumes Product verdicts | Ground truth stays independent |

---

## 3. Defects the owners want found

A finding must show that an attacker or defect can violate P-1 through P-8. The following are the classes of defects the owners are actively looking for:

1. **Ledger tampering:** A separate process or a path-traversal defect can rewrite `events.jsonl` and recompute the hash chain undetected. (P-1, P-3)
2. **Outcome conversion:** Logic that maps `OUTCOME_UNKNOWN` to `ACKNOWLEDGED` or `NOT_ACKNOWLEDGED`, or drops contradictory outcomes silently. (P-2)
3. **Run directory escape:** A `runId` containing `..`, absolute paths, or Unicode tricks that escapes `outputDirectory`. (P-3)
4. **Report output inside the run directory or on a sensitive host path:** `--report` or `--evidence-bundle` overwrites the ledger or manifest, or an arbitrary host file. (P-4)
5. **Verifier group coupling:** The consumer joins a group, commits offsets, or uses `read_committed` in a way that alters Kafka state. (P-5)
6. **Unrecoverable fault state:** A toxic is added but never removed because cleanup is skipped on exception, or a killed container is never restarted. (P-6)
7. **Unbounded producer block:** Missing or infinite deadlines cause the producer to block forever during a failure. (P-7)
8. **Lab–Product coupling:** Lab code imports Product classes, or the verifier accepts a Product verdict as input. (P-8)
9. **PLAINTEXT exposure:** Traffic between producer/verifier/admin and Kafka (or controller quorum) is readable/modifiable on the host network. (P-1, P-2 indirectly)
10. **Toxiproxy unauthenticated control:** Any process on `localhost` or `0.0.0.0` can add/remove/modify toxics on broker paths. (P-6, P-9)

---

## 4. Defects the owners do NOT act on

These are out of scope for this threat model because the Lab is explicitly a disposable local test environment, not a production system:

- **PLAINTEXT listeners:** Intentional for local testing; documented in README and `docs/architecture.md`. Not treated as a defect to fix within the Lab, but must not be exposed beyond `localhost`.
- **tmpfs / ephemeral broker data:** Intentional; data disappears on container removal by design.
- **No image digest pinning:** Noted in the audit but not treated as a blocking Lab defect; reproducibility is a CI concern.
- **Windows directory fsync limitations:** `FileDurability` skips directory force on Windows; documented in code comments. A platform limitation, not a Lab security defect.
- **Multi-user host confidentiality:** `runs/` permissions rely on host umask; the Lab assumes a single-operator host.

If any of these are to be changed, the change must be a deliberate, documented decision (e.g., adding a TLS profile behind an explicit opt-in flag).

---

## 5. What a finding must show

For a reportable security finding in this repository, the submitter must demonstrate all of the following:

1. **Affected principal/resource:** Identify the Lab component (e.g., `EventLedger`, `RecordVerifier`, `ToxiproxyController`, a Compose service, `runs/<run-id>/`) and the trust boundary crossed.
2. **Property violated:** Map to one or more of P-1 through P-8.
3. **Missing control:** Name the control that is absent or insufficient (e.g., no TLS, no authentication, no path confinement, no cross-process lock).
4. **Impact:** Concrete consequence (e.g., ledger rewritten, unknown outcome converted, report written outside `reports/`, Kafka state altered by verifier).
5. **Fix:** Specific, minimal change to source, Compose file, or script.
6. **Severity:** Critical / High / Medium / Low / Informational.
7. **Confidence:** Confirmed (source-grounded) or needs_validation (fact outside the repository).

Findings that are only primitives (weaknesses needing another defect) must be labeled as such and the required co-defect must be named.

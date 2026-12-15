# RecoveryGuard Lab Security Audit Report

**Repository:** `recoveryguard-lab` (independent Kafka recovery test environment)
**Scope:** Source inspection only. No code executed, no network access, no container/runtime state examined.
**Date:** Tue Dec 15 2026
**Method:** Cloudflare security-audit methodology — unit review approach with attack classes from ATTACK-CLASSES.md.
**Status:** Confirmed findings are grounded in source inspection; `needs_validation` items are facts outside the repository and were not independently verified.

---

## 1. Executive summary

RecoveryGuard Lab is an independent Kafka 4.4.0 KRaft recovery test environment. It is deliberately **not** a production template. The source review found that the application-layer controls are generally well designed for the Lab's stated purpose: isolated PLAINTEXT listeners, append-only SHA-256 hash-chain ledger with OS file locking, run-ID path traversal protection, output-path confinement (verification reports and evidence bundles must be written outside the run directory), manual consumer partition assignment (no consumer group, no offset commit), and bounded producer deadlines.

The dominant security findings are **deployment-level**: PLAINTEXT everywhere (Kafka inter-broker, controller, PLAINTEXT_HOST, Toxiproxy fault listener, Toxiproxy control API), Docker `0.0.0.0` binding for the Toxiproxy control port and fault listeners, tmpfs-backed broker/controller data with world-writable mode `1777`, no resource limits on containers, unpinned Maven plugin versions, and a GitHub Actions checkout pinned only by commit SHA (which is good) but workflows run `docker compose down --volumes` that destroys evidence on container removal. No `SECURITY.md` exists in the Lab repository.

Severity summary: 2 high, 5 medium, 4 low, 3 informational, plus 2 primitives and 5 needs_validation items.

---

## 2. Trust boundaries and attack surface

### 2.1 Trusted principals

| Principal | Role | Trust assumptions |
|---|---|---|
| Lab operator / experiment runner | Executes scenario scripts, creates runs, injects failures, restores topology | Trusted to follow scripts; not adversarial within the threat model |
| Ground-truth CLI (`GroundTruthCli`) | Producer, verifier, failure recorder, ledger | Runs on the host under the operator's user context |
| Kafka broker/controller containers | KRaft cluster, metadata quorum, record storage | PLAINTEXT; no authentication; container image from `apache/kafka:4.4.0` |
| Toxiproxy | Fault injection on the FAULT listener path | Control API reachable on `0.0.0.0:8474`; no auth |
| Host filesystem (`runs/`, `reports/`) | Ledger, manifests, verification reports, evidence bundles | Protected only by host file permissions |
| GitHub Actions CI | Builds, scenario repetitions, evidence upload | Third-party Actions pinned by SHA |

### 2.2 Untrusted / potentially hostile actors

| Actor | Capability assumption |
|---|---|
| Local host user / process | Can read/write `runs/`, `reports/`, `target/`; can reach `localhost:8474`, `localhost:8666-8668`, Kafka PLAINTEXT_HOST ports |
| Process inside a Kafka container | Can reach other containers on the Compose network; PLAINTEXT inter-broker/controller traffic is unauthenticated |
| Process on the host network | Can reach `0.0.0.0` bound Toxiproxy ports 8666-8668 and control API 8474 (per `docker-compose.yml` port mapping) |
| Compromised dependency (Maven / Docker image) | Supply-chain vector; not confirmed in repo |

### 2.3 Trust boundaries crossed

1. **Host operator → Kafka PLAINTEXT_HOST** (`localhost:29092/39092/49092`): no TLS, no SASL, no ACLs. Crosses host→container boundary in plaintext.
2. **Host operator → Toxiproxy control API** (`localhost:8474`): HTTP, no auth, no TLS. Crosses host→container boundary.
3. **Host network → Toxiproxy fault listeners** (`0.0.0.0:8666-8668`): bound to all interfaces, not just loopback. Crosses external-network→container boundary.
4. **Producer client → Kafka** (PLAINTEXT_HOST and FAULT listeners): acks=all, idempotence, no security protocol. Crosses client→broker boundary in plaintext.
5. **Controller quorum → controllers** (CONTROLLER listener `PLAINTEXT://:9093`): intra-cluster metadata replication in plaintext.
6. **Ledger file on host → EventLedger code**: append-only hash chain protected by OS file lock + JVM ReentrantLock. Crosses process boundary; same-JVM lock does not protect against a separate process.
7. **Verifier → Kafka** (manual partition assignment, `read_uncommitted`, no consumer group): crosses client→broker boundary; reads uncommitted records.
8. **Scenario script → Docker** (`docker compose kill/start`): host operator controls container lifecycle via Docker socket.

### 2.4 Attack surface summary

| Surface | Entry points | Protection |
|---|---|---|
| Kafka PLAINTEXT_HOST | 3 host ports | None (PLAINTEXT, no auth) |
| Kafka FAULT listener | 3 host ports via Toxiproxy | None (PLAINTEXT, no auth) |
| Kafka CONTROLLER quorum | internal container port 9093 | None (PLAINTEXT, no auth) |
| Toxiproxy control API | `localhost:8474` | None (HTTP, no auth, no TLS) |
| Toxiproxy fault listeners | `0.0.0.0:8666-8668` | None (bound to all interfaces) |
| Host filesystem (`runs/`) | ledger JSONL, manifests | Host permissions only; ledger hash chain detects tampering within chain |
| Verification report output | `reports/` outside run dir | Path confinement implemented |
| Docker Compose socket | host `docker compose` | Host Docker access |
| Maven dependencies | `ground-truth/pom.xml` | No lockfile; unpinned plugin versions |
| GitHub Actions | `.github/workflows/*.yml` | Actions pinned by full SHA (good) |

---

## 3. Findings

### Finding H-1: PLAINTEXT listeners across the entire Kafka stack (confirmed)

**Affected principal/resource:** All Kafka clients (producer, verifier, admin CLI), KRaft controller quorum, inter-broker replication.

**Crossed boundary:** Client↔broker, broker↔broker, controller↔controller; host↔container on PLAINTEXT_HOST and FAULT listeners.

**Missing control:** TLS encryption and SASL authentication on `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`, `KAFKA_INTER_BROKER_LISTENER_NAME`, and the CONTROLLER listener. All are `PLAINTEXT` in `docker-compose.yml` (lines 10-14) and `docker-compose.rg02.yml` (lines 8, 79).

**Impact:** Credentials, record payloads, metadata, and controller quorum traffic are readable and modifiable by anyone on the host network or inside the Compose network. Man-in-the-middle can inject, replay, or alter producer requests and metadata records. No confidentiality or integrity for data in transit.

**Fix:** Introduce a TLS/SASL profile (e.g., `SSL` + `SASL_PLAINTEXT` or `SASL_SSL`) with operator-managed certificates and JAAS config; keep PLAINTEXT only behind an explicit, documented opt-in flag for local-only disposable testing. Do not expose PLAINTEXT_HOST ports to `0.0.0.0`.

**Severity:** High

**Confidence:** Confirmed

---

### Finding H-2: Toxiproxy control API and fault listeners reachable without authentication and bound to non-loopback interfaces (confirmed)

**Affected principal/resource:** Toxiproxy control API (`localhost:8474`) and fault listeners (`0.0.0.0:8666-8668`), which mediate the Kafka FAULT listener path used by RG-06.

**Crossed boundary:** Host network → container (control API); external network → container (fault listeners via `0.0.0.0` bind).

**Missing control:** Authentication, TLS, and network segmentation on the Toxiproxy control API; `0.0.0.0` bind in `config/toxiproxy.json` (lines 4-17) and `docker-compose.yml` command `-host=0.0.0.0` (line 107).

**Impact:** Any process that can reach the host (including other containers or local users) can add, modify, or remove toxics (latency, bandwidth, timeout) on any Kafka broker path, inject arbitrary network faults, or disrupt the FAULT listener used for RG-06. This directly affects the integrity of the uncertainty experiment and can be used for denial of service against Kafka clients.

**Fix:** Bind Toxiproxy control API to `127.0.0.1` only (`-host=127.0.0.1`), bind fault listeners to `127.0.0.1` in `config/toxiproxy.json`, add an authentication proxy or restrict access to the operator host, and document that Toxiproxy is a lab-only fault-injection tool, not a production component.

**Severity:** High

**Confidence:** Confirmed

---

### Finding M-1: No resource limits on Kafka or Toxiproxy containers (confirmed)

**Affected principal/resource:** All Compose services; host CPU/memory/disk.

**Crossed boundary:** Container → host resource boundary.

**Missing control:** `deploy.resources.limits` / `mem_limit` / `cpus` and `ulimits` in both Compose files. Kafka heap is set to 256m (`KAFKA_HEAP_OPTS`) but no container memory limit, no disk quota beyond tmpfs size, no pids limit.

**Impact:** A misbehaving workload (e.g., runaway producer, large `payloadBytes` up to 1,000,000 bytes in `WorkloadProducer`) or a Toxiproxy latency toxic can exhaust host memory, CPU, or disk, causing denial of service for other workloads or the host itself. tmpfs `size=512m` (combined) / `size=1g` (RG-02) bounds log data but not JVM heap beyond the -Xmx setting or container memory.

**Fix:** Add `deploy.resources.limits` (memory and CPUs) to each service, add `pids_limit`, and consider `mem_swappiness`. Document maximum expected resource consumption per scenario.

**Severity:** Medium

**Confidence:** Confirmed

---

### Finding M-2: tmpfs-backed broker/controller data with mode 1777 (world-writable) (confirmed)

**Affected principal/resource:** Broker log data (`/tmp/kraft-combined-logs`, `/tmp/kraft-controller-logs`, `/tmp/kraft-broker-logs`) and Toxiproxy tmpfs.

**Crossed boundary:** Container processes → shared tmpfs mount.

**Missing control:** Restrictive file mode on tmpfs mounts. All tmpfs mounts use `mode=1777` (e.g., `docker-compose.yml` line 28, `docker-compose.rg02.yml` lines 340, 354, etc.).

**Impact:** Any user or process inside the container (UID 1000 or otherwise) can write to, delete, or replace broker metadata and log data. Because the data is tmpfs (world-writable sticky dir), a compromised container process could corrupt KRaft metadata or replica logs, undermining the integrity of the experiment. World-writable also means any local host user with container exec can tamper.

**Fix:** Use a non-world-writable mode (e.g., `mode=700` or `750`) owned by the Kafka runtime user, or use named volumes with restricted host-side permissions. Document that broker data is ephemeral and lab-only.

**Severity:** Medium

**Confidence:** Confirmed

---

### Finding M-3: EventLedger same-JVM lock does not protect against a separate process rewriting the ledger (confirmed; primitive)

**Affected principal/resource:** `events.jsonl` append-only hash-chain ledger under `runs/<run-id>/`.

**Crossed boundary:** Same-host separate process → ledger file.

**Missing control:** Cross-process atomic append verification; the `JVM_LOCKS` map and `FileLock` only serialize within the same JVM instance. `refreshAppendState` re-reads and re-validates the chain when the file grows, but a concurrent separate process could truncate-and-rewrite between the size check and the append, or replace the file entirely.

**Impact:** An actor with write access to the host `runs/` directory can rewrite the ledger and recompute the hash chain, invalidating the ground-truth evidence. The ledger detects *sequential* tampering within a single writer but not wholesale replacement by an external actor.

**Fix:** Restrict host filesystem permissions on `runs/` to the operator user; consider signing the ledger snapshot with an operator-controlled key stored outside the run directory. This is a primitive (needs a separate file-write defect to exploit).

**Severity:** Medium

**Confidence:** Confirmed

**Primitive:** Yes — requires a separate host file-write defect (e.g., overly permissive directory or a path traversal in run output) to be exploitable.

---

### Finding M-4: Verification reports and evidence bundles written outside run directory but no restriction on absolute host paths (confirmed)

**Affected principal/resource:** `reports/` directory and arbitrary host paths supplied via `--report` / `--evidence-bundle`.

**Crossed boundary:** CLI argument → host filesystem write.

**Missing control:** Allow-list of output directories or confinement to a designated reports root. `RecordVerifier.resolveEvidenceBundlePath` (line 341) and `defaultReportPath` (GroundTruthCli line 204) only reject paths *inside* the run directory; they do not prevent writing to sensitive host locations (e.g., `/etc/...`, `~/.ssh/...`) or path traversal via `..` (normalized but not confined).

**Impact:** A malicious or mistaken operator could overwrite host files outside the intended `reports/` tree. In CI, `GROUND_TRUTH_OUTPUT=/tmp/...` is used, but a local operator can point `--report` anywhere.

**Fix:** Confine `--report` and `--evidence-bundle` to a designated output root (default `reports/`), reject absolute paths outside it, or require an explicit `--allow-absolute-output` flag.

**Severity:** Medium

**Confidence:** Confirmed

---

### Finding L-1: Maven build has no dependency lockfile and unpinned plugin versions (confirmed)

**Affected principal/resource:** `ground-truth/build` and the shaded `GroundTruthCli` JAR.

**Crossed boundary:** Maven repository → build artifact.

**Missing control:** `mvn` dependency lockfile (e.g., `maven-lockfile` or `lock` in `.mvn/extensions.xml`) and pinned versions for `maven-compiler-plugin`, `maven-surefire-plugin`, `maven-shade-plugin`. Only direct dependency versions are pinned (`kafka-clients 4.4.0`, `jackson-databind 2.23.0`, `junit-jupiter 6.1.3`, `lz4-java 1.11.4`). Plugin versions are pinned in pom.xml (3.14.1, 3.5.4, 3.6.1) but transitive dependencies of those plugins and Maven itself are not locked.

**Impact:** Dependency confusion or a compromised transitive dependency could be introduced at build time, resulting in a malicious shaded JAR that exfiltrates ledger data or alters verification results. Reproducibility of the build is not guaranteed.

**Fix:** Add a Maven lockfile or plugin dependency pinning; verify dependency checksums; consider `maven-enforcer-plugin` with banned dependencies and `dependency:analyze`.

**Severity:** Low

**Confidence:** Confirmed

---

### Finding L-2: Docker image `apache/kafka:4.4.0` and `ghcr.io/shopify/toxiproxy:2.12.0` not pinned by digest (confirmed)

**Affected principal/resource:** Container images used by all Compose services.

**Crossed boundary:** Image registry → container runtime.

**Missing control:** Image digest pinning (`@sha256:...`). `docker-compose.yml` line 3 uses `apache/kafka:4.4.0` (tag only); line 106 uses `ghcr.io/shopify/toxiproxy:2.12.0` (tag only).

**Impact:** Tag mutation (if the registry allows retagging) could introduce a different image without changing the Compose file, undermining reproducibility and possibly introducing malicious code in the Kafka broker or Toxiproxy.

**Fix:** Pin images by digest (`apache/kafka@sha256:...`) and document the digest update process.

**Severity:** Low

**Confidence:** Confirmed

---

### Finding L-3: No `SECURITY.md` in the Lab repository (confirmed)

**Affected principal_resource:** Repository maintainers and contributors; security vulnerability reporting.

**Missing control:** A `SECURITY.md` security policy file (the Product repository has one; the Lab does not).

**Impact:** No documented channel for reporting security vulnerabilities, no disclosure timeline, no statement of supported versions. Security issues may be reported through inappropriate channels or not at all.

**Fix:** Add `SECURITY.md` following the repository's security policy, mirroring the Product's approach but scoped to the Lab's test-environment nature.

**Severity:** Low

**Confidence:** Confirmed

---

### Finding L-4: Scenario scripts store run data under `runs/` and `reports/` with default host permissions (confirmed)

**Affected principal_resource:** Experiment ledgers, manifests, verification reports, evidence bundles on the host.

**Crossed boundary:** Host multi-user boundary.

**Missing control:** Explicit `umask` / directory mode enforcement when creating `runs/<run-id>/`. `RunStore.create` uses `Files.createDirectory` (default host umask). Scripts `mkdir -p` similarly rely on umask.

**Impact:** On a multi-user host, other users may read ledger contents (record IDs, payload hashes, timestamps) and verification reports. While ledger contents are not secrets in the Lab threat model, they are experiment evidence that should be integrity-protected; confidentiality is not guaranteed.

**Fix:** Create run directories with mode `700` (or `750` for a dedicated group) and set a restrictive umask in scenario scripts and `RunStore`.

**Severity:** Low

**Confidence:** Confirmed

---

### Finding I-1: Verifier reads with `isolation.level=read_uncommitted` (confirmed; documented as intentional)

**Affected principal_resource:** Record readback in `RecordVerifier.scanTopic` (line 481).

**Crossed boundary:** Kafka consumer → broker log.

**Missing control:** No additional control required; documented design decision.

**Impact:** The verifier may observe uncommitted records that are later aborted, causing false mismatches against the ledger. This is intentional per the Lab's design (observes all records including in-flight), but it is a security-relevant behavior because it widens the read surface to uncommitted data.

**Fix:** Document explicitly in `RecordVerifier` and the threat model that `read_uncommitted` is intentional for ground-truth observation and that unverified/uncommitted records are treated as observations, not confirmed writes.

**Severity:** Informational

**Confidence:** Confirmed

---

### Finding I-2: `DurableEventWriter` worker thread is a daemon thread (confirmed)

**Affected principal_resource:** Ledger writer process.

**Missing control:** Non-daemon worker thread or JVM shutdown hook to guarantee ledger flush on abrupt process exit.

**Impact:** If the JVM exits abruptly (e.g., `System.exit`, kill -9, container stop), the daemon worker may be terminated mid-batch, losing in-flight ledger entries that were queued but not yet appended to the hash-chain file. Confirmed writes could be lost from the ground-truth ledger.

**Fix:** Make the worker thread non-daemon and/or add a shutdown hook; ensure `close()` is always called via try-with-resources in all CLI paths.

**Severity:** Informational

**Confidence:** Confirmed

---

### Finding I-3: FAULT listener port numbers collide with standard service ports on some host environments (confirmed)

**Affected principal_resource:** Toxiproxy fault listeners on host `8666-8668`.

**Missing control:** Port conflict detection or configurable fault-listener ports.

**Impact:** `8666-8668` may conflict with other services on the operator's host (e.g., other Toxiproxy instances, development services), causing Compose startup failure or unexpected traffic interception. Low severity because it's a local lab port choice.

**Fix:** Document the port range and make it configurable via environment variables.

**Severity:** Informational

**Confidence:** Confirmed

---

## 4. Primitives

Primitives are weaknesses that require another defect to become exploitable. They are recorded here because they are real design limitations but are not standalone findings.

| # | Primitive | Required co-defect to exploit | Current mitigating context |
|---|---|---|---|
| P-1 | EventLedger same-JVM lock only (Finding M-3) | Host process with write access to `runs/<run-id>/events.jsonl` | Ledger is host-local; directory permissions are the co-defect |
| P-2 | No output-directory confinement for `--report`/`--evidence-bundle` (Finding M-4) | Operator error or malicious CLI argument | Paths are validated to not be inside run dir; CI uses `/tmp/...` |
| P-3 | PLAINTEXT Kafka (Finding H-1) | Network attacker on host/Compose network | Lab is local-only, disposable, not exposed externally |
| P-4 | tmpfs mode 1777 (Finding M-2) | Container process or host user with exec access | Containers run as UID 1000; data is ephemeral |

---

## 5. Facts for owners (needs_validation)

The following items are outside the repository and were **not** independently verified during this source-only inspection. Owners should validate them before acting.

1. **Docker socket exposure**: Whether the CI runner or operator host exposes `/var/run/docker.sock` to untrusted workloads (affects Finding H-2 / container escape). Source inspection cannot confirm.
2. **Host network reachability of `0.0.0.0:8666-8668`**: Whether the host firewall or Docker network configuration actually exposes Toxiproxy fault listeners beyond `localhost`. `config/toxiproxy.json` binds `0.0.0.0`, but host egress/ingress policy was not inspected.
3. **Maven transitive dependency integrity**: Whether `kafka-clients 4.4.0`, `jackson-databind 2.23.0`, and their transitive dependencies have known vulnerabilities (e.g., via CVE databases or `mvn dependency:analyze`). Source inspection did not query vulnerability databases.
4. **Docker image digest mutability**: Whether `ghcr.io/shopify/toxiproxy` and Docker Hub `apache/kafka` allow tag retagging (affects Finding L-2). Registry policy was not inspected.
5. **Windows `AccessDeniedException` on directory fsync**: The AGENTS.md notes Windows-specific `AccessDeniedException` forcing a directory in `GroundTruthCliTest` and a `RecordVerifierTest` Windows path-form failure / symbolic-link privilege error. These are build/test-environment issues, not security findings, but they indicate the ledger `forceDirectory` is skipped on Windows (FileDurability lines 22-37), which weakens directory-entry durability on that platform. Validate on the target CI platform.
6. **ShellCheck results**: Whether `shellcheck scripts/*.sh` passes cleanly on this platform; the AGENTS.md requires it but results were not inspected in this audit.
7. **GitHub Actions secret/token exposure**: Whether workflows use `secrets.` for any artifact upload or Docker registry push; inspected workflows use `contents: read` only and upload artifacts without secrets. Confirm no hidden secrets exist.

---

## 6. Recommended next steps

1. **Immediate (this sprint):**
   - Add `SECURITY.md` to the Lab repository.
   - Bind Toxiproxy control API and fault listeners to `127.0.0.1` only (Finding H-2).
   - Add `deploy.resources.limits` (memory/CPU) and `pids_limit` to all Compose services (Finding M-1).
   - Change tmpfs mount mode from `1777` to `700`/`750` (Finding M-2).
   - Pin Docker images by digest (Finding L-2).

2. **Short term:**
   - Add a Maven dependency lockfile and `maven-enforcer-plugin` rules (Finding L-1).
   - Restrict `runs/` directory creation to mode `700` and set a restrictive umask in scenario scripts (Finding L-4).
   - Confine `--report`/`--evidence-bundle` to a designated output root (Finding M-4).
   - Add a shutdown hook / non-daemon worker to `DurableEventWriter` (Finding I-2).

3. **Medium term:**
   - Introduce an optional TLS/SASL profile for Kafka listeners, kept behind an explicit local-testing opt-in (Finding H-1).
   - Cross-sign ledger snapshots with an operator-controlled key stored outside `runs/` (mitigates P-1).
   - Document the trust model and threat model in `THREAT-MODEL.md` (see companion file).

4. **Validation (owners):**
   - Validate the `needs_validation` items in section 5.
   - Re-run `shellcheck scripts/*.sh` and `mvn -f ground-truth/pom.xml clean verify` on the target platform.
   - Confirm Windows directory-fsync behavior (`FileDurability`) does not weaken evidence durability on the CI platform.

---

## Appendix: source references

- `docker-compose.yml` — listeners PLAINTEXT (lines 10-14), Toxiproxy `-host=0.0.0.0` (line 107), tmpfs mode 1777 (line 28), ports 8666-8668 (lines 110-112)
- `docker-compose.rg02.yml` — PLAINTEXT listeners (lines 8, 79), tmpfs mode 1777 (lines 340-388)
- `config/toxiproxy.json` — `0.0.0.0:8666-8668` binds (lines 4-17)
- `ground-truth/pom.xml` — dependency/plugin versions (lines 14-85)
- `EventLedger.java` — JVM_LOCKS same-JVM (line 27), hash chain validation (lines 227-237)
- `DurableEventWriter.java` — daemon worker thread (line 34), queue capacity (line 16)
- `RunStore.java` — SAFE_RUN_ID pattern (line 19), path traversal check (lines 56-58)
- `RecordVerifier.java` — read_uncommitted (line 481), output confinement (lines 271-276, 341-362), manual assignment (line 488)
- `WorkloadProducer.java` — payloadBytes limit 1,000,000 (line 42), deadlines (lines 33-38)
- `AcknowledgementUncertaintyProducer.java` — Toxiproxy integration (lines 57-152), cleanup (lines 271-314)
- `GroundTruthCli.java` — CLI commands, default report path (line 204), output option validation (lines 209-232)
- Scripts `rg-00`, `rg-02`, `rg-04`, `rg-06` — failure injection, Docker container lifecycle, run-ID validation

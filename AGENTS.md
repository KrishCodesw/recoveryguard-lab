# RecoveryGuard Lab engineering instructions

## Purpose

RecoveryGuard Lab is an independent Kafka recovery test and experiment environment. It owns test topologies, producer workloads, controlled failure injection, the acknowledgement ledger, record readback, and ground-truth verdicts.

The Product and Lab are separate repositories. Lab ground truth must not use Product verdicts. Product code must not import or depend on Lab code, images, packages, or build outputs.

## Hard rules

1. Use one short-lived branch and one pull request for each milestone.
2. Never push directly to `main`. Never merge a pull request.
3. Keep each pull request small and focused. CI must pass before the milestone is ready.
4. Do not mark a scenario complete without its implementation, required repetitions, independent verification, documentation, and retained CI evidence.
5. Do not weaken test assertions. Do not report a simulation as a real failure-domain test.
6. Do not convert unknown outcomes into pass or fail outcomes.
7. Keep ground truth independent of Product code and verdicts.
8. Record unsupported or unavailable data as unavailable. Do not treat it as empty or healthy.
9. Do not commit secrets, broker data, run output, or generated evidence.
10. Do not run destructive storage tests against the shared metadata/data path.
11. If a requirement cannot be met, mark it BLOCKED with the reason, required infrastructure, and owner. Do not use a workaround that weakens the requirement.

## Build and test

Requirements: Java 17, Maven 3.9+, Docker Engine with Docker Compose, Bash, jq, and ShellCheck.

Build and test the ground-truth recorder:

```bash
mvn --batch-mode --no-transfer-progress -f ground-truth/pom.xml clean verify
```

Validate all shell scripts:

```bash
bash -n scripts/*.sh
shellcheck scripts/*.sh
```

Run the three-broker smoke test:

```bash
docker compose up -d --wait --wait-timeout 240
bash scripts/smoke-test.sh
docker compose down --volumes --remove-orphans
```

Run scenario workflows through GitHub Actions. Preserve all evidence, including failed and inconclusive runs.

## Repository map

- `docker-compose.yml`: three-broker combined KRaft profile and Toxiproxy.
- `docker-compose.rg02.yml`: six-broker reassignment profile.
- `ground-truth/`: independent producer, event ledger, and record verifier.
- `scripts/`: smoke test and scenario failure injectors.
- `docs/stage-3.6-scenario-specification.md`: scenario requirements, evidence, and status.
- `docs/architecture.md`: Lab architecture and Product boundary.
- `docs/operations.md`: local operations.
- `docs/experiment-record-template.md`: experiment record format.
- `.github/workflows/ground-truth.yml`: ground-truth module CI.
- `.github/workflows/lab-smoke.yml`: Kafka smoke, ground-truth, ShellCheck, and RG-06 CI.
- `.github/workflows/rg00-experiment.yml`: RG-00 repetitions.
- `.github/workflows/rg01-experiment.yml`: RG-01 repetitions.
- `.github/workflows/rg02-reassignment.yml`: RG-02 reassignment test.
- `.github/workflows/rg05-preflight.yml`: live Kafka 4.4.0 ELR feature and partition-state preflight.
- `.github/workflows/rg05-elr-recovery.yml`: three isolated ELR-aware recovery repetitions.
- `scripts/rg-05-elr-aware-recovery.sh`: ELR candidate capture, network fault injection, recovery, and independent ledger verification.
- `.github/workflows/rg08-observation-gap.yml`: RG-08 repetitions.

## Workflow rules

- Pin every third-party GitHub Action to a full commit SHA. Keep the release tag in a comment.
- Every workflow must define a concurrency group and a job timeout.
- Every experiment evidence upload must use `if: always()` and `if-no-files-found: error`.
- Keep the Product and Lab independent.
- Do not mark a scenario complete because its workflow is green. Check its acceptance criteria and independent evidence.

## Pull request workflow

1. Read this file and the relevant scenario specification.
2. Verify the current implementation and CI evidence.
3. Create one short-lived branch from current `main`.
4. Make only the milestone changes.
5. Run relevant local checks. Do not claim a check passed unless it ran.
6. Open one pull request to `main` with the title supplied by the milestone.
7. State changes, scenario status changes, tests, CI links, known limits, and work not done.
8. Wait for CI. Do not merge. Stop when the pull request is ready for review.

## Completion authority

Use `docs/stage-3.6-scenario-specification.md` as the authority for scenario scope, acceptance criteria, and Lab status. README status must match that specification.

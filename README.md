# Pre-Production Batch Operations & L2 Triage Orchestrator (`batchctl`)

**Author:** Yovanny Cenobio  
**Methodology:** ITIL 4 Continual Improvement & Scrum (Sprint 14)

## Overview
A lightweight, zero-dependency Python 3 + SQLite + `systemd` batch scheduler modeled after enterprise Control-M workflows. Runs on `debian-automation-gateway` (`10.10.10.20`) with centralized logs written to a shared KVM `virtiofs` NAS mount (`/mnt/preprod-nas/logs` -> `/srv/preprod-nas/logs`).

## Operator Commands
* `batchctl run` — Execute the 4-stage pre-production DAG (`JOB-01-INGEST` -> `JOB-02-VALIDATE` -> `JOB-03-LOAD-DB` -> `JOB-04-SIGNOFF`).
* `batchctl status` — View job statuses, return codes (`RC`), timestamps, and operator audit notes.
* `batchctl logs <JOB_ID>` — Inspect centralized NAS logs for a specific job.
* `batchctl rerun <JOB_ID>` — Resume a `FAILED_HOLD` chain from a remediated job with an operator audit trail.
* `batchctl skip <JOB_ID>` — Force-skip a gated job (`SKIPPED`) to unblock downstream execution.
* `batchctl fault "<reason>" | clear` — Inject or clear simulated validation/database authentication faults (`RC=12`).

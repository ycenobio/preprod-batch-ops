# Pre-Production Batch Operations & L2 Triage Orchestrator (`batchctl`)

**Author:** Yovanny Cenobio  
**Methodology:** ITIL 4 Continual Improvement & Scrum (Sprints 14–15)

## Overview
A lightweight, zero-dependency Python 3 + SQLite + `systemd` batch scheduler modeled after enterprise Control-M workflows. Runs on `debian-automation-gateway` (`10.10.10.20` / `192.168.50.2`) with centralized logs written to a shared KVM `virtiofs` NAS mount (`/mnt/preprod-nas/logs` -> `/srv/preprod-nas/logs`) and real-time NAS error telemetry shipped over `UDP/5514` to `dc1` (`192.168.50.10`).

## Operator Commands
* `batchctl run` — Execute the 4-stage pre-production DAG (`JOB-01-INGEST` -> `JOB-02-VALIDATE` -> `JOB-03-LOAD-DB` -> `JOB-04-SIGNOFF`).
* `batchctl status` — View job statuses, return codes (`RC`), timestamps, and operator audit notes.
* `batchctl logs <JOB_ID>` — Inspect centralized NAS logs for a specific job.
* `batchctl rerun <JOB_ID>` — Resume a `FAILED_HOLD` chain from a remediated job with an operator audit trail.
* `batchctl skip <JOB_ID>` — Force-skip a gated job (`SKIPPED`) to unblock downstream execution.
* `batchctl fault "<reason>" | clear` — Inject or clear simulated validation/database authentication faults (`RC=12`).
* `batchctl fault nas "<reason>"` — Inject a simulated NAS mount/I/O outage (`RC=16`) to test SIEM alerting and L2 escalation generation.

## Sprint 15: NAS Telemetry & Automated L2 Escalation Architecture
1. **Detection & Emission (`batchctl.py` + `lib/batchctl_telemetry.py`):** Any real `OSError` writing to `/mnt/preprod-nas/logs` or simulated NAS fault emits a structured JSON payload (`"app": "preprod_batch_ops"`, `"event_type": "BATCHCTL_NAS_ERROR"`) over **UDP/5514** to `dc1` (`192.168.50.10`).
2. **SIEM Correlation (`dc1` `/opt/crime-lake-siem/siem_detector.py`):** Evaluates `BATCHCTL_NAS_ERROR` events under rule `BATCH_NAS_FAILURE`, logs a `CRITICAL` alert to `/opt/crime-lake-siem/alerts.log`, and records `L2_ESCALATION_CREATED` as the response action.
3. **Automated L2 Handoff Report (`/opt/crime-lake-siem/incidents/L2_ESC_*.md`):** Generates a structured Markdown escalation ticket assigned to `L2-Storage-and-Batch-Ops` containing the failing `run_id`, `job_id`, NAS path, error code, and step-by-step triage commands (`findmnt`, `dmesg`, `umount -l`, `batchctl rerun`).

## End-to-End Verification Log (Sprint 15)
### 1. Fault Injection & `FAILED_HOLD` (`RC=16`)
```text
=== Batch Run: BATCH-20261228-054328 | Started: 2026-12-28T05:43:28Z | Overall: FAILED_HOLD ===
JOB ID             STATUS             RC    UPDATED (UTC)          NOTE
-------------------------------------------------------------------------------------
JOB-01-INGEST      ENDED_NOT_OK       16    2026-12-28T05:43:28Z   
JOB-02-VALIDATE    BLOCKED_UPSTREAM   -     2026-12-28T05:43:28Z   
JOB-03-LOAD-DB     BLOCKED_UPSTREAM   -     2026-12-28T05:43:28Z   
JOB-04-SIGNOFF     BLOCKED_UPSTREAM   -     2026-12-28T05:43:28Z   
```

### 2. `dc1` SIEM Alert & L2 Escalation Report
```json
{"alert_time": "2026-12-27T10:25:23.230113+00:00", "severity": "CRITICAL", "rule": "BATCH_NAS_FAILURE", "src_ip": "192.168.50.2", "username": "batchctl_svc", "device": "debian", "endpoint": "/mnt/preprod-nas/logs", "detail": "Batch BATCH-20261228-054328 / JOB-01-INGEST NAS error (ESTALE_MOUNT_TIMEOUT): Simulated NAS fault during JOB-01-INGEST: NFS stale handle on /mnt/preprod-nas/logs", "soar_action": "L2_ESCALATION_CREATED:/opt/crime-lake-siem/incidents/L2_ESC_20261227_102523_JOB-01-INGEST.md"}
```

### 3. Operator Recovery (`batchctl rerun JOB-01-INGEST`)
```text
=== Batch Run: BATCH-20261228-054328 | Started: 2026-12-28T05:43:28Z | Overall: COMPLETED_OK ===
JOB ID             STATUS             RC    UPDATED (UTC)          NOTE
-------------------------------------------------------------------------------------
JOB-01-INGEST      ENDED_OK           0     2026-12-28T05:43:53Z   Operator RERUN at 2026-12-28T05:43:52Z
JOB-02-VALIDATE    ENDED_OK           0     2026-12-28T05:43:53Z   
JOB-03-LOAD-DB     ENDED_OK           0     2026-12-28T05:43:53Z   
JOB-04-SIGNOFF     ENDED_OK           0     2026-12-28T05:43:54Z   
```

## Sprint 16: Pre-Flight NAS Watchdog & Closed-Loop Incident Resolution
- **Pre-Flight Watchdog (`check_nas_health()`):** Probes `/mnt/preprod-nas/logs` writability before executing any batch pipeline, failing fast with `WATCHDOG_ERRNO_*` over `UDP/5514` if storage is degraded.
- **Closed-Loop Recovery (`resolve_open_nas_incidents()` + `emit_nas_recovery()`):** When `batchctl rerun <JOB_ID>` succeeds (`COMPLETED_OK`), open `BATCH_NAS_FAILURE` incidents in `itsm_cab.db` are automatically marked `RESOLVED` and a `BATCHCTL_NAS_RECOVERED` event stamps **Section 3: Automated Resolution Closure** onto the active `L2_ESC_*.md` report on `dc1`.

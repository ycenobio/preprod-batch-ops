#!/usr/bin/env python3
import json
import sqlite3
import sys
import time
from datetime import datetime, timezone
import sys as _sys
from pathlib import Path
_sys.path.append('/usr/local/lib')
from batchctl_telemetry import emit_nas_alert, emit_nas_recovery, emit_sla_breach
import os as _os

BASE_DIR = Path("/opt/preprod-batch")
DB_PATH = BASE_DIR / "batch_ops.db"
STORE_DB = BASE_DIR / "preprod_store.db"
NAS_LOGS = Path("/mnt/preprod-nas/logs")
FAULT_FLAG = BASE_DIR / "inject_fault.flag"
HOLD_FLAG = BASE_DIR / "pipeline.hold"

# (job_id, job_name, depends_on, sla_target_ms)
JOBS = [
    ("JOB-01-INGEST", "Extract Pre-Prod Feed", None, 1500),
    ("JOB-02-VALIDATE", "Schema & Null Threshold Check", "JOB-01-INGEST", 1000),
    ("JOB-03-LOAD-DB", "Upsert Pre-Prod Datastore", "JOB-02-VALIDATE", 2000),
    ("JOB-04-SIGNOFF", "Environment Readiness Sign-Off", "JOB-03-LOAD-DB", 1000),
]

ITSM_DB = Path("/home/yovanny/projects/itil-cab/itsm_cab.db")

def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def check_nas_health(run_id: str, job_id: str = "PREFLIGHT-WATCHDOG") -> bool:
    probe_file = NAS_LOGS / ".nas_health_probe"
    try:
        if not NAS_LOGS.exists() or not _os.access(NAS_LOGS, _os.W_OK):
            raise OSError(13, "NAS directory missing or not writable", str(NAS_LOGS))
        probe_file.write_text(utc_now(), encoding="utf-8")
        probe_file.unlink(missing_ok=True)
        return True
    except OSError as exc:
        emit_nas_alert(
            run_id=run_id,
            job_id=job_id,
            nas_path=str(NAS_LOGS),
            error_code=f"WATCHDOG_ERRNO_{exc.errno or 'EIO'}",
            detail=f"Pre-flight NAS health check failed: {exc.strerror}",
            severity="CRITICAL",
        )
        return False

def resolve_open_nas_incidents(run_id: str, job_id: str) -> list[str]:
    if not ITSM_DB.exists():
        return []
    conn = sqlite3.connect(ITSM_DB)
    cur = conn.cursor()
    cur.execute("""
        SELECT incident_id FROM incidents
        WHERE status = 'OPEN' AND TRIM(source_rule, '"') = 'BATCH_NAS_FAILURE'
    """)
    rows = [r[0] for r in cur.fetchall()]
    if rows:
        cur.execute("""
            UPDATE incidents
            SET status = 'RESOLVED',
                resolved_at = CURRENT_TIMESTAMP,
                summary = summary || ' [AUTO-RESOLVED via ' || ? || ' rerun of ' || ? || ']'
            WHERE status = 'OPEN' AND TRIM(source_rule, '"') = 'BATCH_NAS_FAILURE'
        """, (run_id, job_id))
        conn.commit()
    conn.close()
    return rows

def init_db() -> sqlite3.Connection:
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS batch_runs (
            run_id TEXT PRIMARY KEY,
            started_at TEXT NOT NULL,
            status TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS job_executions (
            run_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            job_name TEXT NOT NULL,
            depends_on TEXT,
            status TEXT NOT NULL,
            exit_code INTEGER,
            updated_at TEXT NOT NULL,
            log_file TEXT NOT NULL,
            operator_note TEXT DEFAULT '',
            started_at TEXT,
            finished_at TEXT,
            duration_ms INTEGER,
            sla_target_ms INTEGER,
            sla_breached INTEGER DEFAULT 0,
            PRIMARY KEY (run_id, job_id)
        )
    """)
    existing_cols = {row[1] for row in conn.execute("PRAGMA table_info(job_executions)")}
    migrations = {
        "started_at": "TEXT",
        "finished_at": "TEXT",
        "duration_ms": "INTEGER",
        "sla_target_ms": "INTEGER",
        "sla_breached": "INTEGER DEFAULT 0",
    }
    for col, col_type in migrations.items():
        if col not in existing_cols:
            conn.execute(f"ALTER TABLE job_executions ADD COLUMN {col} {col_type}")
    conn.commit()
    return conn

def log_job(log_path: Path, level: str, msg: str, run_id: str = "UNKNOWN", job_id: str = "UNKNOWN") -> None:
    line = f"[{utc_now()}] [{level}] {msg}\n"
    try:
        if not NAS_LOGS.exists():
            raise OSError(2, "NAS mount path unavailable", str(NAS_LOGS))
        with log_path.open("a", encoding="utf-8") as fh:
            fh.write(line)
    except OSError as exc:
        emit_nas_alert(
            run_id=run_id,
            job_id=job_id,
            nas_path=str(log_path),
            error_code=f"NAS_IO_ERRNO_{exc.errno or 'ESTALE'}",
            detail=f"NAS write failure ({exc.strerror}): {msg}",
            severity="CRITICAL",
        )
        raise

def execute_single_job(job_id: str, run_id: str, log_path: Path) -> tuple[bool, int]:
    try:
        if FAULT_FLAG.exists() and FAULT_FLAG.read_text(encoding="utf-8").startswith("NAS:"):
            reason = FAULT_FLAG.read_text(encoding="utf-8").split(":", 1)[1].strip()
            emit_nas_alert(
                run_id=run_id,
                job_id=job_id,
                nas_path=str(NAS_LOGS),
                error_code="ESTALE_MOUNT_TIMEOUT",
                detail=f"Simulated NAS fault during {job_id}: {reason}",
                severity="CRITICAL",
            )
            return False, 16
        log_job(log_path, "INFO", f"Starting {job_id} for {run_id}", run_id=run_id, job_id=job_id)
    except OSError:
        return False, 16
    time.sleep(0.3)
    feed_file = BASE_DIR / "staging_feed.json"

    if job_id == "JOB-01-INGEST":
        records = [
            {"txn_id": f"{run_id}-001", "env": "PREPROD", "status": "READY", "amount": 1250.00},
            {"txn_id": f"{run_id}-002", "env": "PREPROD", "status": "READY", "amount": 840.50},
            {"txn_id": f"{run_id}-003", "env": "PREPROD", "status": "READY", "amount": 3100.00},
        ]
        feed_file.write_text(json.dumps(records, indent=2), encoding="utf-8")
        log_job(log_path, "INFO", f"Ingested {len(records)} records into {feed_file}", run_id=run_id, job_id=job_id)
        return True, 0

    if job_id == "JOB-02-VALIDATE":
        if FAULT_FLAG.exists():
            raw_fault = FAULT_FLAG.read_text(encoding="utf-8").strip()
            if raw_fault.startswith("SLA:"):
                delay_ms = int(raw_fault.split(":", 1)[1].strip())
                log_job(log_path, "WARN", f"Injecting simulated latency ({delay_ms}ms) in {job_id}", run_id=run_id, job_id=job_id)
                time.sleep(delay_ms / 1000.0)
            else:
                reason = raw_fault or "Simulated schema/auth validation error"
                log_job(log_path, "ERROR", f"Validation failed (RC=12): {reason}", run_id=run_id, job_id=job_id)
                return False, 12
        if not feed_file.exists():
            log_job(log_path, "ERROR", "Missing staging_feed.json (RC=8)", run_id=run_id, job_id=job_id)
            return False, 8
        records = json.loads(feed_file.read_text(encoding="utf-8"))
        log_job(log_path, "INFO", f"Validated {len(records)} records (0 nulls, schema OK)", run_id=run_id, job_id=job_id)
        return True, 0

    if job_id == "JOB-03-LOAD-DB":
        records = json.loads(feed_file.read_text(encoding="utf-8")) if feed_file.exists() else []
        sconn = sqlite3.connect(STORE_DB)
        sconn.execute("CREATE TABLE IF NOT EXISTS preprod_txns (txn_id TEXT PRIMARY KEY, run_id TEXT, amount REAL, loaded_at TEXT)")
        for r in records:
            sconn.execute(
                "INSERT OR REPLACE INTO preprod_txns VALUES (?, ?, ?, ?)",
                (r["txn_id"], run_id, r["amount"], utc_now()),
            )
        sconn.commit()
        sconn.close()
        log_job(log_path, "INFO", f"Committed {len(records)} rows to {STORE_DB}", run_id=run_id, job_id=job_id)
        return True, 0

    if job_id == "JOB-04-SIGNOFF":
        log_job(log_path, "INFO", f"Pre-production batch {run_id} passed SLA gate -> READY FOR RELEASE", run_id=run_id, job_id=job_id)
        return True, 0

    return False, 1

def get_latest_run_id(conn: sqlite3.Connection) -> str | None:
    row = conn.execute("SELECT run_id FROM batch_runs ORDER BY started_at DESC LIMIT 1").fetchone()
    return row[0] if row else None

def check_scheduled_hold(conn: sqlite3.Connection) -> str | None:
    if HOLD_FLAG.exists():
        reason = HOLD_FLAG.read_text(encoding="utf-8").strip() or "Manual pipeline.hold flag present"
        return f"HOLD_FLAG: {reason}"
    row = conn.execute(
        "SELECT run_id, status FROM batch_runs WHERE status IN ('FAILED_HOLD', 'RUNNING') ORDER BY started_at DESC LIMIT 1"
    ).fetchone()
    if row:
        return f"PRIOR_BATCH_{row[1]}: {row[0]} requires operator intervention"
    return None

def run_pipeline(conn: sqlite3.Connection, run_id: str) -> int:
    if not check_nas_health(run_id):
        conn.execute("UPDATE batch_runs SET status='FAILED_HOLD' WHERE run_id=?", (run_id,))
        conn.commit()
        return 1
    blocked = False
    for job_id, job_name, dep, sla_target_ms in JOBS:
        row = conn.execute("SELECT status FROM job_executions WHERE run_id=? AND job_id=?", (run_id, job_id)).fetchone()
        cur_status = row[0] if row else "PENDING"
        if cur_status in ("ENDED_OK", "SKIPPED"):
            continue
        log_path = NAS_LOGS / f"{run_id}_{job_id}.log"
        if blocked:
            conn.execute(
                "UPDATE job_executions SET status='BLOCKED_UPSTREAM', updated_at=? WHERE run_id=? AND job_id=?",
                (utc_now(), run_id, job_id),
            )
            continue

        job_started_at = utc_now()
        t0 = time.monotonic()
        ok, rc = execute_single_job(job_id, run_id, log_path)
        duration_ms = int((time.monotonic() - t0) * 1000)
        job_finished_at = utc_now()
        sla_breached = 1 if duration_ms > sla_target_ms else 0

        if sla_breached:
            detail = f"{job_id} exceeded SLA ({duration_ms}ms > {sla_target_ms}ms) in {run_id}"
            try:
                log_job(log_path, "WARN", f"SLA BREACH: {detail}", run_id=run_id, job_id=job_id)
            except OSError:
                pass
            emit_sla_breach(
                run_id=run_id,
                job_id=job_id,
                duration_ms=duration_ms,
                sla_target_ms=sla_target_ms,
                detail=detail,
                severity="MEDIUM",
            )

        new_status = "ENDED_OK" if ok else "ENDED_NOT_OK"
        conn.execute(
            """
            UPDATE job_executions
            SET status=?, exit_code=?, updated_at=?, started_at=?, finished_at=?,
                duration_ms=?, sla_target_ms=?, sla_breached=?
            WHERE run_id=? AND job_id=?
            """,
            (
                new_status, rc, job_finished_at, job_started_at, job_finished_at,
                duration_ms, sla_target_ms, sla_breached, run_id, job_id,
            ),
        )
        if not ok:
            blocked = True
    overall = "FAILED_HOLD" if blocked else "COMPLETED_OK"
    conn.execute("UPDATE batch_runs SET status=? WHERE run_id=?", (overall, run_id))
    conn.commit()
    return 1 if blocked else 0

def cmd_run(conn: sqlite3.Connection, scheduled: bool = False) -> int:
    if scheduled:
        hold_reason = check_scheduled_hold(conn)
        if hold_reason:
            print(f"[HOLD GUARDRAIL] Scheduled run suppressed -> {hold_reason}")
            return 0
    run_id = f"BATCH-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    now = utc_now()
    conn.execute("INSERT INTO batch_runs VALUES (?, ?, 'RUNNING')", (run_id, now))
    for job_id, job_name, dep, sla_target_ms in JOBS:
        log_path = str(NAS_LOGS / f"{run_id}_{job_id}.log")
        conn.execute(
            """
            INSERT INTO job_executions (
                run_id, job_id, job_name, depends_on, status, exit_code,
                updated_at, log_file, operator_note, sla_target_ms, sla_breached
            ) VALUES (?, ?, ?, ?, 'PENDING', NULL, ?, ?, '', ?, 0)
            """,
            (run_id, job_id, job_name, dep, now, log_path, sla_target_ms),
        )
    conn.commit()
    rc = run_pipeline(conn, run_id)
    cmd_status(conn, run_id)
    return rc

def cmd_status(conn: sqlite3.Connection, run_id: str | None = None) -> int:
    target = run_id or get_latest_run_id(conn)
    if not target:
        print("No batch runs recorded yet. Run: batchctl run")
        return 0
    r = conn.execute("SELECT run_id, started_at, status FROM batch_runs WHERE run_id=?", (target,)).fetchone()
    print(f"\n=== Batch Run: {r[0]} | Started: {r[1]} | Overall: {r[2]} ===")
    print(f"{'JOB ID':<18} {'STATUS':<18} {'RC':<5} {'DUR/SLA (ms)':<16} {'UPDATED (UTC)':<22} {'NOTE'}")
    print("-" * 102)
    for row in conn.execute(
        """
        SELECT job_id, status, exit_code, duration_ms, sla_target_ms, sla_breached, updated_at, operator_note
        FROM job_executions WHERE run_id=? ORDER BY rowid
        """,
        (target,),
    ):
        rc_str = str(row[2]) if row[2] is not None else "-"
        dur_str = f"{row[3]}/{row[4]}ms" if row[3] is not None and row[4] is not None else f"-/{row[4] or '-'}ms"
        if row[5]:
            dur_str += "!"
        print(f"{row[0]:<18} {row[1]:<18} {rc_str:<5} {dur_str:<16} {row[6]:<22} {row[7]}")
    return 0

def cmd_rerun(conn: sqlite3.Connection, job_id: str) -> int:
    run_id = get_latest_run_id(conn)
    conn.execute(
        "UPDATE job_executions SET status='PENDING', operator_note=? WHERE run_id=? AND job_id=?",
        (f"Operator RERUN at {utc_now()}", run_id, job_id),
    )
    conn.commit()
    rc = run_pipeline(conn, run_id)
    if rc == 0:
        closed_ids = resolve_open_nas_incidents(run_id, job_id)
        if closed_ids:
            emit_nas_recovery(
                run_id=run_id,
                job_id=job_id,
                nas_path=str(NAS_LOGS),
                resolved_incidents=closed_ids,
                detail=f"Batch {run_id} recovered via {job_id} rerun; auto-closed {', '.join(closed_ids)}",
            )
            print(f"[+] Auto-resolved ITIL incidents: {', '.join(closed_ids)}")
    cmd_status(conn, run_id)
    return rc

def cmd_skip(conn: sqlite3.Connection, job_id: str) -> int:
    run_id = get_latest_run_id(conn)
    log_path = NAS_LOGS / f"{run_id}_{job_id}.log"
    log_job(log_path, "WARN", f"Operator forced SKIP on {job_id} to bypass gate", run_id=run_id, job_id=job_id)
    conn.execute(
        "UPDATE job_executions SET status='SKIPPED', exit_code=0, updated_at=?, operator_note=? WHERE run_id=? AND job_id=?",
        (utc_now(), f"Operator SKIP at {utc_now()}", run_id, job_id),
    )
    conn.commit()
    rc = run_pipeline(conn, run_id)
    cmd_status(conn, run_id)
    return rc

def cmd_logs(conn: sqlite3.Connection, job_id: str) -> int:
    run_id = get_latest_run_id(conn)
    row = conn.execute("SELECT log_file FROM job_executions WHERE run_id=? AND job_id=?", (run_id, job_id)).fetchone()
    if not row:
        print(f"Job {job_id} not found in {run_id}")
        return 1
    print(f"=== {row[0]} ===")
    print(Path(row[0]).read_text(encoding="utf-8").strip())
    return 0

def main() -> int:
    conn = init_db()
    args = sys.argv[1:]
    if not args or args[0] == "status":
        return cmd_status(conn)
    if args[0] == "run":
        scheduled = "--scheduled" in args[1:]
        return cmd_run(conn, scheduled=scheduled)
    if args[0] == "rerun" and len(args) == 2:
        return cmd_rerun(conn, args[1])
    if args[0] == "skip" and len(args) == 2:
        return cmd_skip(conn, args[1])
    if args[0] == "logs" and len(args) == 2:
        return cmd_logs(conn, args[1])
    if args[0] == "hold":
        if len(args) >= 2 and args[1] == "clear":
            HOLD_FLAG.unlink(missing_ok=True)
            print("[+] Pipeline hold cleared.")
            return 0
        reason = " ".join(args[1:]) if len(args) > 1 else "Maintenance window / change freeze"
        HOLD_FLAG.write_text(reason, encoding="utf-8")
        print(f"[!] Armed pipeline hold: {reason}")
        return 0
    if args[0] == "fault":
        if len(args) >= 2 and args[1] == "clear":
            FAULT_FLAG.unlink(missing_ok=True)
            print("[+] Fault flag cleared.")
            return 0
        if len(args) >= 2 and args[1] == "nas":
            reason = " ".join(args[2:]) if len(args) > 2 else "Stale NFS/SMB file handle on /mnt/preprod-nas/logs (RC=16)"
            msg = f"NAS: {reason}"
        elif len(args) >= 2 and args[1] == "sla":
            delay_ms = args[2] if len(args) > 2 else "1300"
            msg = f"SLA: {delay_ms}"
        else:
            msg = " ".join(args[1:]) if len(args) > 1 else "Aerospike/DB auth token expired (RC=12)"
        FAULT_FLAG.write_text(msg, encoding="utf-8")
        print(f"[!] Armed fault injection: {msg}")
        return 0
    print("Usage: batchctl [run [--scheduled] | status | rerun <JOB_ID> | skip <JOB_ID> | logs <JOB_ID> | hold <msg|clear> | fault <nas|sla|msg|clear>]")
    return 1

if __name__ == "__main__":
    sys.exit(main())

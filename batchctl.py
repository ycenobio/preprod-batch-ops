#!/usr/bin/env python3
import json
import sqlite3
import sys
import time
from datetime import datetime, timezone
import sys as _sys
from pathlib import Path
_sys.path.append('/usr/local/lib')
from batchctl_telemetry import emit_nas_alert, emit_nas_recovery
import os as _os

BASE_DIR = Path("/opt/preprod-batch")
DB_PATH = BASE_DIR / "batch_ops.db"
STORE_DB = BASE_DIR / "preprod_store.db"
NAS_LOGS = Path("/mnt/preprod-nas/logs")
FAULT_FLAG = BASE_DIR / "inject_fault.flag"

JOBS = [
    ("JOB-01-INGEST", "Extract Pre-Prod Feed", None),
    ("JOB-02-VALIDATE", "Schema & Null Threshold Check", "JOB-01-INGEST"),
    ("JOB-03-LOAD-DB", "Upsert Pre-Prod Datastore", "JOB-02-VALIDATE"),
    ("JOB-04-SIGNOFF", "Environment Readiness Sign-Off", "JOB-03-LOAD-DB"),
]

ITSM_DB = Path("/home/yovanny/projects/itil-cab/itsm_cab.db")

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

def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def init_db() -> sqlite3.Connection:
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
            PRIMARY KEY (run_id, job_id)
        )
    """)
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
        log_job(log_path, "INFO", f"Ingested {len(records)} records into {feed_file}")
        return True, 0

    if job_id == "JOB-02-VALIDATE":
        if FAULT_FLAG.exists():
            reason = FAULT_FLAG.read_text(encoding="utf-8").strip() or "Simulated schema/auth validation error"
            log_job(log_path, "ERROR", f"Validation failed (RC=12): {reason}")
            return False, 12
        if not feed_file.exists():
            log_job(log_path, "ERROR", "Missing staging_feed.json (RC=8)")
            return False, 8
        records = json.loads(feed_file.read_text(encoding="utf-8"))
        log_job(log_path, "INFO", f"Validated {len(records)} records (0 nulls, schema OK)")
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
        log_job(log_path, "INFO", f"Committed {len(records)} rows to {STORE_DB}")
        return True, 0

    if job_id == "JOB-04-SIGNOFF":
        log_job(log_path, "INFO", f"Pre-production batch {run_id} passed SLA gate -> READY FOR RELEASE")
        return True, 0

    return False, 1

def get_latest_run_id(conn: sqlite3.Connection) -> str | None:
    row = conn.execute("SELECT run_id FROM batch_runs ORDER BY started_at DESC LIMIT 1").fetchone()
    return row[0] if row else None

def run_pipeline(conn: sqlite3.Connection, run_id: str) -> int:
    if not check_nas_health(run_id):
        conn.execute("UPDATE batch_runs SET status='FAILED_HOLD' WHERE run_id=?", (run_id,))
        conn.commit()
        return 1
    blocked = False
    for job_id, job_name, dep in JOBS:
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
        ok, rc = execute_single_job(job_id, run_id, log_path)
        new_status = "ENDED_OK" if ok else "ENDED_NOT_OK"
        conn.execute(
            "UPDATE job_executions SET status=?, exit_code=?, updated_at=? WHERE run_id=? AND job_id=?",
            (new_status, rc, utc_now(), run_id, job_id),
        )
        if not ok:
            blocked = True
    overall = "FAILED_HOLD" if blocked else "COMPLETED_OK"
    conn.execute("UPDATE batch_runs SET status=? WHERE run_id=?", (overall, run_id))
    conn.commit()
    return 1 if blocked else 0

def cmd_run(conn: sqlite3.Connection) -> int:
    run_id = f"BATCH-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    now = utc_now()
    conn.execute("INSERT INTO batch_runs VALUES (?, ?, 'RUNNING')", (run_id, now))
    for job_id, job_name, dep in JOBS:
        log_path = str(NAS_LOGS / f"{run_id}_{job_id}.log")
        conn.execute(
            "INSERT INTO job_executions VALUES (?, ?, ?, ?, 'PENDING', NULL, ?, ?, '')",
            (run_id, job_id, job_name, dep, now, log_path),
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
    print(f"{'JOB ID':<18} {'STATUS':<18} {'RC':<5} {'UPDATED (UTC)':<22} {'NOTE'}")
    print("-" * 85)
    for row in conn.execute(
        "SELECT job_id, status, exit_code, updated_at, operator_note FROM job_executions WHERE run_id=? ORDER BY rowid",
        (target,),
    ):
        rc_str = str(row[2]) if row[2] is not None else "-"
        print(f"{row[0]:<18} {row[1]:<18} {rc_str:<5} {row[3]:<22} {row[4]}")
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
    log_job(log_path, "WARN", f"Operator forced SKIP on {job_id} to bypass gate")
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
        return cmd_run(conn)
    if args[0] == "rerun" and len(args) == 2:
        return cmd_rerun(conn, args[1])
    if args[0] == "skip" and len(args) == 2:
        return cmd_skip(conn, args[1])
    if args[0] == "logs" and len(args) == 2:
        return cmd_logs(conn, args[1])
    if args[0] == "fault":
        if len(args) >= 2 and args[1] == "clear":
            FAULT_FLAG.unlink(missing_ok=True)
            print("[+] Fault flag cleared.")
            return 0
        if len(args) >= 2 and args[1] == "nas":
            reason = " ".join(args[2:]) if len(args) > 2 else "Stale NFS/SMB file handle on /mnt/preprod-nas/logs (RC=16)"
            msg = f"NAS: {reason}"
        else:
            msg = " ".join(args[1:]) if len(args) > 1 else "Aerospike/DB auth token expired (RC=12)"
        FAULT_FLAG.write_text(msg, encoding="utf-8")
        print(f"[!] Armed fault injection: {msg}")
        return 0
    print("Usage: batchctl [run | status | rerun <JOB_ID> | skip <JOB_ID> | logs <JOB_ID> | fault <msg|clear>]")
    return 1

if __name__ == "__main__":
    sys.exit(main())

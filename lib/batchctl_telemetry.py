#!/usr/bin/env python3
import json
import socket
from datetime import datetime, timezone

SIEM_HOST = "192.168.50.10"
SIEM_PORT = 5514

def get_local_ip() -> str:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect((SIEM_HOST, SIEM_PORT))
            return s.getsockname()[0]
    except Exception:
        return "192.168.50.2"

def emit_nas_alert(
    run_id: str,
    job_id: str,
    nas_path: str,
    error_code: str,
    detail: str,
    severity: str = "HIGH",
) -> None:
    payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "app": "preprod_batch_ops",
        "event_type": "BATCHCTL_NAS_ERROR",
        "host": socket.gethostname(),
        "src_ip": get_local_ip(),
        "username": "batchctl_svc",
        "run_id": run_id,
        "job_id": job_id,
        "endpoint": nas_path,
        "error_code": error_code,
        "severity": severity,
        "detail": detail,
    }
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.sendto((json.dumps(payload) + "\n").encode("utf-8"), (SIEM_HOST, SIEM_PORT))

if __name__ == "__main__":
    emit_nas_alert(
        run_id="BATCH-TEST-001",
        job_id="JOB-01-INGEST",
        nas_path="/mnt/preprod-nas/logs",
        error_code="ESTALE_MOUNT_TIMEOUT",
        detail="Stale file handle / NAS log write failure on /mnt/preprod-nas/logs",
        severity="CRITICAL",
    )
    print("[+] Sent pure JSON BATCHCTL_NAS_ERROR to 192.168.50.10:5514")

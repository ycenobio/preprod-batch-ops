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

def _send_event(payload: dict) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.sendto((json.dumps(payload) + "\n").encode("utf-8"), (SIEM_HOST, SIEM_PORT))

def emit_nas_alert(
    run_id: str,
    job_id: str,
    nas_path: str,
    error_code: str,
    detail: str,
    severity: str = "HIGH",
) -> None:
    _send_event({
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
    })

def emit_nas_recovery(
    run_id: str,
    job_id: str,
    nas_path: str,
    resolved_incidents: list[str],
    detail: str,
) -> None:
    _send_event({
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "app": "preprod_batch_ops",
        "event_type": "BATCHCTL_NAS_RECOVERED",
        "host": socket.gethostname(),
        "src_ip": get_local_ip(),
        "username": "batchctl_svc",
        "run_id": run_id,
        "job_id": job_id,
        "endpoint": nas_path,
        "resolved_incidents": resolved_incidents,
        "severity": "INFO",
        "detail": detail,
    })

def emit_sla_breach(
    run_id: str,
    job_id: str,
    duration_ms: int,
    sla_target_ms: int,
    detail: str,
    severity: str = "MEDIUM",
) -> None:
    _send_event({
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "app": "preprod_batch_ops",
        "event_type": "BATCHCTL_SLA_BREACH",
        "host": socket.gethostname(),
        "src_ip": get_local_ip(),
        "username": "batchctl_svc",
        "run_id": run_id,
        "job_id": job_id,
        "duration_ms": duration_ms,
        "sla_target_ms": sla_target_ms,
        "severity": severity,
        "detail": detail,
    })

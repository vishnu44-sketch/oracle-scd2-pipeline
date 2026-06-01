"""
Helpers to write into AUDIT_DOCTORS_LOAD and BAD_RECORDS_DOCTORS.
"""
from datetime import datetime
from typing import List, Dict, Optional

from src import config
from src.logger import get_logger

log = get_logger()


# ------------------------------------------------------------------
def start_audit_run(conn, file_name: str) -> int:
    """Insert a STARTED row and return the run_id."""
    sql = f"""
        INSERT INTO {config.AUDIT_TABLE} (run_id, file_name, start_time, status)
        VALUES (SEQ_AUDIT_RUN.NEXTVAL, :file_name, :start_time, 'STARTED')
        RETURNING run_id INTO :run_id
    """
    cur = conn.cursor()
    run_id_var = cur.var(int)
    cur.execute(sql, {
        "file_name":  file_name,
        "start_time": datetime.now(),
        "run_id":     run_id_var,
    })
    run_id = run_id_var.getvalue()[0]
    cur.close()
    conn.commit()
    log.info("Audit run started: run_id=%d, file=%s", run_id, file_name)
    return run_id


# ------------------------------------------------------------------
def finish_audit_run(
    conn,
    run_id: int,
    status: str,
    total: int = 0,
    inserted: int = 0,
    updated: int = 0,
    expired: int = 0,
    unchanged: int = 0,
    bad: int = 0,
    error: Optional[str] = None,
) -> None:
    sql = f"""
        UPDATE {config.AUDIT_TABLE}
        SET    end_time          = :end_time,
               status            = :status,
               total_records     = :total,
               inserted_count    = :inserted,
               updated_count     = :updated,
               expired_count     = :expired,
               unchanged_count   = :unchanged,
               bad_records_count = :bad,
               error_message     = :error
        WHERE  run_id = :run_id
    """
    cur = conn.cursor()
    cur.execute(sql, {
        "end_time":  datetime.now(),
        "status":    status,
        "total":     total,
        "inserted":  inserted,
        "updated":   updated,
        "expired":   expired,
        "unchanged": unchanged,
        "bad":       bad,
        "error":     (error or "")[:4000] if error else None,
        "run_id":    run_id,
    })
    cur.close()
    conn.commit()
    log.info("Audit run finished: run_id=%d status=%s", run_id, status)


# ------------------------------------------------------------------
def insert_bad_records(conn, run_id: int, file_name: str, bad: List[Dict]) -> int:
    """Bulk insert into BAD_RECORDS_DOCTORS."""
    if not bad:
        return 0
    sql = f"""
        INSERT INTO {config.BAD_TABLE} (
            bad_id, run_id, file_name, row_number, raw_data, error_reason, loaded_at
        ) VALUES (
            SEQ_BAD_RECORDS.NEXTVAL, :run_id, :file_name, :row_number,
            :raw_data, :error_reason, :loaded_at
        )
    """
    cur = conn.cursor()
    now = datetime.now()
    params = [{
        "run_id":       run_id,
        "file_name":    file_name,
        "row_number":   r["row_number"],
        "raw_data":     r["raw_data"][:3900],
        "error_reason": r["error_reason"][:1000],
        "loaded_at":    now,
    } for r in bad]
    cur.executemany(sql, params)
    n = cur.rowcount
    cur.close()
    log.info("Inserted %d bad record(s)", n)
    return n

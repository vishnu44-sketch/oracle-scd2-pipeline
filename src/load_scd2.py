"""
SCD2 load stage.
For each good record:
  - If doctor_id not in DIM -> INSERT new active row.
  - If doctor_id present but hash differs from current active row
        -> EXPIRE the old row (end_date = now, is_active = 'N')
        -> INSERT a new active row.
  - If hash matches -> do nothing (unchanged).
For doctor_ids missing from the new file but currently active in DIM:
  -> EXPIRE them.
"""
from datetime import datetime
from typing import List, Dict, Tuple

from src import config
from src.logger import get_logger

log = get_logger()


# ------------------------------------------------------------------
def fetch_current_active(conn) -> Dict[str, Dict]:
    """Return a dict of doctor_id -> {doctor_sk, record_hash} for active rows."""
    sql = f"""
        SELECT doctor_id, doctor_sk, record_hash
        FROM   {config.DIM_TABLE}
        WHERE  is_active = 'Y'
    """
    cur = conn.cursor()
    cur.execute(sql)
    out = {row[0]: {"doctor_sk": row[1], "record_hash": row[2]} for row in cur}
    cur.close()
    log.info("Loaded %d currently-active records from DIM", len(out))
    return out


# ------------------------------------------------------------------
def expire_records(conn, doctor_ids: List[str], now: datetime) -> int:
    """Expire current active rows for the given doctor_ids."""
    if not doctor_ids:
        return 0
    sql = f"""
        UPDATE {config.DIM_TABLE}
        SET    end_date   = :end_date,
               is_active  = 'N',
               updated_at = :end_date
        WHERE  doctor_id  = :doctor_id
          AND  is_active  = 'Y'
    """
    cur = conn.cursor()
    params = [{"end_date": now, "doctor_id": did} for did in doctor_ids]
    cur.executemany(sql, params)
    n = cur.rowcount
    cur.close()
    log.info("Expired %d row(s)", n)
    return n


# ------------------------------------------------------------------
def insert_new_versions(conn, records: List[Dict], now: datetime) -> int:
    """Insert new active rows."""
    if not records:
        return 0
    sql = f"""
        INSERT INTO {config.DIM_TABLE} (
            doctor_sk, doctor_id, name, specialization, qualification,
            hospital, city, experience_years, email, phone,
            record_hash, start_date, end_date, is_active,
            created_at, updated_at
        ) VALUES (
            SEQ_DIM_DOCTORS.NEXTVAL, :doctor_id, :name, :specialization, :qualification,
            :hospital, :city, :experience_years, :email, :phone,
            :record_hash, :start_date, NULL, 'Y',
            :start_date, :start_date
        )
    """
    cur = conn.cursor()
    params = [{
        "doctor_id":         r["doctor_id"],
        "name":              r.get("name"),
        "specialization":    r.get("specialization"),
        "qualification":     r.get("qualification"),
        "hospital":          r.get("hospital"),
        "city":              r.get("city"),
        "experience_years":  r.get("experience_years"),
        "email":             r.get("email"),
        "phone":             r.get("phone"),
        "record_hash":       r["record_hash"],
        "start_date":        now,
    } for r in records]
    cur.executemany(sql, params)
    n = cur.rowcount
    cur.close()
    log.info("Inserted %d new active row(s)", n)
    return n


# ------------------------------------------------------------------
def apply_scd2(conn, good_records: List[Dict]) -> Tuple[int, int, int, int]:
    """
    Returns (inserted, updated, expired, unchanged).
    'updated' counts business keys that got a new version (old expired + new inserted).
    'inserted' counts brand-new business keys.
    'expired' counts soft-deletes (doctor disappeared from source).
    """
    now = datetime.now()
    current = fetch_current_active(conn)
    source_ids = {r["doctor_id"] for r in good_records}

    to_insert_new   = []   # brand new doctors
    to_version      = []   # doctors with attribute change
    unchanged_cnt   = 0

    for rec in good_records:
        did = rec["doctor_id"]
        if did not in current:
            to_insert_new.append(rec)
        elif current[did]["record_hash"] != rec["record_hash"]:
            to_version.append(rec)
        else:
            unchanged_cnt += 1

    # doctors in DIM but missing from this file -> expire (soft delete)
    if config.SOFT_DELETE_MISSING:
        to_soft_delete = [did for did in current.keys() if did not in source_ids]
    else:
        to_soft_delete = []

    log.info(
        "SCD2 plan: %d new, %d changed (version), %d unchanged, %d soft-delete",
        len(to_insert_new), len(to_version), unchanged_cnt, len(to_soft_delete),
    )

    # 1. expire changed doctors
    expired_changed = expire_records(conn, [r["doctor_id"] for r in to_version], now)
    # 2. expire soft-deleted doctors
    expired_deleted = expire_records(conn, to_soft_delete, now)
    # 3. insert new versions for changed + brand-new
    inserted = insert_new_versions(conn, to_insert_new + to_version, now)

    return (
        len(to_insert_new),      # inserted (brand new)
        len(to_version),         # updated  (new version)
        expired_deleted,         # expired  (soft-deletes only)
        unchanged_cnt,           # unchanged
    )

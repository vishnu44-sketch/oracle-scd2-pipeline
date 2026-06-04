"""
================================================================================
File Name        : load_scd2.py
Description      : SCD Type 2 load stage for the Doctors pipeline.

                   Implements the core change-data-capture logic:
                     - Brand new doctor_id        -> INSERT new active row
                     - Existing, attributes same  -> do nothing (unchanged)
                     - Existing, attributes diff  -> EXPIRE old + INSERT new
                                                     (preserves full history)
                     - Missing from new file      -> EXPIRE (soft-delete)
                                                     (only if SOFT_DELETE_MISSING=Y)

                   Change detection uses MD5 record_hash comparison instead
                   of column-by-column comparison — much faster and cleaner.
Project          : Oracle SCD2 Doctors Pipeline
Author           : Vishnu Sakthivel
Created Date     : 2026-05-25
Last Modified By : Vishnu Sakthivel
Last Modified On : 2026-06-04
Version          : 1.0.0
Team             : Data Engineering
Contact          : vishnusakthivel55@gmail.com
================================================================================
Change Log:
--------------------------------------------------------------------------------
Date         Author              Version    Description
--------------------------------------------------------------------------------
2026-05-25   Vishnu Sakthivel    1.0.0      Initial SCD2 merge logic with
                                            insert / version / expire flows
2026-06-02   Vishnu Sakthivel    1.0.1      Made soft-delete behavior
                                            configurable via SOFT_DELETE_MISSING
                                            for delta vs full-snapshot loads
2026-06-04   Vishnu Sakthivel    1.0.2      Added detailed inline comments
                                            and module header
================================================================================
"""

# ============================================================
# IMPORTS
# ============================================================
# Standard library
from datetime import datetime                # For start/end timestamps in DIM
from typing import List, Dict, Tuple          # For type hints

# Project-internal
from src import config                        # Holds table names + SOFT_DELETE flag
from src.logger import get_logger             # Shared logger

# ============================================================
# LOGGER
# ============================================================
log = get_logger()


# ============================================================
# FUNCTION 1: FETCH CURRENT ACTIVE
# ============================================================
def fetch_current_active(conn) -> Dict[str, Dict]:
    """
    Load all currently-active rows from DIM_DOCTORS into memory.

    Why only active rows (is_active='Y')?
      - For SCD2 change detection we only care about the current
        version of each doctor. Historical rows are ignored.

    Why only doctor_sk + record_hash (not full row)?
      - We only need to compare hashes to detect changes.
      - Loading full columns would waste memory and bandwidth,
        especially for large DIM tables (millions of rows).

    Args:
        conn: Open Oracle DB connection.

    Returns:
        Dict shaped as:
            {
              "D001": {"doctor_sk": 99, "record_hash": "0e34ceb..."},
              "D002": {"doctor_sk": 150, "record_hash": "0ffffb..."},
              ...
            }
        Lookups are O(1) — fast even with millions of doctors.
    """

    # SELECT only the columns we need (business key + technical key + hash).
    # WHERE is_active='Y' filters out historical/expired versions.
    sql = f"""
        SELECT doctor_id, doctor_sk, record_hash
        FROM   {config.DIM_TABLE}
        WHERE  is_active = 'Y'
    """

    # Open cursor, execute query
    cur = conn.cursor()
    cur.execute(sql)

    # Build the lookup dict in a single pass.
    # Each "row" is a tuple from Oracle: (doctor_id, doctor_sk, record_hash)
    out = {row[0]: {"doctor_sk": row[1], "record_hash": row[2]} for row in cur}

    # Always close the cursor
    cur.close()

    # Log how many active rows we loaded — useful for debugging
    log.info("Loaded %d currently-active records from DIM", len(out))

    return out


# ============================================================
# FUNCTION 2: EXPIRE RECORDS
# ============================================================
def expire_records(conn, doctor_ids: List[str], now: datetime) -> int:
    """
    "Expire" (soft-delete) the currently active rows for given doctor_ids.

    Expiring means:
      - end_date  = now      (closes the validity window)
      - is_active = 'N'      (marks as historical)
      - updated_at = now     (audit trail)

    Used in two scenarios:
      1. Versioning - when a doctor's attributes change, the old row
         is expired and a new active row is inserted (in insert_new_versions).
      2. Soft-delete - when a doctor disappears from the source file
         (only if SOFT_DELETE_MISSING=Y in config).

    Args:
        conn       : Open Oracle DB connection.
        doctor_ids : List of business keys whose active rows to expire.
        now        : Timestamp to use as end_date (single value for all).

    Returns:
        Number of rows actually updated.
    """

    # Early exit: nothing to do
    if not doctor_ids:
        return 0

    # UPDATE only the CURRENT active row for each doctor_id.
    # Older (already expired) rows are NOT touched.
    sql = f"""
        UPDATE {config.DIM_TABLE}
        SET    end_date   = :end_date,
               is_active  = 'N',
               updated_at = :end_date
        WHERE  doctor_id  = :doctor_id
          AND  is_active  = 'Y'
    """

    # Open cursor
    cur = conn.cursor()

    # Build parameter list: one dict per doctor_id.
    # All share the same `now` timestamp.
    params = [{"end_date": now, "doctor_id": did} for did in doctor_ids]

    # executemany() runs the UPDATE in a single batch — much faster than
    # calling execute() per row, especially for thousands of expires.
    cur.executemany(sql, params)

    # Total rows affected across the batch
    n = cur.rowcount

    cur.close()
    log.info("Expired %d row(s)", n)
    return n


# ============================================================
# FUNCTION 3: INSERT NEW VERSIONS
# ============================================================
def insert_new_versions(conn, records: List[Dict], now: datetime) -> int:
    """
    Insert brand-new active rows into DIM_DOCTORS.

    Used for both:
      1. Brand-new doctors (doctor_id not in DIM at all)
      2. New versions of changed doctors (old row already expired
         by expire_records before this call)

    The new row carries:
      - start_date = now    (this version is valid from now onwards)
      - end_date   = NULL   (still active, not yet expired)
      - is_active  = 'Y'    (current version flag)

    Args:
        conn    : Open Oracle DB connection.
        records : List of validated row dicts (each with record_hash attached).
        now     : Timestamp to use as start_date / created_at.

    Returns:
        Number of rows actually inserted.
    """

    # Early exit if no records to insert
    if not records:
        return 0

    # INSERT statement with surrogate key from sequence.
    # SEQ_DIM_DOCTORS.NEXTVAL gives a unique doctor_sk for each new row.
    # end_date is NULL (current/active), is_active is 'Y'.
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

    # Open cursor
    cur = conn.cursor()

    # Build the parameter list — one dict per record.
    # .get() is used so missing keys default to None (safe for Oracle NULL).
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
        "record_hash":       r["record_hash"],     # Required, no default
        "start_date":        now,                   # Same timestamp for all
    } for r in records]

    # Bulk INSERT in one round-trip
    cur.executemany(sql, params)

    # Number of rows actually inserted
    n = cur.rowcount

    cur.close()
    log.info("Inserted %d new active row(s)", n)
    return n


# ============================================================
# FUNCTION 4: APPLY SCD2 (orchestrator)
# ============================================================
def apply_scd2(conn, good_records: List[Dict]) -> Tuple[int, int, int, int]:
    """
    Main SCD2 entry point. Orchestrates the full merge logic:

      1. Load current DIM state into memory
      2. Compare each incoming record against current state
      3. Categorize each as: new / version / unchanged
      4. Optionally identify soft-deletes (missing from file)
      5. Apply changes in correct order:
           a. EXPIRE rows that need versioning
           b. EXPIRE rows for soft-delete
           c. INSERT new active rows (brand-new + new versions)

    Args:
        conn         : Open Oracle DB connection.
        good_records : List of validated rows from extract.py (each
                       already has record_hash attached).

    Returns:
        Tuple (inserted, updated, expired, unchanged) where:
          inserted   = brand-new doctors added
          updated    = existing doctors that got a new SCD2 version
          expired    = soft-deleted doctors (missing from source)
          unchanged  = doctors with no changes detected
    """

    # ------------------------------------------------------------------
    # STEP 1: Single timestamp for the entire operation
    # ------------------------------------------------------------------
    # Using one `now` ensures every row in this batch has matching
    # end_date / start_date. This avoids gaps or overlaps in history.
    now = datetime.now()

    # ------------------------------------------------------------------
    # STEP 2: Load current active state from DIM
    # ------------------------------------------------------------------
    # current = {doctor_id: {doctor_sk, record_hash}}
    current = fetch_current_active(conn)

    # Build a set of incoming doctor_ids — used later to find soft-deletes.
    # Set lookups are O(1) (very fast).
    source_ids = {r["doctor_id"] for r in good_records}

    # ------------------------------------------------------------------
    # STEP 3: Categorize each incoming record
    # ------------------------------------------------------------------
    to_insert_new   = []   # Brand new doctors (not in DIM at all)
    to_version      = []   # Existing doctors with attribute changes
    unchanged_cnt   = 0    # Existing doctors with no changes

    for rec in good_records:
        did = rec["doctor_id"]

        if did not in current:
            # Doctor isn't in DIM yet -> brand new
            to_insert_new.append(rec)

        elif current[did]["record_hash"] != rec["record_hash"]:
            # Doctor exists, but hash changed -> something was updated
            # -> Need to version: expire old + insert new
            to_version.append(rec)

        else:
            # Same doctor, same hash -> identical row, no change
            unchanged_cnt += 1

    # ------------------------------------------------------------------
    # STEP 4: Determine soft-deletes (if enabled)
    # ------------------------------------------------------------------
    # Soft-delete = doctor is in DIM but missing from incoming file.
    # Only do this when SOFT_DELETE_MISSING=Y (full-snapshot loads).
    # For delta/incremental loads, leave existing doctors alone.
    if config.SOFT_DELETE_MISSING:
        to_soft_delete = [
            did for did in current.keys()
            if did not in source_ids
        ]
    else:
        # Delta load mode -> do nothing for missing doctors
        to_soft_delete = []

    # Log the plan for visibility / debugging
    log.info(
        "SCD2 plan: %d new, %d changed (version), %d unchanged, %d soft-delete",
        len(to_insert_new), len(to_version), unchanged_cnt, len(to_soft_delete),
    )

    # ------------------------------------------------------------------
    # STEP 5: Apply changes in the correct order
    # ------------------------------------------------------------------
    # Order matters! We must EXPIRE old rows BEFORE inserting new
    # ones for the same doctor_id. Otherwise we'd briefly have TWO
    # active rows for the same doctor_id, violating the SCD2 rule.

    # 5a. Expire the old rows of doctors that changed (versioning)
    expired_changed = expire_records(
        conn,
        [r["doctor_id"] for r in to_version],
        now,
    )

    # 5b. Expire the old rows of soft-deleted doctors
    expired_deleted = expire_records(conn, to_soft_delete, now)

    # 5c. Insert new active rows for both brand-new AND versioned doctors
    inserted = insert_new_versions(conn, to_insert_new + to_version, now)

    # ------------------------------------------------------------------
    # STEP 6: Return the counts to caller (pipeline.py uses these
    # to fill the audit row).
    # ------------------------------------------------------------------
    return (
        len(to_insert_new),      # inserted  = brand-new doctors
        len(to_version),         # updated   = new versions created
        expired_deleted,         # expired   = soft-deletes only
        unchanged_cnt,           # unchanged = no-op count
    )
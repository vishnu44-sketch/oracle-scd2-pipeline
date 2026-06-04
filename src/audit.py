"""
================================================================================
File Name        : audit.py
Description      : Audit and bad-records writer module for the SCD2 Doctors
                   pipeline. Manages three database operations:
                   1. start_audit_run()    - logs pipeline run start
                   2. finish_audit_run()   - logs pipeline run end with stats
                   3. insert_bad_records() - persists rejected records
                   Every pipeline execution creates exactly one audit row and
                   zero or more bad-record rows for traceability.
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
2026-05-25   Vishnu Sakthivel    1.0.0      Initial implementation of audit
                                            and bad-record writers
2026-06-04   Vishnu Sakthivel    1.0.1      Added detailed inline comments
                                            and module header
================================================================================
"""

# ============================================================
# IMPORTS
# ============================================================
# Standard library
from datetime import datetime                # For current timestamp on inserts
from typing import List, Dict, Optional       # For type hints (better IDE help)

# Project-internal modules
from src import config                        # Table names + other settings
from src.logger import get_logger             # Shared logger across the pipeline

# ============================================================
# LOGGER
# ============================================================
# Get a logger instance — writes to console + log file with timestamps
log = get_logger()


# ============================================================
# FUNCTION 1: START AUDIT RUN
# ============================================================
def start_audit_run(conn, file_name: str) -> int:
    """
    Insert a new audit row with status='STARTED' at the beginning of
    each pipeline run, and return the auto-generated run_id.

    This run_id is used by every other step of the pipeline to tie
    bad records, errors, and final stats back to this specific run.

    Args:
        conn      : Open Oracle DB connection
        file_name : Name of the CSV file being processed (for traceability)

    Returns:
        run_id (int) : The newly created audit run identifier
    """

    # SQL statement: insert STARTED row and capture the generated run_id back.
    # SEQ_AUDIT_RUN is an Oracle sequence — gives us a unique number every call.
    # RETURNING ... INTO is Oracle's way of getting the inserted value back.
    sql = f"""
        INSERT INTO {config.AUDIT_TABLE} (run_id, file_name, start_time, status)
        VALUES (SEQ_AUDIT_RUN.NEXTVAL, :file_name, :start_time, 'STARTED')
        RETURNING run_id INTO :run_id
    """

    # Open a cursor — required to execute SQL in oracledb
    cur = conn.cursor()

    # Create an output variable to receive the generated run_id
    run_id_var = cur.var(int)

    # Execute the INSERT with parameter binding (safer than string concatenation)
    cur.execute(sql, {
        "file_name":  file_name,           # File name we're starting to process
        "start_time": datetime.now(),       # Current timestamp = pipeline start
        "run_id":     run_id_var,           # Placeholder to receive new run_id
    })

    # Extract the actual integer value from the output variable
    run_id = run_id_var.getvalue()[0]

    # Always close the cursor to free DB resources
    cur.close()

    # COMMIT immediately — we want this row visible even if the pipeline crashes
    # later. Otherwise we'd lose the trace of "this run started".
    conn.commit()

    # Log success to console + log file
    log.info("Audit run started: run_id=%d, file=%s", run_id, file_name)

    return run_id


# ============================================================
# FUNCTION 2: FINISH AUDIT RUN
# ============================================================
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
    """
    Update the audit row at the end of the pipeline run with final stats.

    Args:
        conn       : Open Oracle DB connection
        run_id     : The audit row to update (returned by start_audit_run)
        status     : Final status — 'SUCCESS' or 'FAILED'
        total      : Total records read from the source file
        inserted   : New records inserted into DIM_DOCTORS
        updated    : Records that got a new SCD2 version (attribute change)
        expired    : Records soft-deleted (missing from new file)
        unchanged  : Records with no changes detected
        bad        : Records rejected by validation
        error      : Optional error message if status='FAILED'

    Returns:
        None
    """

    # SQL statement: update the existing run row with final metrics.
    # We bind every column we care about — counters and timestamps.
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

    # Open cursor for the UPDATE
    cur = conn.cursor()

    # Execute UPDATE with all final stats
    cur.execute(sql, {
        "end_time":  datetime.now(),                              # Now = pipeline end
        "status":    status,                                       # SUCCESS or FAILED
        "total":     total,                                        # Total rows in file
        "inserted":  inserted,                                     # Brand-new records
        "updated":   updated,                                      # New SCD2 versions
        "expired":   expired,                                      # Soft-deletes
        "unchanged": unchanged,                                    # No-change rows
        "bad":       bad,                                          # Rejected rows
        # Truncate error to 4000 chars (Oracle VARCHAR2 limit) if non-empty
        "error":     (error or "")[:4000] if error else None,
        "run_id":    run_id,                                       # Row to update
    })

    # Close cursor and commit so the final state is persisted
    cur.close()
    conn.commit()

    # Log the outcome so we can see it in the log file too
    log.info("Audit run finished: run_id=%d status=%s", run_id, status)


# ============================================================
# FUNCTION 3: INSERT BAD RECORDS
# ============================================================
def insert_bad_records(conn, run_id: int, file_name: str, bad: List[Dict]) -> int:
    """
    Bulk insert rejected records into BAD_RECORDS_DOCTORS.

    A row is considered "bad" if it fails validation (missing required
    fields, invalid email/phone format, duplicate doctor_id within file,
    etc.). Storing these rows lets us audit data quality issues and
    fix them in the source system.

    Args:
        conn      : Open Oracle DB connection
        run_id    : The current pipeline run (foreign key to AUDIT table)
        file_name : Name of the CSV file the bad rows came from
        bad       : List of bad-record dicts with keys
                    {row_number, raw_data, error_reason}

    Returns:
        Number of bad rows actually inserted
    """

    # Early exit: nothing to insert if the bad list is empty
    if not bad:
        return 0

    # Bulk INSERT SQL — runs once but inserts many rows efficiently.
    # SEQ_BAD_RECORDS is an Oracle sequence for the surrogate key.
    sql = f"""
        INSERT INTO {config.BAD_TABLE} (
            bad_id, run_id, file_name, row_number, raw_data, error_reason, loaded_at
        ) VALUES (
            SEQ_BAD_RECORDS.NEXTVAL, :run_id, :file_name, :row_number,
            :raw_data, :error_reason, :loaded_at
        )
    """

    # Open cursor for the bulk insert
    cur = conn.cursor()

    # Use a single "now" timestamp so all bad rows from this run share it
    now = datetime.now()

    # Build a list of parameter dicts — one per bad record.
    # Truncate raw_data and error_reason to fit Oracle VARCHAR2 column sizes.
    params = [{
        "run_id":       run_id,                          # Tie back to this run
        "file_name":    file_name,                       # Source file name
        "row_number":   r["row_number"],                 # Row position in CSV
        "raw_data":     r["raw_data"][:3900],            # Original row content
        "error_reason": r["error_reason"][:1000],        # Why it was rejected
        "loaded_at":    now,                             # Timestamp of insert
    } for r in bad]

    # executemany() is much faster than calling execute() N times.
    # It sends the SQL once and binds all parameter sets in one network round-trip.
    cur.executemany(sql, params)

    # rowcount tells us how many rows were actually inserted
    n = cur.rowcount

    # Clean up the cursor
    cur.close()

    # NOTE: We don't commit here — the caller (pipeline.py) controls the
    # transaction boundary so audit + bad records + SCD2 all commit together.
    log.info("Inserted %d bad record(s)", n)
    return n
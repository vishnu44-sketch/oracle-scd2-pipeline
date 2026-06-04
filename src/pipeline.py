"""
================================================================================
File Name        : pipeline.py
Description      : End-to-end orchestrator for the SCD2 Doctors ETL pipeline.

                   This is the main entry point. It coordinates all stages:
                     1. Locate the newest CSV file in the incoming folder
                     2. Send "STARTED" email notification
                     3. Open Oracle DB connection
                     4. Create audit run row (STARTED)
                     5. Extract + validate CSV rows (good vs bad)
                     6. Insert bad records into BAD_RECORDS table
                     7. Apply SCD Type 2 merge on good records
                     8. Commit transaction
                     9. Finalize audit row (SUCCESS) with statistics
                    10. Send "SUCCESS" email with full stats
                    11. Archive the processed file with timestamp suffix

                   On failure at any step:
                     - DB transaction is rolled back
                     - Audit row is updated to FAILED with error message
                     - "FAILED" email is sent
                     - Exit code 1 returned

                   How to run:
                     python -m src.pipeline   (from project root)
                     OR press F5 in VS Code
Project          : Oracle SCD2 Doctors Pipeline
Author           : Vishnu Sakthivel
Created Date     : 2026-05-25
Last Modified By : Vishnu Sakthivel
Last Modified On : 2026-06-04
Version          : 1.1.0
Team             : Data Engineering
Contact          : vishnusakthivel55@gmail.com
================================================================================
Change Log:
--------------------------------------------------------------------------------
Date         Author              Version    Description
--------------------------------------------------------------------------------
2026-05-25   Vishnu Sakthivel    1.0.0      Initial end-to-end pipeline runner
2026-05-26   Vishnu Sakthivel    1.0.1      Added clean exit when no file
                                            present (no email sent)
2026-05-26   Vishnu Sakthivel    1.0.2      Added Gmail SMTP notification
                                            for STARTED / SUCCESS / FAILED
2026-06-04   Vishnu Sakthivel    1.1.0      Cleaned up archive filename
                                            (YYYY-MM-DD_HH-MM-SS format,
                                            strips old timestamp suffix on
                                            re-runs) + added detailed
                                            inline comments
================================================================================
"""

# ============================================================
# IMPORTS
# ============================================================
# Standard library
import re                                                    # For stripping old timestamps in filename
import shutil                                                 # For moving files between folders
import sys                                                    # For sys.exit() with exit codes
import traceback                                              # For printing full stack trace on errors
from datetime import datetime                                 # For timestamps in archive filename

# Project-internal modules
from src import config                                        # File paths, table names
from src.db import get_connection                             # Opens Oracle DB connection
from src.extract import find_latest_file, extract_and_validate  # CSV read + validate
from src.load_scd2 import apply_scd2                          # SCD2 merge logic
from src.audit import start_audit_run, finish_audit_run, insert_bad_records
from src.logger import get_logger                             # Shared logger
from src.notifier import notify_start, notify_end             # Email alerts

# ============================================================
# LOGGER
# ============================================================
log = get_logger()


# ============================================================
# MAIN PIPELINE FUNCTION
# ============================================================
def run() -> int:
    """
    Main pipeline runner. Coordinates all ETL stages.

    Returns:
        Exit code:
          0 = success (or nothing to process)
          1 = failure
    """

    # Pretty banner in logs so each run is visually separated
    log.info("=" * 60)
    log.info("SCD2 Doctors Pipeline - starting")
    log.info("=" * 60)

    # ----------------------------------------------------------------
    # Initialize trackers that we may need in finally / except blocks.
    # These are set as we progress through the pipeline.
    # ----------------------------------------------------------------
    conn      = None     # Oracle connection (needs explicit close in finally)
    run_id    = None     # Audit run_id (set after start_audit_run succeeds)
    file_path = None     # Source CSV path (set after find_latest_file succeeds)

    try:
        # ============================================================
        # STAGE 1: Locate the newest matching file
        # ============================================================
        file_path = find_latest_file()

        # If no file found, exit cleanly (return 0).
        # This is normal behavior — pipeline can be scheduled to run
        # periodically and silently no-op when there's nothing to process.
        # No email sent in this case (would be spammy).
        if file_path is None:
            log.info("Pipeline exiting cleanly — no file to process")
            return 0

        # ============================================================
        # STAGE 2: Send "STARTED" email
        # ============================================================
        # Sent BEFORE DB connection so recipients know which file triggered
        # this run, even if the DB step later fails.
        notify_start(file_path.name)

        # ============================================================
        # STAGE 3: Open Oracle DB connection
        # ============================================================
        # If this fails (bad credentials, network, listener down), the
        # except block catches it, sends FAILED email, returns 1.
        conn = get_connection()

        # ============================================================
        # STAGE 4: Open audit run row (status=STARTED)
        # ============================================================
        # Inserts and COMMITS a row immediately so we have a trace even
        # if a later stage crashes. Returns the auto-generated run_id.
        run_id = start_audit_run(conn, file_path.name)

        # ============================================================
        # STAGE 5: Extract + validate rows from the CSV
        # ============================================================
        # Returns two lists:
        #   good = passed validation, ready to load (with record_hash)
        #   bad  = rejected (with row_number + reason)
        good, bad = extract_and_validate(file_path)
        total = len(good) + len(bad)

        # ============================================================
        # STAGE 6: Persist bad records to BAD_RECORDS_DOCTORS
        # ============================================================
        # Bulk INSERT, returns count of rows actually inserted.
        bad_count = insert_bad_records(conn, run_id, file_path.name, bad)

        # ============================================================
        # STAGE 7: Apply SCD Type 2 merge on good records
        # ============================================================
        # Returns four counters:
        #   inserted  = brand-new doctors added
        #   updated   = existing doctors with new SCD2 version
        #   expired   = soft-deleted doctors
        #   unchanged = no-change rows
        inserted, updated, expired, unchanged = apply_scd2(conn, good)

        # ============================================================
        # STAGE 8: Commit the database transaction
        # ============================================================
        # Up to this point, all DB writes (bad records, expires, inserts)
        # are uncommitted. One commit here makes them all atomic — either
        # everything succeeds or nothing does.
        conn.commit()

        # ============================================================
        # STAGE 9: Close audit run row (status=SUCCESS) with stats
        # ============================================================
        finish_audit_run(
            conn, run_id,
            status="SUCCESS",
            total=total,
            inserted=inserted,
            updated=updated,
            expired=expired,
            unchanged=unchanged,
            bad=bad_count,
        )

        # ============================================================
        # STAGE 10: Send "SUCCESS" email with full stats
        # ============================================================
        notify_end(
            file_path.name,
            "SUCCESS",
            {"total": total, "inserted": inserted, "updated": updated,
             "expired": expired, "unchanged": unchanged, "bad": bad_count},
        )

        # ============================================================
        # STAGE 11: Archive the processed file
        # ============================================================
        # Move file from incoming/ to archive/ so it won't be re-processed.
        #
        # Filename format: <original_name>__YYYY-MM-DD_HH-MM-SS.<ext>
        # Example: doctors_20260101__2026-06-04_14-57-05.csv
        #
        # Why the regex `re.sub(...)`?
        #   If the same file gets re-processed (rare, but possible during
        #   debugging), we strip any old timestamp suffix first. Without
        #   this, you'd get filenames with stacked timestamps like:
        #     doctors_20260101__2026-06-01_14-57-05__2026-06-04_10-30-22.csv
        #   The regex removes the trailing "__YYYY-MM-DD_HH-MM-SS" if present.

        # Strip any existing timestamp suffix (handles re-runs cleanly)
        clean_stem = re.sub(
            r"__\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}$",   # pattern: __YYYY-MM-DD_HH-MM-SS at end
            "",                                            # replace with empty string
            file_path.stem,                                # file name without extension
        )

        # Current timestamp in human-readable format
        ts = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")

        # Build the new archive filename with double-underscore separator
        # so the original name and the timestamp are visually distinct.
        archive_path = config.ARCHIVE_DIR / f"{clean_stem}__{ts}{file_path.suffix}"

        # Move (rename) the file from incoming/ to archive/
        shutil.move(str(file_path), str(archive_path))
        log.info("Archived to %s", archive_path)

        # ============================================================
        # FINAL: Summary log block
        # ============================================================
        log.info("=" * 60)
        log.info(
            "DONE. total=%d inserted=%d updated=%d expired=%d unchanged=%d bad=%d",
            total, inserted, updated, expired, unchanged, bad_count,
        )
        log.info("=" * 60)

        # Exit code 0 = success
        return 0

    # ================================================================
    # ERROR HANDLING
    # ================================================================
    # Catch ANY exception so we can:
    #   1. Log the full stack trace
    #   2. Rollback the DB transaction (no partial writes)
    #   3. Update audit row to FAILED with the error message
    #   4. Send a FAILED email alert
    #   5. Return exit code 1
    except Exception as e:
        # Build a short error string for logs + email
        err = f"{type(e).__name__}: {e}"

        # Log the error and the full stack trace
        log.error("Pipeline failed: %s", err)
        log.error(traceback.format_exc())

        # Rollback DB if we had a connection
        if conn is not None:
            try:
                # Undo any uncommitted writes (audit row stays because
                # we committed it in start_audit_run).
                conn.rollback()
            except Exception:
                # If rollback itself fails, ignore — we're already failing.
                pass

            # If audit row was created, update it to FAILED
            if run_id is not None:
                try:
                    finish_audit_run(conn, run_id, status="FAILED", error=err)
                except Exception:
                    # Even the audit update can fail — log but don't crash again
                    log.exception("Could not write FAILED audit row")

        # ============================================================
        # Send "FAILED" email regardless of what stage failed
        # ============================================================
        # If file_path was set, include its name in the email;
        # otherwise use "unknown" so recipient still gets the alert.
        notify_end(
            file_path.name if file_path else "unknown",
            "FAILED",
            {},                      # Empty stats — pipeline didn't complete
            error=err,
        )

        # Exit code 1 = failure
        return 1

    # ================================================================
    # CLEANUP
    # ================================================================
    # `finally` runs whether we succeeded or failed.
    # Always close the DB connection if it was opened.
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                # If close fails (e.g. already closed), ignore.
                pass


# ============================================================
# SCRIPT ENTRY POINT
# ============================================================
# Only runs when this file is executed directly (python -m src.pipeline),
# NOT when imported as a module by other code (e.g. watcher.py).
if __name__ == "__main__":
    # Pass run()'s exit code to the OS so calling tools (CRON, ADF, etc.)
    # know whether the pipeline succeeded (0) or failed (1).
    sys.exit(run())
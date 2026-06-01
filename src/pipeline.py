"""
End-to-end SCD2 pipeline runner.

Run from the project root:
    python -m src.pipeline

Or in VS Code: open this file and press F5 / Run.
"""
import shutil
import sys
import traceback
from datetime import datetime

from src import config
from src.db import get_connection
from src.extract import find_latest_file, extract_and_validate
from src.load_scd2 import apply_scd2
from src.audit import start_audit_run, finish_audit_run, insert_bad_records
from src.logger import get_logger

from src.notifier import notify_start, notify_end




log = get_logger()


def run() -> int:
    log.info("=" * 60)
    log.info("SCD2 Doctors Pipeline - starting")
    log.info("=" * 60)

    conn = None
    run_id = None
    file_path = None

    try:
        # ---------- 1. Locate file ----------
        # ---------- 1. Locate file ----------
        file_path = find_latest_file()
        if file_path is None:
            log.info("Pipeline exiting cleanly — no file to process")
            return 0

        # ---------- Email: pipeline started ----------
        notify_start(file_path.name)

        # ---------- 2. Connect ----------
        conn = get_connection()

        # ---------- 3. Open audit run ----------
        run_id = start_audit_run(conn, file_path.name)

        # ---------- 4. Extract + validate ----------
        good, bad = extract_and_validate(file_path)
        total = len(good) + len(bad)

        # ---------- 5. Persist bad records ----------
        bad_count = insert_bad_records(conn, run_id, file_path.name, bad)

        # ---------- 6. Apply SCD2 ----------
        inserted, updated, expired, unchanged = apply_scd2(conn, good)

        # ---------- 7. Commit + close audit ----------
        conn.commit()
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

        # ---------- Email: pipeline success ----------
        notify_end(
            file_path.name,
            "SUCCESS",
            {"total": total, "inserted": inserted, "updated": updated,
             "expired": expired, "unchanged": unchanged, "bad": bad_count},
        )


        # ---------- 8. Archive file ----------
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        archive_path = config.ARCHIVE_DIR / f"{file_path.stem}_{ts}{file_path.suffix}"
        shutil.move(str(file_path), str(archive_path))
        log.info("Archived to %s", archive_path)

        log.info("=" * 60)
        log.info(
            "DONE. total=%d inserted=%d updated=%d expired=%d unchanged=%d bad=%d",
            total, inserted, updated, expired, unchanged, bad_count,
        )
        log.info("=" * 60)
        return 0

    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        log.error("Pipeline failed: %s", err)
        log.error(traceback.format_exc())
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
            if run_id is not None:
                try:
                    finish_audit_run(conn, run_id, status="FAILED", error=err)
                except Exception:
                    log.exception("Could not write FAILED audit row")
        # ---------- Email: pipeline failed ----------
        notify_end(
            file_path.name if file_path else "unknown",
            "FAILED",
            {},
            error=err,
        )
        return 1

    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


if __name__ == "__main__":
    sys.exit(run())

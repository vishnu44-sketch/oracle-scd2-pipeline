"""
================================================================================
File Name        : extract.py
Description      : Extract & Transform stage of the SCD2 Doctors pipeline.
                   Responsibilities:
                     1. find_latest_file()     - locate the newest CSV in
                                                 the incoming folder
                     2. compute_hash()         - generate MD5 fingerprint of
                                                 row's business attributes for
                                                 SCD2 change detection
                     3. validate_row()         - apply data quality rules
                                                 (mandatory fields, email/phone
                                                 format, numeric ranges, etc.)
                     4. extract_and_validate() - read CSV, split into good vs
                                                 bad records, attach hash to
                                                 each good record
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
2026-05-25   Vishnu Sakthivel    1.0.0      Initial extract + validate module
2026-05-25   Vishnu Sakthivel    1.0.1      Forced dtype=str for all columns
                                            to avoid float coercion issues
2026-05-25   Vishnu Sakthivel    1.0.2      Added empty-string-to-None
                                            normalization for Oracle binding
2026-06-04   Vishnu Sakthivel    1.0.3      Added detailed inline comments
                                            and module header
================================================================================
"""

# ============================================================
# IMPORTS
# ============================================================
# Standard library
import hashlib                                # For MD5 hashing of row data
import re                                      # For regex (email, phone validation)
from pathlib import Path                       # For OS-independent file paths
from typing import List, Tuple, Dict, Any      # For type hints

# Third-party
import pandas as pd                            # For reading CSV files efficiently

# Project-internal
from src import config                         # File paths, columns, pattern
from src.logger import get_logger              # Shared logger for pipeline

# ============================================================
# LOGGER
# ============================================================
log = get_logger()

# ============================================================
# REGEX PATTERNS (compiled once for performance)
# ============================================================
# Email pattern: <something>@<something>.<something>
# - [^@\s]+  = one or more characters that are NOT @ or whitespace
# - @        = literal @
# - [^@\s]+  = domain part
# - \.       = literal dot
# - [^@\s]+  = TLD
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

# Phone pattern: exactly 10 digits (Indian mobile format)
# - ^\d{10}$ = start, 10 digits, end (no extra chars allowed)
PHONE_RE = re.compile(r"^\d{10}$")


# ============================================================
# FUNCTION 1: FIND LATEST FILE
# ============================================================
def find_latest_file() -> Path:
    """
    Pick the newest file in the incoming folder that matches the
    configured filename pattern (e.g. 'doctors_*.csv').

    Uses file modification time (mtime) to determine "newest" — most
    recently modified file wins, regardless of name alphabetical order.

    Returns:
        Path object pointing to the newest matching file.

    Raises:
        FileNotFoundError: If no files match the pattern.
    """

    # Glob the incoming directory for matching files,
    # then sort by modification time DESCENDING (newest first).
    # - p.stat().st_mtime = file's last modified timestamp (seconds since epoch)
    # - reverse=True = sort in descending order so [0] is the newest
    files = sorted(
        config.INCOMING_DIR.glob(config.FILE_PATTERN),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )

    # If glob returned no files, raise an error so the pipeline knows
    # there's nothing to process (handled gracefully in pipeline.py).
    if not files:
        raise FileNotFoundError(
            f"No files matching '{config.FILE_PATTERN}' found in {config.INCOMING_DIR}"
        )

    # Log which file we picked — useful for audit and debugging
    log.info("Picked file: %s", files[0].name)

    # Return only the first (newest) file
    return files[0]


# ============================================================
# FUNCTION 2: COMPUTE HASH
# ============================================================
def compute_hash(row: Dict[str, Any]) -> str:
    """
    Compute an MD5 hash over the SCD2 business attributes of a row.

    Why hash? It's the change-detection mechanism for SCD2.
    When a new file arrives, we compare the row's new hash against
    the stored hash in DIM_DOCTORS:
      - Same hash  -> no change, skip (unchanged)
      - Diff hash  -> something changed, create new SCD2 version

    Why MD5? Fast, deterministic, fixed-size (32 chars). Collisions
    are practically impossible for typed business data.
    NOTE: Not for security — just change detection.

    Args:
        row: A dictionary representing one row of the CSV.

    Returns:
        32-character hex string (the MD5 hash).
    """

    # Build a list of stringified values for each SCD2 column.
    # Why stringify? Hashing requires bytes, and we need consistent
    # representation regardless of source type (int vs str vs None).
    # If a value is None, replace with empty string "" so we don't
    # crash and the hash stays stable.
    parts = [
        str(row.get(c, "") if row.get(c) is not None else "")
        for c in config.SCD2_COLUMNS
    ]

    # Join all parts with "||" separator.
    # The separator prevents collisions like ("ab", "c") vs ("a", "bc")
    # both joining to "abc".
    joined = "||".join(parts)

    # Compute MD5 hash:
    # - encode to UTF-8 bytes (hashlib needs bytes, not str)
    # - hexdigest() returns hex string (e.g. "0e34ceb0a1f997be...")
    return hashlib.md5(joined.encode("utf-8")).hexdigest()


# ============================================================
# FUNCTION 3: VALIDATE ROW
# ============================================================
def validate_row(row: Dict[str, Any]) -> Tuple[bool, str]:
    """
    Apply data quality rules to a single row.

    Validation rules (any failure -> row is bad):
      1. doctor_id is mandatory (cannot be null/empty)
      2. name is mandatory
      3. email (if present) must be a valid email format
      4. phone (if present) must be exactly 10 digits
      5. experience_years (if present) must be a non-negative integer

    Returns:
        Tuple of (is_valid, error_reason).
        - is_valid = True  -> error_reason is ""
        - is_valid = False -> error_reason explains why it failed
    """

    # ----------------------------------------------------------------
    # Rule 1: doctor_id is mandatory
    # ----------------------------------------------------------------
    # Check both for falsy value (None, empty) AND empty-after-strip
    # (handles strings like "   " that look populated but aren't).
    if not row.get("doctor_id") or str(row["doctor_id"]).strip() == "":
        return False, "doctor_id is null or empty"

    # ----------------------------------------------------------------
    # Rule 2: name is mandatory
    # ----------------------------------------------------------------
    if not row.get("name") or str(row["name"]).strip() == "":
        return False, "name is null or empty"

    # ----------------------------------------------------------------
    # Rule 3: email must match pattern (only if provided)
    # ----------------------------------------------------------------
    # Note: empty email is allowed (it's optional). Only validate format
    # when something IS provided.
    email = row.get("email")
    if email and not EMAIL_RE.match(str(email).strip()):
        return False, f"invalid email format: {email}"

    # ----------------------------------------------------------------
    # Rule 4: phone must be exactly 10 digits (only if provided)
    # ----------------------------------------------------------------
    phone = row.get("phone")
    if phone is not None and str(phone).strip() != "":
        if not PHONE_RE.match(str(phone).strip()):
            return False, f"phone must be 10 digits: {phone}"

    # ----------------------------------------------------------------
    # Rule 5: experience_years must be a non-negative integer
    # ----------------------------------------------------------------
    exp = row.get("experience_years")
    if exp is not None and str(exp).strip() != "":
        try:
            # Attempt int conversion. int("5") works, int("5.5") doesn't.
            iv = int(exp)
            # Reject negative values (an experience of -5 makes no sense)
            if iv < 0:
                return False, f"experience_years must be >= 0: {exp}"
        except (ValueError, TypeError):
            # ValueError  = string can't be parsed (e.g. "abc")
            # TypeError   = value type can't be int'd (e.g. list)
            return False, f"experience_years not an integer: {exp}"

    # All rules passed -> good row
    return True, ""


# ============================================================
# FUNCTION 4: EXTRACT AND VALIDATE
# ============================================================
def extract_and_validate(file_path: Path) -> Tuple[List[Dict], List[Dict]]:
    """
    Main extract+transform entry point.

    Reads the CSV file and splits rows into two lists:
      good_records -> ready to load into Oracle (with hash attached)
      bad_records  -> rejected with row_number + raw_data + error_reason

    Also detects within-file duplicates (same doctor_id appearing twice).

    Args:
        file_path: Path to the CSV file to process.

    Returns:
        Tuple of (good_records, bad_records). Each is a list of dicts.
    """

    log.info("Reading %s ...", file_path)

    # ----------------------------------------------------------------
    # Read CSV with pandas
    # ----------------------------------------------------------------
    # CRITICAL: dtype=str forces ALL columns to be read as strings,
    # preventing pandas from converting phone numbers to floats and
    # losing leading zeros / introducing scientific notation.
    #
    # .fillna("") replaces NaN (pandas' missing-value marker) with
    # empty string. Oracle's bind layer rejects NaN floats but accepts
    # empty strings (which we later convert to None).
    df = pd.read_csv(file_path, dtype=str).fillna("")
    log.info("Read %d rows, %d columns", len(df), len(df.columns))

    # ----------------------------------------------------------------
    # Initialize containers and tracking set
    # ----------------------------------------------------------------
    good, bad = [], []        # Output buckets
    seen_ids = set()           # For within-file duplicate detection

    # List of columns that MUST be string when sent to Oracle.
    # We'll convert empty strings to None later so they save as NULL.
    STRING_COLS = ["doctor_id", "name", "specialization", "qualification",
                   "hospital", "city", "email", "phone"]

    # ----------------------------------------------------------------
    # Iterate every CSV row
    # ----------------------------------------------------------------
    # df.iterrows() gives us (index, row_series) pairs.
    # idx starts at 0 = first data row, but in a CSV we want to report
    # row 2 (because row 1 is the header). So row_num = idx + 2.
    for idx, raw in df.iterrows():
        row_num = idx + 2

        # ------------------------------------------------------------
        # STEP A: Normalize every value to a stripped string
        # ------------------------------------------------------------
        # This handles:
        #   - None values (replace with "")
        #   - NaN floats from pandas (replace with "")
        #   - String values (str + strip whitespace)
        row = {}
        for k, v in raw.to_dict().items():
            if v is None or (isinstance(v, float) and pd.isna(v)):
                row[k] = ""
            else:
                row[k] = str(v).strip()

        # Build a "raw data" string for storing in bad-records table.
        # Truncate at 3900 chars to fit Oracle VARCHAR2(4000).
        raw_str = ",".join(f"{k}={v}" for k, v in row.items())[:3900]

        # ------------------------------------------------------------
        # STEP B: Within-file duplicate check
        # ------------------------------------------------------------
        # If the same doctor_id appeared earlier in the same file,
        # mark this row as bad (we want only ONE row per doctor_id per file).
        did = row.get("doctor_id", "")
        if did and did in seen_ids:
            bad.append({"row_number": row_num, "raw_data": raw_str,
                        "error_reason": f"duplicate doctor_id within file: {did}"})
            continue

        # ------------------------------------------------------------
        # STEP C: Apply validation rules
        # ------------------------------------------------------------
        ok, reason = validate_row(row)
        if not ok:
            bad.append({"row_number": row_num, "raw_data": raw_str,
                        "error_reason": reason})
            continue

        # ------------------------------------------------------------
        # STEP D: Normalize empty strings to None for Oracle binding
        # ------------------------------------------------------------
        # Oracle's bind layer treats Python None as SQL NULL.
        # Empty string "" would save as an actual zero-length string,
        # which is technically different from NULL.
        for col in STRING_COLS:
            if row.get(col) == "":
                row[col] = None

        # ------------------------------------------------------------
        # STEP E: Convert experience_years to int (or None)
        # ------------------------------------------------------------
        # Why this extra try/except? Because pandas read everything
        # as string, but Oracle expects a NUMBER column. We need a
        # real int here. Use float() first to handle "15.0" style values.
        try:
            exp_val = row.get("experience_years")
            if exp_val is None or str(exp_val).strip() == "":
                row["experience_years"] = None
            else:
                # int(float(...)) handles "15", "15.0", " 15 " all the same
                row["experience_years"] = int(float(str(exp_val).strip()))
        except (ValueError, TypeError):
            # Should rarely happen (validate_row already checked), but
            # belt-and-suspenders: catch coercion errors and mark bad.
            bad.append({"row_number": row_num, "raw_data": raw_str,
                        "error_reason": "experience_years coercion failed"})
            continue

        # ------------------------------------------------------------
        # STEP F: Attach the SCD2 fingerprint hash
        # ------------------------------------------------------------
        # This hash will be compared against the existing hash in
        # DIM_DOCTORS to decide insert vs version vs unchanged.
        row["record_hash"] = compute_hash(row)

        # Row is good -> add to good list, remember doctor_id for dedup
        good.append(row)
        seen_ids.add(did)

    # ----------------------------------------------------------------
    # All rows processed -> log summary and return
    # ----------------------------------------------------------------
    log.info("Validation complete: %d good, %d bad", len(good), len(bad))
    return good, bad
"""
Extract & transform stage.
- Reads the latest CSV file matching the pattern.
- Validates each row, separates good vs bad records.
- Computes an MD5 hash of business attributes for SCD2 change detection.
"""
import hashlib
import re
from pathlib import Path
from typing import List, Tuple, Dict, Any

import pandas as pd

from src import config
from src.logger import get_logger

log = get_logger()

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
PHONE_RE = re.compile(r"^\d{10}$")


# ------------------------------------------------------------------
def find_latest_file() -> Path:
    """Pick the newest file in INCOMING_DIR that matches FILE_PATTERN."""
    files = sorted(
        config.INCOMING_DIR.glob(config.FILE_PATTERN),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if not files:
        raise FileNotFoundError(
            f"No files matching '{config.FILE_PATTERN}' found in {config.INCOMING_DIR}"
        )
    log.info("Picked file: %s", files[0].name)
    return files[0]


# ------------------------------------------------------------------
def compute_hash(row: Dict[str, Any]) -> str:
    """MD5 hash over the SCD2 attributes. Order matters and must stay stable."""
    parts = [str(row.get(c, "") if row.get(c) is not None else "") for c in config.SCD2_COLUMNS]
    joined = "||".join(parts)
    return hashlib.md5(joined.encode("utf-8")).hexdigest()


# ------------------------------------------------------------------
def validate_row(row: Dict[str, Any]) -> Tuple[bool, str]:
    """Return (is_valid, error_reason)."""
    # mandatory fields
    if not row.get("doctor_id") or str(row["doctor_id"]).strip() == "":
        return False, "doctor_id is null or empty"
    if not row.get("name") or str(row["name"]).strip() == "":
        return False, "name is null or empty"

    # email
    email = row.get("email")
    if email and not EMAIL_RE.match(str(email).strip()):
        return False, f"invalid email format: {email}"

    # phone: must be 10 digits
    phone = row.get("phone")
    if phone is not None and str(phone).strip() != "":
        if not PHONE_RE.match(str(phone).strip()):
            return False, f"phone must be 10 digits: {phone}"

    # experience_years: non-negative int
    exp = row.get("experience_years")
    if exp is not None and str(exp).strip() != "":
        try:
            iv = int(exp)
            if iv < 0:
                return False, f"experience_years must be >= 0: {exp}"
        except (ValueError, TypeError):
            return False, f"experience_years not an integer: {exp}"

    return True, ""


# ------------------------------------------------------------------
def extract_and_validate(file_path: Path) -> Tuple[List[Dict], List[Dict]]:
    """
    Read the CSV and split into:
      good_records  -> ready to load (with record_hash attached)
      bad_records   -> rejected (with row_number, raw_data, error_reason)
    """
    log.info("Reading %s ...", file_path)
    # Force everything to string, treat empty as empty string (not NaN)
    df = pd.read_csv(file_path, dtype=str).fillna("")
    log.info("Read %d rows, %d columns", len(df), len(df.columns))

    good, bad = [], []
    seen_ids = set()

    # Columns that must always be string (not number/float)
    STRING_COLS = ["doctor_id", "name", "specialization", "qualification",
                   "hospital", "city", "email", "phone"]

    for idx, raw in df.iterrows():
        row_num = idx + 2
        # Force every value to string and strip
        row = {}
        for k, v in raw.to_dict().items():
            if v is None or (isinstance(v, float) and pd.isna(v)):
                row[k] = ""
            else:
                row[k] = str(v).strip()

        raw_str = ",".join(f"{k}={v}" for k, v in row.items())[:3900]

        # duplicate check
        did = row.get("doctor_id", "")
        if did and did in seen_ids:
            bad.append({"row_number": row_num, "raw_data": raw_str,
                        "error_reason": f"duplicate doctor_id within file: {did}"})
            continue

        # validate
        ok, reason = validate_row(row)
        if not ok:
            bad.append({"row_number": row_num, "raw_data": raw_str,
                        "error_reason": reason})
            continue

        # Normalize string fields: convert empty string to None for Oracle
        for col in STRING_COLS:
            if row.get(col) == "":
                row[col] = None

        # Coerce experience_years to int or None
        try:
            exp_val = row.get("experience_years")
            if exp_val is None or str(exp_val).strip() == "":
                row["experience_years"] = None
            else:
                row["experience_years"] = int(float(str(exp_val).strip()))
        except (ValueError, TypeError):
            bad.append({"row_number": row_num, "raw_data": raw_str,
                        "error_reason": "experience_years coercion failed"})
            continue

        row["record_hash"] = compute_hash(row)
        good.append(row)
        seen_ids.add(did)

    log.info("Validation complete: %d good, %d bad", len(good), len(bad))
    return good, bad
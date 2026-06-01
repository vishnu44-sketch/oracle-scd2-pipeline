"""
Configuration for the SCD2 doctors pipeline.
Reads DB credentials from a .env file in the project root.
"""
import os
from pathlib import Path
from dotenv import load_dotenv

# Load .env from project root
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# ---------- Oracle connection ----------
ORACLE_USER     = os.getenv("ORACLE_USER")
ORACLE_PASSWORD = os.getenv("ORACLE_PASSWORD")
ORACLE_DSN      = os.getenv("ORACLE_DSN")   # e.g. host:port/service_name

# ---------- File paths ----------
# ---------- File paths ----------
INCOMING_DIR = Path(os.getenv("INCOMING_DIR", PROJECT_ROOT / "data" / "incoming"))
ARCHIVE_DIR  = Path(os.getenv("ARCHIVE_DIR",  PROJECT_ROOT / "data" / "archive"))
LOG_DIR      = PROJECT_ROOT / "logs"

# Pattern for incoming files
FILE_PATTERN = os.getenv("FILE_PATTERN", "doctors_*.csv")

# ---------- Table names ----------
DIM_TABLE    = "DIM_DOCTORS"
AUDIT_TABLE  = "AUDIT_DOCTORS_LOAD"
BAD_TABLE    = "BAD_RECORDS_DOCTORS"

# ---------- Business attributes used for SCD2 change detection ----------
# (everything except the business key & technical columns)
SCD2_COLUMNS = [
    "name",
    "specialization",
    "qualification",
    "hospital",
    "city",
    "experience_years",
    "email",
    "phone",
]

# Ensure folders exist
for d in (INCOMING_DIR, ARCHIVE_DIR, LOG_DIR):
    d.mkdir(parents=True, exist_ok=True)
    
SOFT_DELETE_MISSING = os.getenv("SOFT_DELETE_MISSING", "N").upper() == "Y"
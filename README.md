# SCD2 Doctors Pipeline

Reads `doctors_*.csv` files, validates them, loads good rows into Oracle as
**SCD Type 2**, writes rejected rows to a **bad-records** table, and logs every
run to an **audit** table.

## Folder layout

```
scd2_pipeline/
├── .env                       # your DB credentials (create from .env.example)
├── requirements.txt
├── sql/
│   └── 01_create_tables.sql   # run this once in Oracle
├── src/
│   ├── config.py
│   ├── db.py
│   ├── extract.py             # CSV read + validation
│   ├── load_scd2.py           # SCD2 merge logic
│   ├── audit.py               # audit + bad-records writers
│   ├── logger.py
│   └── pipeline.py            # ENTRY POINT
├── data/
│   ├── incoming/              # drop CSVs here
│   └── archive/               # processed files moved here
└── logs/                      # one log file per run
```

## One-time setup

1. **Create Oracle objects** — open `sql/01_create_tables.sql` in SQL Developer
   (or sqlplus) and run it. It creates `DIM_DOCTORS`, `AUDIT_DOCTORS_LOAD`,
   `BAD_RECORDS_DOCTORS`, plus three sequences.

2. **Python environment** (from project root in VS Code terminal):
   ```bash
   python -m venv .venv
   .venv\Scripts\activate          # Windows
   # source .venv/bin/activate     # Mac/Linux
   pip install -r requirements.txt
   ```

3. **DB credentials** — copy `.env.example` to `.env` and fill in:
   ```
   ORACLE_USER=scott
   ORACLE_PASSWORD=tiger
   ORACLE_DSN=localhost:1521/ORCLPDB1
   ```

## Running

1. Drop your CSV into `data/incoming/` (name must match `doctors_*.csv`, e.g.
   `doctors_20260525.csv`).
2. Run:
   ```bash
   python -m src.pipeline
   ```
3. Check `logs/pipeline_<timestamp>.log` and query the 3 tables.

The pipeline always picks the **newest** matching file in `data/incoming/`,
processes it, and moves it to `data/archive/` on success.

## SCD2 rules

For each `doctor_id` in the file:

| Situation                              | Action                                                                 |
|----------------------------------------|------------------------------------------------------------------------|
| New (not in DIM)                       | INSERT new active row                                                  |
| Existing, attributes unchanged         | nothing (counted as `unchanged`)                                       |
| Existing, attributes changed           | EXPIRE old active row (`is_active='N'`, `end_date=now`), INSERT new    |
| In DIM but missing from this file      | EXPIRE (soft delete)                                                   |

Change is detected via an MD5 hash of the 8 business columns (see
`config.SCD2_COLUMNS`).

## Bad-record rules

A row is rejected and written to `BAD_RECORDS_DOCTORS` if:

- `doctor_id` is null/empty
- `name` is null/empty
- `email` is present but not a valid email
- `phone` is present but not exactly 10 digits
- `experience_years` is present but not a non-negative integer
- `doctor_id` is duplicated within the same file

## Re-running

The pipeline is idempotent on unchanged data — re-running with the same file
contents produces 0 inserts/updates/expires (everything counted as
`unchanged`). Audit and bad-records tables get a new row per run regardless.

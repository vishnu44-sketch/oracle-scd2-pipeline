"""
================================================================================
File Name        : logger.py
Description      : Centralized logging configuration for the SCD2 Doctors
                   pipeline. Provides a single get_logger() function that
                   every other module imports.

                   Each pipeline run creates a fresh log file under logs/
                   with a timestamped name (e.g. pipeline_20260604_143022.log).
                   Logs also stream to the console (stdout) in real-time so
                   you can watch progress while the pipeline is running.

                   Log format:
                     2026-06-04 14:30:22 | INFO    | scd2_pipeline | message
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
2026-05-25   Vishnu Sakthivel    1.0.0      Initial logger with console +
                                            timestamped file handlers
2026-06-04   Vishnu Sakthivel    1.0.1      Added detailed inline comments
                                            and module header
================================================================================
"""

# ============================================================
# IMPORTS
# ============================================================
# Standard library
import logging                           # Python's built-in logging framework
import sys                                # For sys.stdout (console output stream)
from datetime import datetime             # For timestamped log filenames
from pathlib import Path                  # OS-independent path handling

# Project-internal
from src.config import LOG_DIR            # Directory where log files are written


# ============================================================
# FUNCTION: GET LOGGER
# ============================================================
def get_logger(name: str = "scd2_pipeline") -> logging.Logger:
    """
    Get (or create) a configured logger instance.

    Behaviour:
      - First call: creates a new logger with console + file handlers.
      - Later calls: returns the SAME logger (no duplicate handlers).

    Why "no duplicate handlers"?
      - Without the guard below, every import of this module would add
        another handler, causing log messages to be printed 2x, 3x, etc.
      - The handler check makes get_logger() safe to call from anywhere.

    Args:
        name: Logger name (defaults to "scd2_pipeline"). All modules
              use the same default, so they share one logger instance.

    Returns:
        A configured logging.Logger object.
    """

    # ----------------------------------------------------------------
    # STEP 1: Get (or create) the logger by name
    # ----------------------------------------------------------------
    # getLogger() is idempotent — if a logger with this name already
    # exists, it returns the same instance instead of creating a new one.
    logger = logging.getLogger(name)

    # ----------------------------------------------------------------
    # STEP 2: Skip re-configuration if already set up
    # ----------------------------------------------------------------
    # If this logger already has handlers attached, it means we already
    # configured it on a previous call. Return as-is to avoid stacking
    # duplicate console/file handlers.
    if logger.handlers:
        return logger

    # ----------------------------------------------------------------
    # STEP 3: Set the minimum log level
    # ----------------------------------------------------------------
    # INFO and above (INFO, WARNING, ERROR, CRITICAL) will be logged.
    # DEBUG messages are filtered out.
    logger.setLevel(logging.INFO)

    # ----------------------------------------------------------------
    # STEP 4: Define the log message format
    # ----------------------------------------------------------------
    # Format breakdown:
    #   %(asctime)s    -> Timestamp (formatted using datefmt below)
    #   %(levelname)-7 -> Log level (INFO/ERROR/...), left-padded to 7 chars
    #   %(name)s       -> Logger name (e.g. "scd2_pipeline")
    #   %(message)s    -> Actual message text
    # Pipe "|" separator makes columns visually clean in console + file.
    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",     # 2026-06-04 14:30:22
    )

    # ----------------------------------------------------------------
    # STEP 5: Add CONSOLE handler (writes to stdout)
    # ----------------------------------------------------------------
    # StreamHandler defaults to stderr; we explicitly want stdout so it
    # plays nicely with shell redirects and CI/CD log captures.
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)             # Use the same format as the file
    logger.addHandler(ch)             # Attach to logger

    # ----------------------------------------------------------------
    # STEP 6: Add FILE handler (writes to logs/pipeline_<timestamp>.log)
    # ----------------------------------------------------------------
    # Generate a unique filename per run so logs don't get mixed across runs.
    # Format: pipeline_20260604_143022.log
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")

    # FileHandler writes to disk. encoding="utf-8" ensures special chars
    # (non-ASCII names, etc.) are handled correctly.
    fh = logging.FileHandler(LOG_DIR / f"pipeline_{ts}.log", encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    # ----------------------------------------------------------------
    # STEP 7: Return the configured logger to the caller
    # ----------------------------------------------------------------
    return logger
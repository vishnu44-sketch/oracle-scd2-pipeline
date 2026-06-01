"""
Logging configuration. Writes to both console and a per-run file in logs/.
"""
import logging
import sys
from datetime import datetime
from pathlib import Path
from src.config import LOG_DIR


def get_logger(name: str = "scd2_pipeline") -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:                       # already configured
        return logger

    logger.setLevel(logging.INFO)
    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # console handler
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    logger.addHandler(ch)

    # file handler
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    fh = logging.FileHandler(LOG_DIR / f"pipeline_{ts}.log", encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    return logger

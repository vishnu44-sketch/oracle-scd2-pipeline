"""
Oracle DB connection helper. Uses python-oracledb in thin mode (no Oracle client
install required).
"""
import oracledb
from src import config
from src.logger import get_logger

log = get_logger()


def get_connection():
    """Open and return a new Oracle connection."""
    if not all([config.ORACLE_USER, config.ORACLE_PASSWORD, config.ORACLE_DSN]):
        raise RuntimeError(
            "Oracle credentials missing. Set ORACLE_USER, ORACLE_PASSWORD, "
            "ORACLE_DSN in your .env file."
        )
    try:
        conn = oracledb.connect(
            user=config.ORACLE_USER,
            password=config.ORACLE_PASSWORD,
            dsn=config.ORACLE_DSN,
        )
        log.info("Connected to Oracle DSN=%s as %s", config.ORACLE_DSN, config.ORACLE_USER)
        return conn
    except oracledb.Error as e:
        log.error("Oracle connection failed: %s", e)
        raise

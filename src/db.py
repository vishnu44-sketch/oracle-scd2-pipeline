"""
================================================================================
File Name        : db.py
Description      : Oracle database connection helper for the SCD2 Doctors
                   pipeline. Uses the python-oracledb library in thin mode,
                   which does NOT require Oracle Instant Client to be
                   installed on the host machine — pure Python driver.

                   Provides a single function get_connection() that all
                   other modules call to obtain a database connection.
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
2026-05-25   Vishnu Sakthivel    1.0.0      Initial Oracle connection helper
                                            using oracledb thin mode
2026-06-04   Vishnu Sakthivel    1.0.1      Added detailed inline comments
                                            and module header
================================================================================
"""

# ============================================================
# IMPORTS
# ============================================================
# Third-party Oracle driver. "thin mode" means no Oracle client install needed.
# It's a pure-Python implementation that speaks Oracle's network protocol directly.
import oracledb

# Project-internal modules
from src import config                  # Holds ORACLE_USER, ORACLE_PASSWORD, ORACLE_DSN
from src.logger import get_logger        # Shared logger for the whole pipeline

# ============================================================
# LOGGER
# ============================================================
# One shared logger instance used across all log calls in this module
log = get_logger()


# ============================================================
# FUNCTION: GET CONNECTION
# ============================================================
def get_connection():
    """
    Open and return a new Oracle database connection.

    Reads credentials from config (which loads them from .env file).
    Uses python-oracledb in thin mode — no Oracle Instant Client needed.

    Returns:
        An open Oracle connection object. The caller is responsible
        for closing it (usually via try/finally in pipeline.py).

    Raises:
        RuntimeError       : If any credential is missing from .env
        oracledb.Error     : If the connection itself fails (wrong creds,
                             host unreachable, listener down, etc.)
    """

    # ----------------------------------------------------------------
    # STEP 1: Validate that all required credentials are present.
    # ----------------------------------------------------------------
    # If even one of USER / PASSWORD / DSN is missing or empty,
    # fail fast with a clear error instead of letting the connect()
    # call return a vague "invalid credentials" message later.
    if not all([config.ORACLE_USER, config.ORACLE_PASSWORD, config.ORACLE_DSN]):
        raise RuntimeError(
            "Oracle credentials missing. Set ORACLE_USER, ORACLE_PASSWORD, "
            "ORACLE_DSN in your .env file."
        )

    # ----------------------------------------------------------------
    # STEP 2: Attempt to connect.
    # ----------------------------------------------------------------
    # DSN format example:
    #   hostname:1521/service_name
    #   e.g. ec2-3-111-0-185.ap-south-1.compute.amazonaws.com:1521/orcl
    #
    # Why try/except? Because connection failures should be:
    #   1. Logged with the actual error (so we can debug)
    #   2. Re-raised so the calling pipeline knows it failed and can
    #      send a FAILED email alert.
    try:
        conn = oracledb.connect(
            user=config.ORACLE_USER,         # DB username from .env
            password=config.ORACLE_PASSWORD,  # DB password from .env
            dsn=config.ORACLE_DSN,            # host:port/service_name from .env
        )

        # Log success — INFO level so it shows in the standard log file
        log.info(
            "Connected to Oracle DSN=%s as %s",
            config.ORACLE_DSN,
            config.ORACLE_USER,
        )

        # Return the open connection to the caller
        return conn

    # Catch any DB-side error (auth failure, network issue, listener down, etc.)
    except oracledb.Error as e:
        # Log the error so we have a record of WHY it failed
        log.error("Oracle connection failed: %s", e)

        # Re-raise so the caller knows the connection didn't succeed.
        # Pipeline.py will catch this and trigger a FAILED audit + email.
        raise
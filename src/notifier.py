"""
================================================================================
File Name        : notifier.py
Description      : Email notification module for the SCD2 Doctors pipeline.

                   Sends two types of emails via Gmail SMTP:
                     1. notify_start() - "Pipeline STARTED" with file name
                     2. notify_end()   - "Pipeline SUCCESS / FAILED" with
                                         full statistics and error message
                                         (if applicable)

                   Email failures are non-fatal — they are logged as warnings
                   but do not crash the pipeline. This ensures the data load
                   completes even if SMTP is temporarily down.

                   Credentials are read from environment variables (.env file)
                   so they never appear in code. For Gmail, use an
                   "App Password" (16-char code), NOT your regular password.
Project          : Oracle SCD2 Doctors Pipeline
Author           : Vishnu Sakthivel
Created Date     : 2026-05-26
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
2026-05-26   Vishnu Sakthivel    1.0.0      Initial SMTP notifier with
                                            start/end email functions
2026-06-04   Vishnu Sakthivel    1.0.1      Added detailed inline comments
                                            and module header
================================================================================
"""

# ============================================================
# IMPORTS
# ============================================================
# Standard library
import os                                          # For reading env variables
import smtplib                                      # SMTP client (sends emails)
from email.mime.text import MIMEText                # Email body container
from email.mime.multipart import MIMEMultipart      # Multi-part email envelope
from datetime import datetime                       # Timestamps in email body

# Project-internal
from src.logger import get_logger                   # Shared logger

# ============================================================
# LOGGER
# ============================================================
log = get_logger()


# ============================================================
# INTERNAL FUNCTION: SEND EMAIL
# ============================================================
# Prefixed with "_" to signal it's a private helper for this module.
# External callers should use notify_start() / notify_end() instead.
def _send(subject: str, body: str) -> None:
    """
    Low-level SMTP send. Used by both notify_start and notify_end.

    Steps:
      1. Read SMTP config from environment (.env)
      2. Build a plain-text email message
      3. Connect to SMTP server with TLS
      4. Authenticate, send, close connection
      5. Log result (any failure -> warning, no crash)

    Args:
        subject : Email subject line
        body    : Email body (plain text)
    """

    # ----------------------------------------------------------------
    # STEP 1: Read SMTP config from environment variables
    # ----------------------------------------------------------------
    # All credentials come from .env file (loaded by config.py).
    # os.getenv returns None if missing — we check that below.
    host = os.getenv("SMTP_HOST")                              # e.g. smtp.gmail.com
    port = int(os.getenv("SMTP_PORT", "587"))                  # 587 = TLS port
    user = os.getenv("SMTP_USER")                              # Gmail account
    pwd  = os.getenv("SMTP_PASSWORD")                          # Gmail app password (16 chars)
    sender = os.getenv("EMAIL_FROM", user)                     # From: address (default = user)

    # EMAIL_TO can be a comma-separated list of recipients.
    # Split, strip whitespace, drop empty entries.
    recipients = [r.strip() for r in os.getenv("EMAIL_TO", "").split(",") if r.strip()]

    # ----------------------------------------------------------------
    # STEP 2: Validate that all required config is present
    # ----------------------------------------------------------------
    # If any of host / user / pwd / recipients is missing, skip sending.
    # We don't fail the pipeline — just log a warning.
    if not all([host, user, pwd, recipients]):
        log.warning("Email config incomplete — skipping notification")
        return

    # ----------------------------------------------------------------
    # STEP 3: Build the email message
    # ----------------------------------------------------------------
    # MIMEMultipart is the envelope that holds headers + body parts.
    # Even though we only have plain text, multipart lets us extend
    # later (attachments, HTML body, etc.) without rewriting.
    msg = MIMEMultipart()
    msg["From"]    = sender                              # Sender header
    msg["To"]      = ", ".join(recipients)               # Display all recipients
    msg["Subject"] = subject                              # Subject header

    # Attach the body as plain-text MIME part
    msg.attach(MIMEText(body, "plain"))

    # ----------------------------------------------------------------
    # STEP 4: Send the email
    # ----------------------------------------------------------------
    # Wrapped in try/except so SMTP failures (timeout, auth, network)
    # don't crash the pipeline — we just log and move on.
    try:
        # Using `with` so the SMTP connection is closed cleanly even on errors.
        # timeout=30 caps how long we wait if SMTP server hangs.
        with smtplib.SMTP(host, port, timeout=30) as srv:

            # Upgrade plain connection to encrypted (TLS).
            # Required by Gmail and most modern SMTP servers.
            srv.starttls()

            # Authenticate with Gmail using app password.
            # If 2FA is on (recommended), regular password won't work.
            srv.login(user, pwd)

            # Send the actual message.
            # as_string() serializes the MIME envelope to raw RFC-822 text.
            srv.sendmail(sender, recipients, msg.as_string())

        # Success log — appears in console + log file
        log.info("Email sent: %s", subject)

    # Broad exception catch on purpose — we don't want any SMTP issue
    # (timeout, DNS, auth, rate limit) to crash the data pipeline.
    except Exception as e:
        # WARNING level (not ERROR) because pipeline data is still safe;
        # only notification failed.
        log.warning("Email send failed: %s", e)


# ============================================================
# PUBLIC FUNCTION 1: NOTIFY START
# ============================================================
def notify_start(file_name: str) -> None:
    """
    Send a "Pipeline started" email at the beginning of a run.

    Called from pipeline.py right after the source file is located,
    so the recipient knows which file triggered this run.

    Args:
        file_name : Name of the CSV file being processed.
    """

    # Subject line uses tag-style prefix for easy inbox filtering.
    subject = f"[SCD2 Pipeline] STARTED — {file_name}"

    # Plain-text body with file + start timestamp.
    # {datetime.now():%Y-%m-%d %H:%M:%S} = formatted current time.
    body = (
        f"SCD2 Doctors Pipeline started.\n\n"
        f"File      : {file_name}\n"
        f"Started at: {datetime.now():%Y-%m-%d %H:%M:%S}\n"
    )

    # Hand off to the internal sender
    _send(subject, body)


# ============================================================
# PUBLIC FUNCTION 2: NOTIFY END
# ============================================================
def notify_end(file_name: str, status: str, stats: dict, error: str = None) -> None:
    """
    Send a "Pipeline finished" email after the run completes.

    Called twice possible:
      - On SUCCESS: with full stats (inserted, updated, etc.)
      - On FAILED:  with error message and (usually) empty stats

    Args:
        file_name : Name of the CSV file processed.
        status    : "SUCCESS" or "FAILED".
        stats     : Dict with counts:
                    {total, inserted, updated, expired, unchanged, bad}
        error     : Optional error message (only set when status=FAILED).
    """

    # Subject line includes status so you can filter inbox quickly.
    subject = f"[SCD2 Pipeline] {status} — {file_name}"

    # Build the body with all key metrics for easy at-a-glance reading.
    # stats.get(k, 0) returns 0 if a key is missing — safer than stats[k].
    body = (
        f"SCD2 Doctors Pipeline finished.\n\n"
        f"File          : {file_name}\n"
        f"Status        : {status}\n"
        f"Finished at   : {datetime.now():%Y-%m-%d %H:%M:%S}\n\n"
        f"Total records : {stats.get('total', 0)}\n"
        f"Inserted      : {stats.get('inserted', 0)}\n"
        f"Updated       : {stats.get('updated', 0)}\n"
        f"Expired       : {stats.get('expired', 0)}\n"
        f"Unchanged     : {stats.get('unchanged', 0)}\n"
        f"Bad records   : {stats.get('bad', 0)}\n"
    )

    # If pipeline failed, append the error so the recipient can
    # start debugging right from the email — no need to dig into logs.
    if error:
        body += f"\nError: {error}\n"

    # Send the email
    _send(subject, body)
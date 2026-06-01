"""
Email notifier — sends pipeline start/end emails via SMTP.
"""
import os
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime

from src.logger import get_logger

log = get_logger()


def _send(subject: str, body: str) -> None:
    host = os.getenv("SMTP_HOST")
    port = int(os.getenv("SMTP_PORT", "587"))
    user = os.getenv("SMTP_USER")
    pwd  = os.getenv("SMTP_PASSWORD")
    sender = os.getenv("EMAIL_FROM", user)
    recipients = [r.strip() for r in os.getenv("EMAIL_TO", "").split(",") if r.strip()]

    if not all([host, user, pwd, recipients]):
        log.warning("Email config incomplete — skipping notification")
        return

    msg = MIMEMultipart()
    msg["From"]    = sender
    msg["To"]      = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    try:
        with smtplib.SMTP(host, port, timeout=30) as srv:
            srv.starttls()
            srv.login(user, pwd)
            srv.sendmail(sender, recipients, msg.as_string())
        log.info("Email sent: %s", subject)
    except Exception as e:
        log.warning("Email send failed: %s", e)   # don't crash pipeline


def notify_start(file_name: str) -> None:
    subject = f"[SCD2 Pipeline] STARTED — {file_name}"
    body = (
        f"SCD2 Doctors Pipeline started.\n\n"
        f"File      : {file_name}\n"
        f"Started at: {datetime.now():%Y-%m-%d %H:%M:%S}\n"
    )
    _send(subject, body)


def notify_end(file_name: str, status: str, stats: dict, error: str = None) -> None:
    subject = f"[SCD2 Pipeline] {status} — {file_name}"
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
    if error:
        body += f"\nError: {error}\n"
    _send(subject, body)
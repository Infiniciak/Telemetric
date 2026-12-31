import os
import smtplib
from email.message import EmailMessage
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env", override=False)


class Notifier:
    def send(self, alert: dict[str, Any]) -> None:
        raise NotImplementedError


class LogNotifier(Notifier):
    def send(self, alert: dict[str, Any]) -> None:
        print(
            f"[NOTIFY-LOG] {alert.get('severity')} {alert.get('sensor_id')} "
            f"({alert.get('alert_type')}): {alert.get('message', '')}"
        )


class SmtpNotifier(Notifier):
    def __init__(self) -> None:
        self.host = os.getenv("SMTP_HOST", "").strip()
        self.port = int(os.getenv("SMTP_PORT", "587"))
        self.user = os.getenv("SMTP_USER", "").strip()
        self.password = os.getenv("SMTP_PASSWORD", "").strip()
        self.mail_from = os.getenv("ALERT_EMAIL_FROM", self.user).strip()
        self.mail_to = os.getenv("ALERT_EMAIL_TO", "").strip()
        self.use_ssl = os.getenv("SMTP_USE_SSL", "false").lower() in ("1", "true", "yes")

    def send(self, alert: dict[str, Any]) -> None:
        if not (self.host and self.mail_from and self.mail_to):
            raise RuntimeError(
                "Brak konfiguracji SMTP (SMTP_HOST, ALERT_EMAIL_FROM/SMTP_USER, ALERT_EMAIL_TO)."
            )

        msg = EmailMessage()
        severity = alert.get("severity", "ALERT")
        sensor_id = alert.get("sensor_id", "unknown")
        alert_type = alert.get("alert_type", "TELEMETRY_ALERT")

        msg["Subject"] = f"[{severity}] {sensor_id} - {alert_type}"
        msg["From"] = self.mail_from
        msg["To"] = self.mail_to
        msg.set_content(
            "\n".join(
                [
                    f"Czas: {alert.get('time', '')}",
                    f"Komponent: {alert.get('component_type', '')}",
                    f"Zużycie: {alert.get('usage_percentage', '')}%",
                    f"Szacowany czas do progu: {alert.get('seconds_to_threshold', '')}s",
                    f"Nachylenie (slope/s): {alert.get('slope_per_sec', '')}",
                    f"Treść: {alert.get('message', '')}",
                ]
            )
        )

        if self.use_ssl:
            with smtplib.SMTP_SSL(self.host, self.port, timeout=10) as smtp:
                if self.user and self.password:
                    smtp.login(self.user, self.password)
                smtp.send_message(msg)
        else:
            with smtplib.SMTP(self.host, self.port, timeout=10) as smtp:
                smtp.ehlo()
                smtp.starttls()
                smtp.ehlo()
                if self.user and self.password:
                    smtp.login(self.user, self.password)
                smtp.send_message(msg)


def build_notifier() -> Notifier:
    mode = os.getenv("ALERT_NOTIFIER", "log").strip().lower()
    if mode == "smtp":
        return SmtpNotifier()
    return LogNotifier()
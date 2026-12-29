"""Automatic delivery-time SMS notifications via Exotel SMS API for Dine Agent.

Official Exotel SMS API:
  POST https://{subdomain}/v1/Accounts/{account_sid}/Sms/send.json
  Auth: HTTP Basic (EXOTEL_API_KEY, EXOTEL_API_TOKEN)
  Body (application/x-www-form-urlencoded):
    From, To, Body, [DltEntityId], [DltTemplateId], [StatusCallback]

All credentials and timing settings are read strictly from environment variables.
SMS failures never block or abort order creation.
"""

from __future__ import annotations

import base64
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

IST_TZ = timezone(timedelta(hours=5, minutes=30))

STATUS_EVENT_MAP: dict[str, str] = {
    "Preparing": "status_preparing",
    "Ready": "status_ready",
    "Out for Delivery": "status_out_for_delivery",
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_optional_int(raw: Optional[str]) -> Optional[int]:
    if raw is None or str(raw).strip() == "":
        return None
    try:
        val = int(str(raw).strip())
        return val if val >= 0 else None
    except ValueError:
        return None


class SMSConfig:
    """Reads Exotel SMS and delivery-estimate configuration from env vars."""

    @property
    def account_sid(self) -> str:
        return os.environ.get("EXOTEL_ACCOUNT_SID", "").strip()

    @property
    def api_key(self) -> str:
        return os.environ.get("EXOTEL_API_KEY", "").strip()

    @property
    def api_token(self) -> str:
        return os.environ.get("EXOTEL_API_TOKEN", "").strip()

    @property
    def sender_id(self) -> str:
        return os.environ.get("EXOTEL_SMS_SENDER_ID", "").strip()

    @property
    def subdomain(self) -> str:
        return os.environ.get("EXOTEL_SUBDOMAIN", "api.exotel.com").strip() or "api.exotel.com"

    @property
    def dlt_entity_id(self) -> str:
        return os.environ.get("EXOTEL_DLT_ENTITY_ID", "").strip()

    @property
    def dlt_template_id(self) -> str:
        return os.environ.get("EXOTEL_DLT_TEMPLATE_ID", "").strip()

    @property
    def status_callback_url(self) -> str:
        return os.environ.get("EXOTEL_SMS_STATUS_CALLBACK_URL", "").strip()

    @property
    def prep_time_minutes(self) -> Optional[int]:
        raw = os.environ.get("ORDER_PREP_TIME_MINUTES")
        if raw is None:
            return 20
        return _parse_optional_int(raw)

    @property
    def delivery_time_minutes(self) -> Optional[int]:
        raw = os.environ.get("ORDER_DELIVERY_TIME_MINUTES")
        if raw is None:
            return 20
        return _parse_optional_int(raw)

    @property
    def send_status_sms(self) -> bool:
        return os.environ.get("SEND_STATUS_SMS", "true").strip().lower() not in ("false", "0", "no")

    @property
    def configured(self) -> bool:
        return bool(self.account_sid and self.api_key and self.api_token and self.sender_id)

    def status_summary(self) -> dict[str, Any]:
        prep = self.prep_time_minutes
        deliv = self.delivery_time_minutes
        total = (prep or 0) + (deliv or 0) if (prep is not None or deliv is not None) else None
        return {
            "exotel_sms_configured": self.configured,
            "send_status_sms": self.send_status_sms,
            "prep_time_minutes": prep,
            "delivery_time_minutes": deliv,
            "total_eta_minutes": total if (total and total > 0) else None,
        }


def calculate_eta(created_iso: str, config: Optional[SMSConfig] = None) -> tuple[Optional[str], Optional[int]]:
    """Calculate estimated delivery time (UTC ISO, total minutes) from configured prep + delivery times.

    Returns (None, None) when neither prep nor delivery time is positively configured.
    Never invents an ETA.
    """
    cfg = config or SMSConfig()
    prep = cfg.prep_time_minutes
    deliv = cfg.delivery_time_minutes
    if prep is None and deliv is None:
        return None, None
    total_minutes = (prep or 0) + (deliv or 0)
    if total_minutes <= 0:
        return None, None

    try:
        text = created_iso[:-1] + "+00:00" if created_iso.endswith("Z") else created_iso
        base_dt = datetime.fromisoformat(text)
        if not base_dt.tzinfo:
            base_dt = base_dt.replace(tzinfo=timezone.utc)
    except ValueError:
        base_dt = datetime.now(timezone.utc)

    eta_dt = base_dt.astimezone(timezone.utc) + timedelta(minutes=total_minutes)
    return eta_dt.strftime("%Y-%m-%dT%H:%M:%SZ"), total_minutes


def format_ist_eta(eta_utc_iso: Optional[str]) -> str:
    """Format a UTC ISO timestamp as a human-readable IST string."""
    if not eta_utc_iso:
        return ""
    try:
        text = eta_utc_iso[:-1] + "+00:00" if eta_utc_iso.endswith("Z") else eta_utc_iso
        dt = datetime.fromisoformat(text)
        if not dt.tzinfo:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(IST_TZ).strftime("%I:%M %p IST").lstrip("0")
    except ValueError:
        return ""


def normalize_sms_phone(raw_phone: Any) -> Optional[str]:
    """Normalize a customer mobile number to E.164 format for Exotel SMS.

    Returns None for missing values, emails (e.g. web test identifiers), or invalid numbers.
    """
    if raw_phone is None:
        return None
    text = str(raw_phone).strip()
    if not text or "@" in text:
        return None
    digits = re.sub(r"\D", "", text)
    if len(digits) == 10:
        return f"+91{digits}"
    if len(digits) == 12 and digits.startswith("91"):
        return f"+{digits}"
    if 10 <= len(digits) <= 15 and text.startswith("+"):
        return f"+{digits}"
    if 11 <= len(digits) <= 15:
        return f"+{digits}"
    return None


def _summarize_items(raw_items: Any) -> str:
    items: list[dict[str, Any]] = []
    if isinstance(raw_items, str):
        try:
            parsed = json.loads(raw_items)
            if isinstance(parsed, list):
                items = parsed
        except json.JSONDecodeError:
            return ""
    elif isinstance(raw_items, list):
        items = raw_items

    parts = []
    for item in items:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip().title()
        qty = item.get("qty")
        if name and qty is not None:
            parts.append(f"{qty}x {name}")
    return ", ".join(parts)


def build_order_confirmation_sms(order: dict[str, Any]) -> str:
    order_id = order.get("id", "")
    items_text = _summarize_items(order.get("items"))
    total = order.get("total", 0)
    payment_method = str(order.get("payment_method") or "Cash on Delivery").strip()
    eta_text = format_ist_eta(order.get("estimated_delivery_at"))

    parts = [f"Dine Agent: Order #{order_id} confirmed!"]
    if items_text:
        parts.append(f"Items: {items_text}.")
    parts.append(f"Total: Rs.{total} ({payment_method}).")
    if eta_text:
        parts.append(f"Est. delivery: {eta_text}.")
    return " ".join(parts)


def build_status_sms(status: str, order: dict[str, Any]) -> Optional[str]:
    order_id = order.get("id", "")
    eta_text = format_ist_eta(order.get("estimated_delivery_at"))
    total = order.get("total", 0)
    payment_method = str(order.get("payment_method") or "Cash on Delivery").strip()

    if status == "Preparing":
        msg = f"Dine Agent: Order #{order_id} is now being prepared."
        if eta_text:
            msg += f" Est. delivery: {eta_text}."
        return msg
    if status == "Ready":
        msg = f"Dine Agent: Order #{order_id} is ready for dispatch."
        if eta_text:
            msg += f" Est. delivery: {eta_text}."
        return msg
    if status == "Out for Delivery":
        msg = f"Dine Agent: Order #{order_id} is out for delivery! Total: Rs.{total} ({payment_method})."
        if eta_text:
            msg += f" Est. arrival: {eta_text}."
        return msg
    return None


class ExotelSMSService:
    """Sends SMS messages via Exotel's official Sms/send.json API."""

    def __init__(self, config: Optional[SMSConfig] = None, timeout_seconds: int = 12):
        self.config = config or SMSConfig()
        self.timeout_seconds = timeout_seconds

    def send_sms(self, raw_phone: Any, body: str) -> dict[str, Any]:
        """Attempt to send an SMS via Exotel. Never raises on provider failure."""
        phone = normalize_sms_phone(raw_phone)
        if not phone:
            return {
                "status": "skipped",
                "sid": "",
                "error": "No valid mobile number for SMS",
                "updated_at": utc_now_iso(),
            }

        if not self.config.configured:
            return {
                "status": "not_configured",
                "sid": "",
                "error": "Exotel SMS credentials are not configured",
                "updated_at": utc_now_iso(),
            }

        url = (
            f"https://{self.config.subdomain}/v1/Accounts/"
            f"{urllib.parse.quote(self.config.account_sid, safe='')}/Sms/send.json"
        )
        form_data: dict[str, str] = {
            "From": self.config.sender_id,
            "To": phone,
            "Body": body,
        }
        if self.config.dlt_entity_id:
            form_data["DltEntityId"] = self.config.dlt_entity_id
        if self.config.dlt_template_id:
            form_data["DltTemplateId"] = self.config.dlt_template_id
        if self.config.status_callback_url:
            form_data["StatusCallback"] = self.config.status_callback_url

        encoded_body = urllib.parse.urlencode(form_data).encode("utf-8")
        auth_raw = f"{self.config.api_key}:{self.config.api_token}".encode("utf-8")
        auth_header = "Basic " + base64.b64encode(auth_raw).decode("ascii")

        req = urllib.request.Request(
            url,
            data=encoded_body,
            headers={
                "Authorization": auth_header,
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=self.timeout_seconds) as resp:
                raw_resp = resp.read().decode("utf-8", errors="replace")
                sid = ""
                try:
                    parsed = json.loads(raw_resp)
                    sms_obj = parsed.get("SMSMessage") if isinstance(parsed, dict) else None
                    if isinstance(sms_obj, dict):
                        sid = str(sms_obj.get("Sid") or "")
                except json.JSONDecodeError:
                    pass
                return {
                    "status": "sent",
                    "sid": sid,
                    "error": "",
                    "updated_at": utc_now_iso(),
                }
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace")[:200]
            except Exception:
                pass
            return {
                "status": "failed",
                "sid": "",
                "error": f"Exotel HTTP {exc.code}" + (f": {err_body}" if err_body else ""),
                "updated_at": utc_now_iso(),
            }
        except urllib.error.URLError as exc:
            return {
                "status": "failed",
                "sid": "",
                "error": f"Exotel unreachable: {exc.reason}",
                "updated_at": utc_now_iso(),
            }
        except Exception as exc:
            return {
                "status": "failed",
                "sid": "",
                "error": str(exc)[:200],
                "updated_at": utc_now_iso(),
            }

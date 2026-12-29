"""Call history & conversation monitoring service for Dine Agent.

Integrates with:
- Sarvam AI Samvaad Voice Agents Analytics API:
  Base URL: https://apps.sarvam.ai/api/analytics/v1/{org_id}/{workspace_id}/{app_id}
  Auth header: X-API-Key: <workspace-api-key> (Bearer tokens are not accepted)
  Endpoints:
    GET .../interactions?start_datetime=...&end_datetime=...
    GET .../transcripts/{interaction_id}
    GET .../recordings/{interaction_id}   -> audio/wav stream
- Exotel Call Details API (optional fallback for Exotel RecordingUrl):
  GET https://{subdomain}/v1/Accounts/{account_sid}/Calls/{call_sid}.json
  Auth: HTTP Basic (api_key, api_token)

All credentials are read strictly from backend environment variables.
Never fabricates call records, transcripts, timestamps, or recording URLs.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import sqlite3
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional

IST_OFFSET = timedelta(hours=5, minutes=30)
IST_TZ = timezone(IST_OFFSET)

VALID_CALL_STATUSES = ("completed", "failed", "missed")
TELUGU_RE = re.compile(r"[\u0C00-\u0C7F]")
LATIN_RE = re.compile(r"[A-Za-z]")


def safe_doc_id(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        try:
            # Handle seconds vs milliseconds timestamps
            ts = value / 1000.0 if value > 1e12 else float(value)
            return datetime.fromtimestamp(ts, tz=timezone.utc)
        except (ValueError, OSError):
            return None
    text = str(value).strip()
    if not text:
        return None
    try:
        # Handle trailing Z
        normalized = text[:-1] + "+00:00" if text.endswith("Z") else text
        dt = datetime.fromisoformat(normalized)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


def to_utc_iso(value: Any) -> Optional[str]:
    dt = parse_iso_datetime(value)
    if not dt:
        return None
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_ist_date_key(value: Any) -> Optional[str]:
    dt = parse_iso_datetime(value)
    if not dt:
        return None
    return dt.astimezone(IST_TZ).strftime("%Y-%m-%d")


def mask_phone(raw_phone: Any) -> str:
    if raw_phone is None:
        return ""
    text = str(raw_phone).strip()
    if not text:
        return ""
    if "@" in text:
        local, domain = text.split("@", 1)
        if len(local) <= 2:
            return "*" * len(local) + "@" + domain
        return local[:2] + "•" * max(3, min(len(local) - 2, 6)) + "@" + domain
    digits = re.sub(r"\D", "", text)
    if len(digits) <= 4:
        return "•" * len(digits)
    prefix = "+" if text.startswith("+") else ""
    if text.startswith("+91") and len(digits) >= 12:
        return "+91••••••" + digits[-4:]
    return prefix + "•" * max(4, min(len(digits) - 4, 8)) + digits[-4:]


def normalize_call_status(raw_status: Any) -> str:
    if raw_status is None:
        return "completed"
    text = str(raw_status).strip().lower().replace("_", "-")
    if text in ("completed", "connected", "answered", "success", "ended"):
        return "completed"
    if text in ("no-answer", "noanswer", "busy", "missed", "canceled", "cancelled", "unanswered"):
        return "missed"
    if text in ("failed", "error", "rejected"):
        return "failed"
    return "completed"


def normalize_language(declared: Any, transcript: Optional[list[dict[str, Any]]] = None) -> str:
    if declared is not None:
        text = str(declared).strip().lower()
        if text in ("te", "te-in", "telugu"):
            return "Telugu"
        if text in ("en", "en-in", "en-us", "english"):
            return "English"
        if text and text not in ("unknown", "none", "null", "auto"):
            return str(declared).strip().title()

    if transcript:
        # Check language_name on messages first (from Sarvam Analytics API)
        seen_langs = set()
        combined_text_parts = []
        for msg in transcript:
            lang = str(msg.get("language") or "").strip().lower()
            if lang in ("telugu", "te", "te-in"):
                seen_langs.add("Telugu")
            elif lang in ("english", "en", "en-in"):
                seen_langs.add("English")
            elif lang:
                seen_langs.add(lang.title())
            content = str(msg.get("content") or "")
            if content:
                combined_text_parts.append(content)

        if "Telugu" in seen_langs:
            return "Telugu"
        if "English" in seen_langs:
            return "English"
        if seen_langs:
            return sorted(seen_langs)[0]

        joined = " ".join(combined_text_parts)
        if TELUGU_RE.search(joined):
            return "Telugu"
        if LATIN_RE.search(joined):
            return "English"

    return "Other"


def normalize_transcript_messages(raw: Any) -> list[dict[str, Any]]:
    """Normalize Sarvam/provider transcript payloads without fabricating fields."""
    if raw is None:
        return []
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return []
        try:
            raw = json.loads(stripped)
        except json.JSONDecodeError:
            return [{"role": "unknown", "content": stripped}]

    if isinstance(raw, dict):
        items = raw.get("messages") or raw.get("transcript") or raw.get("turns") or []
    elif isinstance(raw, list):
        items = raw
    else:
        return []

    messages: list[dict[str, Any]] = []
    for entry in items:
        if isinstance(entry, str):
            text = entry.strip()
            if text:
                messages.append({"role": "unknown", "content": text})
            continue
        if not isinstance(entry, dict):
            continue

        raw_role = str(entry.get("role") or entry.get("speaker") or "").strip().lower()
        if raw_role in ("user", "customer", "caller", "human"):
            role = "customer"
        elif raw_role in ("assistant", "agent", "ai", "bot", "system"):
            role = "assistant"
        else:
            role = "unknown"

        content = entry.get("content")
        if content is None:
            content = entry.get("text") or entry.get("message") or ""
        content_str = str(content).strip()
        if not content_str:
            continue

        msg: dict[str, Any] = {
            "role": role,
            "content": content_str,
        }
        if entry.get("turn_id") is not None:
            msg["turn_id"] = entry["turn_id"]
        if entry.get("language_name") or entry.get("language"):
            msg["language"] = str(entry.get("language_name") or entry.get("language"))
        ts = entry.get("timestamp") or entry.get("created_at") or entry.get("time")
        if ts:
            msg["timestamp"] = to_utc_iso(ts) or str(ts)

        messages.append(msg)

    return messages


def get_restaurant_id() -> str:
    return os.environ.get("RESTAURANT_ID", "default").strip() or "default"


def get_retention_days() -> int:
    raw = os.environ.get("CALL_RECORDING_RETENTION_DAYS", "90").strip()
    try:
        val = int(raw)
        return max(1, val)
    except ValueError:
        return 90


class ProviderConfig:
    """Reads provider credentials dynamically from environment variables."""

    @property
    def sarvam_api_key(self) -> str:
        return os.environ.get("SARVAM_API_KEY", "").strip()

    @property
    def sarvam_org_id(self) -> str:
        return os.environ.get("SARVAM_ORG_ID", "").strip()

    @property
    def sarvam_workspace_id(self) -> str:
        return os.environ.get("SARVAM_WORKSPACE_ID", "").strip()

    @property
    def sarvam_app_id(self) -> str:
        return os.environ.get("SARVAM_APP_ID", "").strip()

    @property
    def sarvam_analytics_base_url(self) -> str:
        return (
            os.environ.get("SARVAM_ANALYTICS_BASE_URL", "https://apps.sarvam.ai/api/analytics/v1")
            .strip()
            .rstrip("/")
        )

    @property
    def sarvam_configured(self) -> bool:
        return bool(
            self.sarvam_api_key
            and self.sarvam_org_id
            and self.sarvam_workspace_id
            and self.sarvam_app_id
        )

    @property
    def sarvam_base_path(self) -> str:
        return (
            f"{self.sarvam_analytics_base_url}"
            f"/{urllib.parse.quote(self.sarvam_org_id, safe='')}"
            f"/{urllib.parse.quote(self.sarvam_workspace_id, safe='')}"
            f"/{urllib.parse.quote(self.sarvam_app_id, safe='')}"
        )

    @property
    def exotel_account_sid(self) -> str:
        return os.environ.get("EXOTEL_ACCOUNT_SID", "").strip()

    @property
    def exotel_api_key(self) -> str:
        return os.environ.get("EXOTEL_API_KEY", "").strip()

    @property
    def exotel_api_token(self) -> str:
        return os.environ.get("EXOTEL_API_TOKEN", "").strip()

    @property
    def exotel_subdomain(self) -> str:
        return os.environ.get("EXOTEL_SUBDOMAIN", "api.exotel.com").strip() or "api.exotel.com"

    @property
    def exotel_configured(self) -> bool:
        return bool(self.exotel_account_sid and self.exotel_api_key and self.exotel_api_token)

    @property
    def storage_bucket(self) -> str:
        return os.environ.get("FIREBASE_STORAGE_BUCKET", "").strip()

    def status_summary(self) -> dict[str, bool]:
        return {
            "sarvam_analytics": self.sarvam_configured,
            "exotel_api": self.exotel_configured,
            "firebase_storage": bool(self.storage_bucket),
        }


class ProviderAPIError(Exception):
    def __init__(self, message: str, status_code: Optional[int] = None):
        super().__init__(message)
        self.status_code = status_code


class CallHistoryService:
    """Fetches and normalizes call analytics, transcripts, and recordings."""

    def __init__(self, config: Optional[ProviderConfig] = None, timeout_seconds: int = 20):
        self.config = config or ProviderConfig()
        self.timeout_seconds = timeout_seconds

    def _http_get(self, url: str, headers: dict[str, str]) -> tuple[bytes, str]:
        req = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_seconds) as resp:
                content_type = resp.headers.get("Content-Type", "application/octet-stream")
                return resp.read(), content_type
        except urllib.error.HTTPError as exc:
            raise ProviderAPIError(f"Provider returned HTTP {exc.code}", status_code=exc.code) from exc
        except urllib.error.URLError as exc:
            raise ProviderAPIError(f"Provider unreachable: {exc.reason}") from exc
        except TimeoutError as exc:
            raise ProviderAPIError("Provider request timed out") from exc

    def _sarvam_headers(self) -> dict[str, str]:
        return {
            "X-API-Key": self.config.sarvam_api_key,
            "Accept": "application/json",
        }

    def fetch_sarvam_interactions(
        self,
        start_dt: Optional[datetime] = None,
        end_dt: Optional[datetime] = None,
        filter_conditions: Optional[list[dict[str, Any]]] = None,
    ) -> list[dict[str, Any]]:
        if not self.config.sarvam_configured:
            raise ProviderAPIError(
                "Sarvam Analytics API is not configured. Set SARVAM_API_KEY, SARVAM_ORG_ID, SARVAM_WORKSPACE_ID, and SARVAM_APP_ID.",
                status_code=503,
            )

        now = datetime.now(IST_TZ)
        start = start_dt or (now - timedelta(days=7))
        end = end_dt or now

        params: dict[str, str] = {
            "start_datetime": start.isoformat(),
            "end_datetime": end.isoformat(),
        }
        if filter_conditions:
            params["filter_conditions"] = json.dumps(filter_conditions)

        url = f"{self.config.sarvam_base_path}/interactions?{urllib.parse.urlencode(params)}"
        raw_bytes, _ = self._http_get(url, self._sarvam_headers())
        try:
            payload = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProviderAPIError(f"Invalid JSON from Sarvam interactions API: {exc}") from exc

        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict):
            for key in ("interactions", "items", "data", "results"):
                val = payload.get(key)
                if isinstance(val, list):
                    return val
        return []

    def fetch_sarvam_transcript(self, interaction_id: str) -> list[dict[str, Any]]:
        if not self.config.sarvam_configured:
            raise ProviderAPIError("Sarvam Analytics API is not configured", status_code=503)

        encoded_id = urllib.parse.quote(interaction_id, safe="")
        url = f"{self.config.sarvam_base_path}/transcripts/{encoded_id}"
        raw_bytes, _ = self._http_get(url, self._sarvam_headers())
        try:
            payload = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProviderAPIError(f"Invalid JSON from Sarvam transcript API: {exc}") from exc
        return normalize_transcript_messages(payload)

    def fetch_sarvam_recording(self, interaction_id: str) -> tuple[bytes, str]:
        if not self.config.sarvam_configured:
            raise ProviderAPIError("Sarvam Analytics API is not configured", status_code=503)

        encoded_id = urllib.parse.quote(interaction_id, safe="")
        url = f"{self.config.sarvam_base_path}/recordings/{encoded_id}"
        headers = {
            "X-API-Key": self.config.sarvam_api_key,
            "Accept": "audio/wav, audio/mpeg, audio/*;q=0.9",
        }
        return self._http_get(url, headers)

    def _exotel_auth_header(self) -> str:
        token = f"{self.config.exotel_api_key}:{self.config.exotel_api_token}".encode("utf-8")
        return "Basic " + base64.b64encode(token).decode("ascii")

    def fetch_exotel_call_details(self, call_sid: str) -> dict[str, Any]:
        if not self.config.exotel_configured:
            raise ProviderAPIError("Exotel API is not configured", status_code=503)

        encoded_sid = urllib.parse.quote(call_sid, safe="")
        url = (
            f"https://{self.config.exotel_subdomain}/v1/Accounts/"
            f"{urllib.parse.quote(self.config.exotel_account_sid, safe='')}/Calls/{encoded_sid}.json"
        )
        raw_bytes, _ = self._http_get(
            url,
            {
                "Authorization": self._exotel_auth_header(),
                "Accept": "application/json",
            },
        )
        try:
            payload = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProviderAPIError(f"Invalid JSON from Exotel API: {exc}") from exc
        return payload.get("Call", payload) if isinstance(payload, dict) else {}

    def fetch_exotel_recording(self, recording_url: str) -> tuple[bytes, str]:
        headers = {"Accept": "audio/wav, audio/mpeg, audio/*;q=0.9"}
        if self.config.exotel_configured and "exotel" in recording_url.lower():
            headers["Authorization"] = self._exotel_auth_header()
        return self._http_get(recording_url, headers)

    def normalize_sarvam_interaction(self, raw: dict[str, Any]) -> Optional[dict[str, Any]]:
        call_id = str(raw.get("interaction_id") or raw.get("call_id") or "").strip()
        if not call_id:
            return None

        duration_raw = raw.get("duration_in_seconds")
        if duration_raw is None:
            duration_raw = raw.get("duration")
        try:
            duration_seconds = max(0, int(round(float(duration_raw)))) if duration_raw is not None else 0
        except (TypeError, ValueError):
            duration_seconds = 0

        started_at = to_utc_iso(
            raw.get("started_at")
            or raw.get("start_time")
            or raw.get("start_datetime")
            or raw.get("created_at")
        )
        ended_at = to_utc_iso(raw.get("ended_at") or raw.get("end_time") or raw.get("end_datetime"))
        if started_at and not ended_at and duration_seconds > 0:
            start_dt = parse_iso_datetime(started_at)
            if start_dt:
                ended_at = (start_dt + timedelta(seconds=duration_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")

        variables = raw.get("final_agent_variables") or raw.get("agent_variables") or {}
        if not isinstance(variables, dict):
            variables = {}

        phone = (
            raw.get("customer_phone")
            or raw.get("from_number")
            or raw.get("user_identifier")
            or raw.get("caller_id")
            or variables.get("phone")
            or ""
        )
        name = raw.get("customer_name") or variables.get("name") or ""
        transcript = normalize_transcript_messages(
            raw.get("interaction_transcript") or raw.get("transcript") or raw.get("messages")
        )
        declared_lang = raw.get("language") or raw.get("language_name") or raw.get("detected_language")
        status = normalize_call_status(raw.get("status") or raw.get("call_status"))

        order_id = str(raw.get("order_id") or variables.get("order_id") or "").strip()

        return {
            "call_id": call_id,
            "provider": "sarvam",
            "provider_call_sid": str(raw.get("call_sid") or raw.get("provider_call_sid") or "").strip(),
            "attempt_id": str(raw.get("attempt_id") or "").strip(),
            "customer_phone": str(phone).strip(),
            "customer_name": str(name).strip(),
            "started_at": started_at or utc_now_iso(),
            "ended_at": ended_at or "",
            "duration_seconds": duration_seconds,
            "language": normalize_language(declared_lang, transcript),
            "call_status": status,
            "transcript": transcript,
            "recording_available": bool(raw.get("recording_available", False)),
            "recording_url": str(raw.get("recording_url") or "").strip(),
            "recording_storage_path": str(raw.get("recording_storage_path") or "").strip(),
            "recording_content_type": str(raw.get("recording_content_type") or "").strip(),
            "order_id": order_id,
            "restaurant_id": get_restaurant_id(),
        }

    def normalize_sarvam_webhook(self, payload: dict[str, Any]) -> Optional[dict[str, Any]]:
        call_id = str(payload.get("interaction_id") or payload.get("attempt_id") or payload.get("call_id") or "").strip()
        if not call_id:
            return None

        duration_raw = payload.get("duration")
        if duration_raw is None:
            duration_raw = payload.get("duration_in_seconds")
        try:
            duration_seconds = max(0, int(round(float(duration_raw)))) if duration_raw is not None else 0
        except (TypeError, ValueError):
            duration_seconds = 0

        variables = payload.get("final_agent_variables") or {}
        if not isinstance(variables, dict):
            variables = {}

        transcript = normalize_transcript_messages(
            payload.get("interaction_transcript") or payload.get("transcript") or payload.get("messages")
        )
        ended_at = to_utc_iso(payload.get("ended_at") or payload.get("timestamp")) or utc_now_iso()
        started_at = to_utc_iso(payload.get("started_at"))
        if not started_at:
            end_dt = parse_iso_datetime(ended_at)
            started_at = (
                (end_dt - timedelta(seconds=duration_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")
                if end_dt
                else ended_at
            )

        return {
            "call_id": call_id,
            "provider": "sarvam",
            "attempt_id": str(payload.get("attempt_id") or "").strip(),
            "provider_call_sid": str(payload.get("call_sid") or "").strip(),
            "customer_phone": str(
                payload.get("customer_phone")
                or payload.get("user_identifier")
                or payload.get("from_number")
                or variables.get("phone")
                or ""
            ).strip(),
            "customer_name": str(payload.get("customer_name") or variables.get("name") or "").strip(),
            "started_at": started_at,
            "ended_at": ended_at,
            "duration_seconds": duration_seconds,
            "language": normalize_language(payload.get("language") or payload.get("language_name"), transcript),
            "call_status": normalize_call_status(payload.get("status")),
            "transcript": transcript,
            "recording_available": bool(payload.get("recording_url")),
            "recording_url": str(payload.get("recording_url") or "").strip(),
            "recording_storage_path": "",
            "recording_content_type": "",
            "order_id": str(payload.get("order_id") or variables.get("order_id") or "").strip(),
            "restaurant_id": get_restaurant_id(),
        }

    def normalize_exotel_webhook(self, payload: dict[str, Any]) -> Optional[dict[str, Any]]:
        call_sid = str(payload.get("CallSid") or payload.get("call_sid") or "").strip()
        if not call_sid:
            return None

        duration_raw = payload.get("DialCallDuration") or payload.get("Duration") or payload.get("ConversationDuration")
        try:
            duration_seconds = max(0, int(round(float(duration_raw)))) if duration_raw is not None else 0
        except (TypeError, ValueError):
            duration_seconds = 0

        date_updated = to_utc_iso(payload.get("DateUpdated") or payload.get("EndTime")) or utc_now_iso()
        started_at = to_utc_iso(payload.get("StartTime") or payload.get("DateCreated"))
        if not started_at:
            end_dt = parse_iso_datetime(date_updated)
            started_at = (
                (end_dt - timedelta(seconds=duration_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")
                if end_dt
                else date_updated
            )

        rec_url = str(
            payload.get("RecordingUrl")
            or payload.get("Stream[RecordingUrl]")
            or payload.get("recording_url")
            or ""
        ).strip()

        return {
            "call_id": call_sid,
            "provider": "exotel",
            "provider_call_sid": call_sid,
            "attempt_id": "",
            "customer_phone": str(payload.get("From") or payload.get("CallFrom") or "").strip(),
            "customer_name": "",
            "started_at": started_at,
            "ended_at": date_updated,
            "duration_seconds": duration_seconds,
            "language": "Other",
            "call_status": normalize_call_status(payload.get("Status") or payload.get("DialCallStatus")),
            "transcript": [],
            "recording_available": bool(rec_url),
            "recording_url": rec_url,
            "recording_storage_path": "",
            "recording_content_type": "",
            "order_id": "",
            "restaurant_id": get_restaurant_id(),
        }


class CallHistoryRepository:
    """Stores call_history in Firestore (with optional private Firebase Storage) or SQLite."""

    def __init__(
        self,
        get_firestore_db: Callable[[], Any],
        get_sqlite_conn: Callable[[], Any],
        local_recordings_dir: Path,
        config: Optional[ProviderConfig] = None,
    ):
        self._get_firestore = get_firestore_db
        self._get_sqlite_conn = get_sqlite_conn
        self.local_recordings_dir = local_recordings_dir
        self.config = config or ProviderConfig()
        # In-memory cache keyed by restaurant_id to avoid repeated Firestore collection streams
        self._calls_cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}
        self._calls_cache_ttl = 300.0

    def invalidate_cache(self, restaurant_id: Optional[str] = None) -> None:
        if restaurant_id:
            self._calls_cache.pop(restaurant_id, None)
        else:
            self._calls_cache.clear()

    def init_sqlite_table(self, conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS call_history (
                call_id TEXT PRIMARY KEY,
                provider TEXT NOT NULL DEFAULT 'sarvam',
                provider_call_sid TEXT DEFAULT '',
                attempt_id TEXT DEFAULT '',
                customer_phone TEXT DEFAULT '',
                customer_name TEXT DEFAULT '',
                started_at TEXT NOT NULL,
                ended_at TEXT DEFAULT '',
                duration_seconds INTEGER NOT NULL DEFAULT 0,
                language TEXT NOT NULL DEFAULT 'Other',
                call_status TEXT NOT NULL DEFAULT 'completed',
                transcript TEXT NOT NULL DEFAULT '[]',
                recording_storage_path TEXT DEFAULT '',
                recording_url TEXT DEFAULT '',
                recording_content_type TEXT DEFAULT '',
                recording_available INTEGER NOT NULL DEFAULT 0,
                order_id TEXT DEFAULT '',
                restaurant_id TEXT NOT NULL DEFAULT 'default',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )

    def _merge_records(self, existing: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
        merged = dict(existing)
        merged["call_id"] = incoming["call_id"]
        merged["provider"] = incoming.get("provider") or existing.get("provider") or "sarvam"
        merged["restaurant_id"] = (
            existing.get("restaurant_id")
            or incoming.get("restaurant_id")
            or get_restaurant_id()
        )

        # Prefer non-empty incoming strings without wiping existing data
        for field in (
            "provider_call_sid",
            "attempt_id",
            "customer_phone",
            "customer_name",
            "started_at",
            "ended_at",
            "recording_storage_path",
            "recording_url",
            "recording_content_type",
            "order_id",
        ):
            val = incoming.get(field)
            if val is not None and str(val).strip() != "":
                merged[field] = str(val).strip()
            elif field not in merged:
                merged[field] = ""

        # Duration: keep max known positive duration
        inc_dur = int(incoming.get("duration_seconds") or 0)
        ext_dur = int(existing.get("duration_seconds") or 0)
        merged["duration_seconds"] = inc_dur if inc_dur >= ext_dur else ext_dur

        # Transcript: keep richer transcript if incoming is empty
        inc_tr = incoming.get("transcript")
        ext_tr = existing.get("transcript")
        if isinstance(inc_tr, str):
            inc_tr = normalize_transcript_messages(inc_tr)
        if isinstance(ext_tr, str):
            ext_tr = normalize_transcript_messages(ext_tr)
        if isinstance(inc_tr, list) and len(inc_tr) > 0:
            merged["transcript"] = inc_tr
        else:
            merged["transcript"] = ext_tr if isinstance(ext_tr, list) else []

        # Language: prefer specific language over "Other"
        inc_lang = str(incoming.get("language") or "Other")
        ext_lang = str(existing.get("language") or "Other")
        if inc_lang != "Other":
            merged["language"] = inc_lang
        elif ext_lang != "Other":
            merged["language"] = ext_lang
        else:
            merged["language"] = normalize_language(None, merged["transcript"])

        # Status: keep explicit status (prefer completed if already completed)
        inc_status = normalize_call_status(incoming.get("call_status"))
        ext_status = existing.get("call_status")
        if ext_status == "completed" and inc_status != "completed":
            merged["call_status"] = "completed"
        else:
            merged["call_status"] = inc_status

        merged["recording_available"] = bool(
            incoming.get("recording_available")
            or existing.get("recording_available")
            or merged.get("recording_storage_path")
            or merged.get("recording_url")
        )
        now = utc_now_iso()
        merged["created_at"] = existing.get("created_at") or now
        merged["updated_at"] = now
        return merged

    def get_raw_call(self, call_id: str, restaurant_id: Optional[str] = None) -> Optional[dict[str, Any]]:
        target_rest = restaurant_id or get_restaurant_id()
        fs = self._get_firestore()
        if fs is not None:
            snap = fs.collection("call_history").document(safe_doc_id(call_id)).get()
            if not snap.exists:
                return None
            data = snap.to_dict() or {}
            if data.get("restaurant_id", "default") != target_rest:
                return None
            if isinstance(data.get("transcript"), str):
                data["transcript"] = normalize_transcript_messages(data["transcript"])
            return data

        with self._get_sqlite_conn() as conn:
            row = conn.execute(
                "SELECT * FROM call_history WHERE call_id = ? AND restaurant_id = ?",
                (call_id, target_rest),
            ).fetchone()
        if not row:
            return None
        data = dict(row)
        data["recording_available"] = bool(data.get("recording_available"))
        data["transcript"] = normalize_transcript_messages(data.get("transcript"))
        return data

    def upsert_call(self, incoming: dict[str, Any]) -> dict[str, Any]:
        call_id = str(incoming.get("call_id") or "").strip()
        if not call_id:
            raise ValueError("call_id is required")

        restaurant_id = incoming.get("restaurant_id") or get_restaurant_id()
        existing = self.get_raw_call(call_id, restaurant_id=restaurant_id) or {}
        merged = self._merge_records(existing, incoming)

        fs = self._get_firestore()
        if fs is not None:
            fs.collection("call_history").document(safe_doc_id(call_id)).set(merged)
            self.invalidate_cache(restaurant_id)
            return merged

        with self._get_sqlite_conn() as conn:
            conn.execute(
                """
                INSERT INTO call_history (
                    call_id, provider, provider_call_sid, attempt_id,
                    customer_phone, customer_name, started_at, ended_at,
                    duration_seconds, language, call_status, transcript,
                    recording_storage_path, recording_url, recording_content_type,
                    recording_available, order_id, restaurant_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(call_id) DO UPDATE SET
                    provider = excluded.provider,
                    provider_call_sid = excluded.provider_call_sid,
                    attempt_id = excluded.attempt_id,
                    customer_phone = excluded.customer_phone,
                    customer_name = excluded.customer_name,
                    started_at = excluded.started_at,
                    ended_at = excluded.ended_at,
                    duration_seconds = excluded.duration_seconds,
                    language = excluded.language,
                    call_status = excluded.call_status,
                    transcript = excluded.transcript,
                    recording_storage_path = excluded.recording_storage_path,
                    recording_url = excluded.recording_url,
                    recording_content_type = excluded.recording_content_type,
                    recording_available = excluded.recording_available,
                    order_id = excluded.order_id,
                    updated_at = excluded.updated_at
                """,
                (
                    merged["call_id"],
                    merged["provider"],
                    merged["provider_call_sid"],
                    merged["attempt_id"],
                    merged["customer_phone"],
                    merged["customer_name"],
                    merged["started_at"],
                    merged["ended_at"],
                    int(merged["duration_seconds"]),
                    merged["language"],
                    merged["call_status"],
                    json.dumps(merged["transcript"], ensure_ascii=False),
                    merged["recording_storage_path"],
                    merged["recording_url"],
                    merged["recording_content_type"],
                    1 if merged["recording_available"] else 0,
                    merged["order_id"],
                    merged["restaurant_id"],
                    merged["created_at"],
                    merged["updated_at"],
                ),
            )
        return merged

    def link_order(
        self,
        call_id: str,
        order_id: int | str,
        customer_name: str = "",
        customer_phone: str = "",
    ) -> None:
        if not call_id:
            return
        self.upsert_call(
            {
                "call_id": call_id,
                "provider": "sarvam",
                "customer_name": customer_name,
                "customer_phone": customer_phone,
                "order_id": str(order_id),
                "call_status": "completed",
                "started_at": utc_now_iso(),
            }
        )

    def _list_all_raw(self, restaurant_id: Optional[str] = None) -> list[dict[str, Any]]:
        import time as _time

        target_rest = restaurant_id or get_restaurant_id()
        fs = self._get_firestore()
        if fs is not None:
            cached = self._calls_cache.get(target_rest)
            if cached and _time.monotonic() < cached[0]:
                return list(cached[1])
            docs = []
            for snap in fs.collection("call_history").stream():
                data = snap.to_dict() or {}
                if data.get("restaurant_id", "default") != target_rest:
                    continue
                if isinstance(data.get("transcript"), str):
                    data["transcript"] = normalize_transcript_messages(data["transcript"])
                docs.append(data)
            self._calls_cache[target_rest] = (_time.monotonic() + self._calls_cache_ttl, docs)
            return list(docs)

        with self._get_sqlite_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM call_history WHERE restaurant_id = ?",
                (target_rest,),
            ).fetchall()
        result = []
        for row in rows:
            data = dict(row)
            data["recording_available"] = bool(data.get("recording_available"))
            data["transcript"] = normalize_transcript_messages(data.get("transcript"))
            result.append(data)
        return result

    def list_calls(
        self,
        date_filter: Optional[str] = None,
        status_filter: Optional[str] = None,
        language_filter: Optional[str] = None,
        search: Optional[str] = None,
        page: int = 1,
        page_size: int = 20,
        restaurant_id: Optional[str] = None,
    ) -> dict[str, Any]:
        page = max(1, page)
        page_size = max(1, min(100, page_size))

        all_calls = self._list_all_raw(restaurant_id=restaurant_id)
        all_calls.sort(key=lambda r: str(r.get("started_at") or r.get("created_at") or ""), reverse=True)

        # Statistics respect date filter (as requested)
        stats_pool = all_calls
        if date_filter:
            stats_pool = [c for c in all_calls if to_ist_date_key(c.get("started_at")) == date_filter]

        stats = {
            "total_calls": len(stats_pool),
            "successful_calls": sum(1 for c in stats_pool if c.get("call_status") == "completed"),
            "orders_placed": sum(1 for c in stats_pool if bool(str(c.get("order_id") or "").strip())),
            "missed_failed_calls": sum(
                1 for c in stats_pool if c.get("call_status") in ("missed", "failed")
            ),
            "total_duration_seconds": sum(int(c.get("duration_seconds") or 0) for c in stats_pool),
        }

        filtered = stats_pool
        if status_filter and status_filter.lower() != "all":
            sf = status_filter.strip().lower()
            filtered = [c for c in filtered if str(c.get("call_status", "")).lower() == sf]

        if language_filter and language_filter.lower() != "all":
            lf = language_filter.strip().lower()
            filtered = [c for c in filtered if str(c.get("language", "")).lower() == lf]

        if search:
            q = search.strip().lower()
            filtered = [
                c
                for c in filtered
                if q in str(c.get("call_id", "")).lower()
                or q in str(c.get("customer_phone", "")).lower()
                or q in str(c.get("customer_name", "")).lower()
                or q in str(c.get("order_id", "")).lower()
            ]

        total = len(filtered)
        start = (page - 1) * page_size
        end = start + page_size
        slice_items = filtered[start:end]

        return {
            "items": [self.serialize_summary(c) for c in slice_items],
            "total": total,
            "page": page,
            "page_size": page_size,
            "has_more": end < total,
            "stats": stats,
        }

    def serialize_summary(self, call: dict[str, Any]) -> dict[str, Any]:
        order_id = str(call.get("order_id") or "").strip()
        transcript = call.get("transcript") or []
        return {
            "call_id": call.get("call_id", ""),
            "provider": call.get("provider", "sarvam"),
            "customer_phone_masked": mask_phone(call.get("customer_phone")),
            "customer_name": call.get("customer_name", ""),
            "started_at": call.get("started_at", ""),
            "ended_at": call.get("ended_at", ""),
            "duration_seconds": int(call.get("duration_seconds") or 0),
            "language": call.get("language", "Other"),
            "call_status": call.get("call_status", "completed"),
            "order_status": "Placed" if order_id else "Not Placed",
            "order_id": order_id,
            "recording_available": bool(call.get("recording_available")),
            "transcript_count": len(transcript) if isinstance(transcript, list) else 0,
        }

    def store_recording_bytes(
        self,
        call_id: str,
        data: bytes,
        content_type: str = "audio/wav",
    ) -> str:
        ext = "mp3" if "mpeg" in content_type.lower() or "mp3" in content_type.lower() else "wav"
        rel_path = f"call-recordings/{safe_doc_id(call_id)}/recording.{ext}"

        fs = self._get_firestore()
        if fs is not None and self.config.storage_bucket:
            from firebase_admin import storage

            bucket = storage.bucket(self.config.storage_bucket)
            blob = bucket.blob(rel_path)
            blob.upload_from_string(data, content_type=content_type)
            # Private by default: NEVER call blob.make_public()
            return f"gs://{self.config.storage_bucket}/{rel_path}"

        target = self.local_recordings_dir / safe_doc_id(call_id) / f"recording.{ext}"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        return f"local://{safe_doc_id(call_id)}/recording.{ext}"

    def load_stored_recording(
        self,
        storage_path: str,
        content_type: str = "audio/wav",
    ) -> Optional[tuple[bytes, str, Optional[str]]]:
        """Returns (bytes, content_type, optional_signed_url) from private storage."""
        if not storage_path:
            return None

        if storage_path.startswith("gs://"):
            if not self.config.storage_bucket:
                return None
            without_scheme = storage_path[len("gs://") :]
            parts = without_scheme.split("/", 1)
            if len(parts) != 2:
                return None
            bucket_name, blob_name = parts
            from firebase_admin import storage

            bucket = storage.bucket(bucket_name)
            blob = bucket.blob(blob_name)
            if not blob.exists():
                return None
            try:
                signed_url = blob.generate_signed_url(
                    version="v4",
                    expiration=timedelta(minutes=15),
                    method="GET",
                )
                return b"", content_type or "audio/wav", signed_url
            except Exception:
                return blob.download_as_bytes(), content_type or "audio/wav", None

        if storage_path.startswith("local://"):
            rel = storage_path[len("local://") :]
            full_path = (self.local_recordings_dir / rel).resolve()
            if not str(full_path).startswith(str(self.local_recordings_dir.resolve())):
                return None
            if not full_path.exists():
                return None
            return full_path.read_bytes(), content_type or "audio/wav", None

        return None

    def delete_recording(self, call_id: str, restaurant_id: Optional[str] = None) -> bool:
        record = self.get_raw_call(call_id, restaurant_id=restaurant_id)
        if not record:
            return False

        storage_path = str(record.get("recording_storage_path") or "")
        if storage_path.startswith("gs://"):
            without_scheme = storage_path[len("gs://") :]
            parts = without_scheme.split("/", 1)
            if len(parts) == 2:
                from firebase_admin import storage

                blob = storage.bucket(parts[0]).blob(parts[1])
                if blob.exists():
                    blob.delete()
        elif storage_path.startswith("local://"):
            rel = storage_path[len("local://") :]
            full_path = (self.local_recordings_dir / rel).resolve()
            if str(full_path).startswith(str(self.local_recordings_dir.resolve())) and full_path.exists():
                full_path.unlink()

        record["recording_storage_path"] = ""
        record["recording_url"] = ""
        record["recording_content_type"] = ""
        record["recording_available"] = False
        record["updated_at"] = utc_now_iso()

        fs = self._get_firestore()
        if fs is not None:
            fs.collection("call_history").document(safe_doc_id(call_id)).update(
                {
                    "recording_storage_path": "",
                    "recording_url": "",
                    "recording_content_type": "",
                    "recording_available": False,
                    "updated_at": record["updated_at"],
                }
            )
            self.invalidate_cache(record.get("restaurant_id") or get_restaurant_id())
            return True

        with self._get_sqlite_conn() as conn:
            conn.execute(
                """
                UPDATE call_history
                SET recording_storage_path = '',
                    recording_url = '',
                    recording_content_type = '',
                    recording_available = 0,
                    updated_at = ?
                WHERE call_id = ? AND restaurant_id = ?
                """,
                (record["updated_at"], call_id, record.get("restaurant_id") or get_restaurant_id()),
            )
        return True

    def delete_call(self, call_id: str, restaurant_id: Optional[str] = None) -> bool:
        target_rest = restaurant_id or get_restaurant_id()
        record = self.get_raw_call(call_id, restaurant_id=target_rest)
        if not record:
            return False

        # Clean up stored recording first (best-effort)
        storage_path = str(record.get("recording_storage_path") or "")
        if storage_path.startswith("gs://"):
            without_scheme = storage_path[len("gs://") :]
            parts = without_scheme.split("/", 1)
            if len(parts) == 2:
                try:
                    from firebase_admin import storage

                    blob = storage.bucket(parts[0]).blob(parts[1])
                    if blob.exists():
                        blob.delete()
                except Exception:
                    pass
        elif storage_path.startswith("local://"):
            rel = storage_path[len("local://") :]
            full_path = (self.local_recordings_dir / rel).resolve()
            if str(full_path).startswith(str(self.local_recordings_dir.resolve())) and full_path.exists():
                try:
                    full_path.unlink()
                except OSError:
                    pass

        fs = self._get_firestore()
        if fs is not None:
            fs.collection("call_history").document(safe_doc_id(call_id)).delete()
            self.invalidate_cache(target_rest)
            return True

        with self._get_sqlite_conn() as conn:
            cursor = conn.execute(
                "DELETE FROM call_history WHERE call_id = ? AND restaurant_id = ?",
                (call_id, target_rest),
            )
        return cursor.rowcount > 0

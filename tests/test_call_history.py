"""Automated tests for Dine Agent Call History & Conversation Monitoring.

Uses isolated temporary SQLite storage and mock provider payloads only.
Never modifies production orders.db or Firebase.
"""

import json
import os
import tempfile
import unittest
from pathlib import Path

os.environ["API_KEY"] = "test-secret-api-key"
os.environ["SARVAM_WEBHOOK_SECRET"] = "test-sarvam-webhook-secret"
os.environ["EXOTEL_WEBHOOK_SECRET"] = "test-exotel-webhook-secret"
os.environ["RESTAURANT_ID"] = "rest-alpha"

import pizza_point_backend as backend
from services.call_history_service import (
    CallHistoryRepository,
    CallHistoryService,
    mask_phone,
    normalize_language,
    normalize_transcript_messages,
)


class TestCallHistory(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        tmp_path = Path(self.tmpdir.name)
        self.orig_db_path = backend.DB_PATH
        self.orig_rec_dir = backend.RECORDINGS_DIR
        self.orig_fs = backend.firestore_db
        self.orig_repo = backend.call_repo

        backend.DB_PATH = tmp_path / "test_orders.db"
        backend.RECORDINGS_DIR = tmp_path / "recordings"
        backend.firestore_db = None
        backend.call_repo = CallHistoryRepository(
            get_firestore_db=lambda: None,
            get_sqlite_conn=backend.get_db,
            local_recordings_dir=backend.RECORDINGS_DIR,
            config=backend.provider_config,
        )
        backend.init_db()
        self.svc = CallHistoryService()

    def tearDown(self):
        backend.DB_PATH = self.orig_db_path
        backend.RECORDINGS_DIR = self.orig_rec_dir
        backend.firestore_db = self.orig_fs
        backend.call_repo = self.orig_repo
        self.tmpdir.cleanup()

    def test_phone_masking(self):
        self.assertEqual(mask_phone("+919876543210"), "+91••••••3210")
        self.assertTrue(mask_phone("cchdineshprakash@gmail.com").endswith("@gmail.com"))
        self.assertNotIn("987654", mask_phone("+919876543210"))

    def test_telugu_call_and_utf8_transcript(self):
        payload = {
            "interaction_id": "20261229/te-call-001",
            "status": "connected",
            "duration": 95,
            "user_identifier": "+919876543210",
            "final_agent_variables": {"name": "Dinesh"},
            "interaction_transcript": [
                {"turn_id": 1, "role": "assistant", "content": "నమస్కారం! Dine Agent కు స్వాగతం.", "language_name": "Telugu"},
                {"turn_id": 2, "role": "user", "content": "ఒక veg pizza కావాలి.", "language_name": "Telugu"},
            ],
        }
        norm = self.svc.normalize_sarvam_webhook(payload)
        saved = backend.call_repo.upsert_call(norm)
        self.assertEqual(saved["language"], "Telugu")
        self.assertEqual(saved["call_status"], "completed")
        self.assertEqual(saved["duration_seconds"], 95)

        detail = backend._build_call_detail("20261229/te-call-001")
        self.assertEqual(detail["transcript"][0]["content"], "నమస్కారం! Dine Agent కు స్వాగతం.")
        self.assertEqual(detail["transcript"][1]["role"], "customer")
        self.assertFalse(detail["recording_available"])

    def test_english_call_with_order_link(self):
        # Create a real order via SQLite directly matching /order logic
        call_id = "20261229/en-order-002"
        with backend.get_db() as conn:
            cur = conn.execute(
                "INSERT INTO orders (call_id, name, phone, address, items, total, status, created) VALUES (?, ?, ?, ?, ?, ?, 'New', ?)",
                (call_id, "Ravi", "9876500001", "12 MG Road", json.dumps([{"name": "veg pizza", "qty": 1}]), 179, "2026-12-29T10:00:00Z"),
            )
            order_id = cur.lastrowid

        norm = self.svc.normalize_sarvam_webhook(
            {
                "interaction_id": call_id,
                "status": "connected",
                "duration": 62,
                "customer_phone": "+919876500001",
                "final_agent_variables": {"name": "Ravi", "order_id": str(order_id)},
                "interaction_transcript": [
                    {"role": "assistant", "content": "Hello, welcome to Dine Agent!", "language_name": "English"},
                    {"role": "user", "content": "One veg pizza please.", "language_name": "English"},
                ],
            }
        )
        backend.call_repo.upsert_call(norm)

        detail = backend._build_call_detail(call_id)
        self.assertEqual(detail["order_status"], "Placed")
        self.assertEqual(detail["order_id"], str(order_id))
        self.assertIsNotNone(detail["associated_order"])
        self.assertEqual(detail["associated_order"]["total"], 179)

    def test_call_without_order_and_failed_and_missed(self):
        backend.call_repo.upsert_call(
            self.svc.normalize_sarvam_webhook(
                {
                    "interaction_id": "20261229/no-order",
                    "status": "connected",
                    "duration": 20,
                    "customer_phone": "+919876500002",
                }
            )
        )
        backend.call_repo.upsert_call(
            self.svc.normalize_sarvam_webhook(
                {
                    "interaction_id": "20261229/failed-01",
                    "status": "failed",
                    "duration": 0,
                    "customer_phone": "+919876500003",
                }
            )
        )
        backend.call_repo.upsert_call(
            self.svc.normalize_exotel_webhook(
                {
                    "CallSid": "exo-missed-01",
                    "Status": "no-answer",
                    "From": "+919876500004",
                    "Duration": "0",
                }
            )
        )

        res = backend.call_repo.list_calls()
        self.assertEqual(res["stats"]["total_calls"], 3)
        self.assertEqual(res["stats"]["successful_calls"], 1)
        self.assertEqual(res["stats"]["missed_failed_calls"], 2)
        self.assertEqual(res["stats"]["orders_placed"], 0)
        self.assertEqual(res["items"][0]["order_status"], "Not Placed")

    def test_duplicate_webhook_is_idempotent(self):
        payload = {
            "interaction_id": "20261229/dup-001",
            "status": "connected",
            "duration": 50,
            "customer_phone": "+919876511111",
            "interaction_transcript": [{"role": "user", "content": "Hello"}],
        }
        backend.call_repo.upsert_call(self.svc.normalize_sarvam_webhook(payload))
        # Repeat webhook with empty transcript and shorter duration must not overwrite richer data
        payload2 = {
            "interaction_id": "20261229/dup-001",
            "status": "connected",
            "duration": 10,
            "customer_phone": "+919876511111",
            "interaction_transcript": [],
        }
        backend.call_repo.upsert_call(self.svc.normalize_sarvam_webhook(payload2))

        res = backend.call_repo.list_calls()
        self.assertEqual(res["total"], 1)
        detail = backend._build_call_detail("20261229/dup-001")
        self.assertEqual(detail["duration_seconds"], 50)
        self.assertEqual(len(detail["transcript"]), 1)

    def test_recording_store_stream_and_delete(self):
        call_id = "20261229/rec-001"
        fake_wav = b"RIFF\x24\x00\x00\x00WAVEfmt "
        path = backend.call_repo.store_recording_bytes(call_id, fake_wav, "audio/wav")
        backend.call_repo.upsert_call(
            {
                "call_id": call_id,
                "provider": "sarvam",
                "call_status": "completed",
                "started_at": "2026-12-29T10:00:00Z",
                "recording_storage_path": path,
                "recording_content_type": "audio/wav",
                "recording_available": True,
            }
        )
        resp = backend._resolve_recording_response(call_id, download=True)
        self.assertEqual(resp.body, fake_wav)
        self.assertIn("attachment;", resp.headers.get("content-disposition", ""))

        self.assertTrue(backend.call_repo.delete_recording(call_id))
        detail = backend._build_call_detail(call_id)
        self.assertFalse(detail["recording_available"])

    def test_missing_recording_returns_404(self):
        backend.call_repo.upsert_call(
            {
                "call_id": "20261229/no-rec",
                "provider": "sarvam",
                "call_status": "completed",
                "started_at": "2026-12-29T10:00:00Z",
            }
        )
        with self.assertRaises(backend.HTTPException) as ctx:
            backend._resolve_recording_response("20261229/no-rec")
        self.assertEqual(ctx.exception.status_code, 404)

    def test_unauthorized_api_and_webhook_rejected(self):
        with self.assertRaises(backend.HTTPException) as ctx:
            backend.verify_api_key("wrong-key")
        self.assertEqual(ctx.exception.status_code, 401)

        with self.assertRaises(backend.HTTPException) as ctx:
            backend._verify_webhook_secret("SARVAM_WEBHOOK_SECRET", "bad-secret", None, None)
        self.assertEqual(ctx.exception.status_code, 401)

        # Valid webhook secret passes
        backend._verify_webhook_secret("SARVAM_WEBHOOK_SECRET", "test-sarvam-webhook-secret", None, None)

    def test_multi_restaurant_isolation(self):
        backend.call_repo.upsert_call(
            {
                "call_id": "call-other-rest",
                "provider": "sarvam",
                "call_status": "completed",
                "started_at": "2026-12-29T10:00:00Z",
                "restaurant_id": "rest-beta",
            }
        )
        # Default restaurant_id is rest-alpha -> must not see rest-beta calls
        self.assertIsNone(backend.call_repo.get_raw_call("call-other-rest", restaurant_id="rest-alpha"))
        self.assertEqual(backend.call_repo.list_calls(restaurant_id="rest-alpha")["total"], 0)
        self.assertEqual(backend.call_repo.list_calls(restaurant_id="rest-beta")["total"], 1)

    def test_delete_call_removes_record_and_recording(self):
        call_id = "20261229/del-001"
        path = backend.call_repo.store_recording_bytes(call_id, b"RIFFtest", "audio/wav")
        backend.call_repo.upsert_call(
            {
                "call_id": call_id,
                "provider": "sarvam",
                "call_status": "completed",
                "started_at": "2026-12-29T10:00:00Z",
                "recording_storage_path": path,
                "recording_available": True,
            }
        )
        self.assertTrue(backend.call_repo.delete_call(call_id))
        self.assertIsNone(backend.call_repo.get_raw_call(call_id))
        self.assertFalse(backend.call_repo.delete_call(call_id))

    def test_language_detection_and_transcript_normalization(self):
        msgs = normalize_transcript_messages([{"role": "user", "content": "పిజ్జా ధర ఎంత?"}])
        self.assertEqual(normalize_language(None, msgs), "Telugu")
        self.assertNotIn("timestamp", msgs[0])  # Never invents timestamps


if __name__ == "__main__":
    unittest.main()

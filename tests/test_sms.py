"""Automated tests for Dine Agent automatic delivery-time SMS notifications.

Uses isolated temp SQLite DB and mocked Exotel HTTP calls.
"""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

os.environ["API_KEY"] = "test-secret-api-key"
os.environ["ORDER_PREP_TIME_MINUTES"] = "20"
os.environ["ORDER_DELIVERY_TIME_MINUTES"] = "25"
os.environ["SEND_STATUS_SMS"] = "true"

import pizza_point_backend as backend
from services.sms_service import (
    SMSConfig,
    build_order_confirmation_sms,
    build_status_sms,
    calculate_eta,
    format_ist_eta,
    normalize_sms_phone,
)


class TestSMSNotifications(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        tmp_path = Path(self.tmpdir.name)
        self.orig_db = backend.DB_PATH
        self.orig_fs = backend.firestore_db
        backend.DB_PATH = tmp_path / "sms_test.db"
        backend.firestore_db = None
        backend.init_db()

    def tearDown(self):
        backend.DB_PATH = self.orig_db
        backend.firestore_db = self.orig_fs
        self.tmpdir.cleanup()

    def test_eta_calculation_and_ist_format(self):
        eta_utc, minutes = calculate_eta("2026-12-29T18:00:00Z", SMSConfig())
        self.assertEqual(minutes, 45)
        self.assertEqual(eta_utc, "2026-12-29T18:45:00Z")
        self.assertEqual(format_ist_eta(eta_utc), "12:15 AM IST")

    def test_eta_not_invented_when_zero(self):
        with patch.dict(os.environ, {"ORDER_PREP_TIME_MINUTES": "0", "ORDER_DELIVERY_TIME_MINUTES": "0"}):
            eta_utc, minutes = calculate_eta("2026-12-29T18:00:00Z", SMSConfig())
            self.assertIsNone(eta_utc)
            self.assertIsNone(minutes)

    def test_phone_normalization(self):
        self.assertEqual(normalize_sms_phone("9876543210"), "+919876543210")
        self.assertEqual(normalize_sms_phone("+91 98765-43210"), "+919876543210")
        self.assertIsNone(normalize_sms_phone("cchdineshprakash@gmail.com"))
        self.assertIsNone(normalize_sms_phone(""))
        self.assertIsNone(normalize_sms_phone(None))

    def test_confirmation_and_status_sms_text(self):
        order = {
            "id": 7,
            "items": json.dumps([{"name": "veg pizza", "qty": 2}, {"name": "cold drink", "qty": 1}]),
            "total": 368,
            "payment_method": "Cash on Delivery",
            "estimated_delivery_at": "2026-12-29T18:45:00Z",
        }
        msg = build_order_confirmation_sms(order)
        self.assertIn("#7", msg)
        self.assertIn("2x Veg Pizza", msg)
        self.assertIn("Rs.368", msg)
        self.assertIn("Cash on Delivery", msg)
        self.assertIn("12:15 AM IST", msg)

        self.assertIn("prepared", build_status_sms("Preparing", order))
        self.assertIn("ready", build_status_sms("Ready", order))
        self.assertIn("out for delivery", build_status_sms("Out for Delivery", order))
        self.assertIsNone(build_status_sms("Delivered", order))

    def test_duplicate_sms_prevented_and_manual_resend_allowed(self):
        with backend.get_db() as conn:
            conn.execute(
                """
                INSERT INTO orders (
                    call_id, name, phone, address, items, total, payment_method,
                    status, created, estimated_delivery_at, estimated_delivery_minutes,
                    sms_status, sms_sent_events
                ) VALUES ('c1', 'Ravi', '9876543210', 'MG Road', '[{"name":"veg pizza","qty":1}]',
                          179, 'UPI', 'New', '2026-12-29T18:00:00Z', '2026-12-29T18:45:00Z', 45,
                          'pending', '[]')
                """
            )

        with patch.object(
            backend.sms_service,
            "send_sms",
            return_value={"status": "sent", "sid": "SM123", "error": "", "updated_at": "2026-12-29T18:00:05Z"},
        ) as mock_send:
            r1 = backend._dispatch_order_sms(1, "order_confirmed", force=False)
            self.assertEqual(r1["status"], "sent")
            self.assertEqual(mock_send.call_count, 1)

            # Duplicate automatic attempt is skipped
            r2 = backend._dispatch_order_sms(1, "order_confirmed", force=False)
            self.assertEqual(r2["status"], "duplicate_skipped")
            self.assertEqual(mock_send.call_count, 1)

            # Manual resend forces sending again
            r3 = backend._dispatch_order_sms(1, "order_confirmed", force=True)
            self.assertEqual(r3["status"], "sent")
            self.assertEqual(mock_send.call_count, 2)

    def test_status_update_sends_sms_once(self):
        with backend.get_db() as conn:
            conn.execute(
                """
                INSERT INTO orders (
                    call_id, name, phone, address, items, total, payment_method,
                    status, created, estimated_delivery_at, estimated_delivery_minutes,
                    sms_status, sms_sent_events
                ) VALUES ('c2', 'Asha', '9876500099', 'Vizag', '[{"name":"veg burger","qty":1}]',
                          119, 'Cash on Delivery', 'New', '2026-12-29T18:00:00Z', '2026-12-29T18:45:00Z', 45,
                          'sent', '["order_confirmed"]')
                """
            )

        with patch.object(
            backend.sms_service,
            "send_sms",
            return_value={"status": "sent", "sid": "SM456", "error": "", "updated_at": "2026-12-29T18:05:00Z"},
        ) as mock_send:
            res = backend.update_order_status(1, "Out for Delivery", send_sms=True)
            self.assertEqual(res["status"], "Out for Delivery")
            self.assertEqual(res["sms"]["status"], "sent")
            self.assertEqual(mock_send.call_count, 1)

            res2 = backend.update_order_status(1, "Out for Delivery", send_sms=True)
            self.assertEqual(res2["sms"]["status"], "duplicate_skipped")
            self.assertEqual(mock_send.call_count, 1)


if __name__ == "__main__":
    unittest.main()

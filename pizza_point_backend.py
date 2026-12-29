import asyncio
import hashlib
import hmac
import json
import os
import re
import sqlite3
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, Response

from services.call_history_service import (
    IST_TZ,
    CallHistoryRepository,
    CallHistoryService,
    ProviderAPIError,
    ProviderConfig,
    get_restaurant_id,
    mask_phone,
)
from services.sms_service import (
    STATUS_EVENT_MAP,
    ExotelSMSService,
    SMSConfig,
    build_order_confirmation_sms,
    build_status_sms,
    calculate_eta,
)

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = Path(os.environ.get("DB_PATH", str(BASE_DIR / "orders.db")))
RECORDINGS_DIR = Path(os.environ.get("LOCAL_RECORDINGS_DIR", str(BASE_DIR / "recordings")))
DASHBOARD_PATH = BASE_DIR / "dashboard.html"

DEFAULT_MENU_PRICES: dict[str, int] = {
    "veg pizza": 149,
    "chicken pizza": 199,
    "veg burger": 89,
    "chicken burger": 119,
    "french fries": 79,
    "cold drink": 40,
}
DELIVERY_CHARGE = 30
VALID_STATUSES = ("New", "Preparing", "Ready", "Out for Delivery", "Delivered")

# Optional Firebase Cloud Firestore backend (enabled when FIREBASE_CREDENTIALS_JSON is set)
firestore_db: Any = None
firestore_module: Any = None

app = FastAPI(title="Dine Agent Backend")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["x-api-key", "Content-Type"],
)

provider_config = ProviderConfig()
call_service = CallHistoryService(config=provider_config)
sms_config = SMSConfig()
sms_service = ExotelSMSService(config=sms_config)
call_sync_task: Optional[asyncio.Task] = None
last_manual_sync_ts: float = 0.0
MIN_SYNC_COOLDOWN_SECONDS = 10.0


def reject(status_code: int, reason: str) -> None:
    print(f"[REJECTED {status_code}] {reason}", flush=True)
    raise HTTPException(status_code=status_code, detail=reason)


def get_api_key() -> str:
    return os.environ.get("API_KEY", "").strip()


def verify_api_key(x_api_key: Optional[str] = Header(default=None, alias="x-api-key")) -> None:
    expected = get_api_key()
    if not expected:
        reject(500, "Server misconfigured: API_KEY environment variable is not set")
    if not x_api_key or not hmac.compare_digest(x_api_key, expected):
        reject(401, "Invalid or missing x-api-key header")


def safe_doc_id(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def init_firestore() -> bool:
    global firestore_db, firestore_module
    raw_creds = os.environ.get("FIREBASE_CREDENTIALS_JSON", "").strip()
    if not raw_creds:
        return False

    import firebase_admin
    from firebase_admin import credentials, firestore

    creds_dict = json.loads(raw_creds)
    if isinstance(creds_dict.get("private_key"), str):
        creds_dict["private_key"] = creds_dict["private_key"].replace("\\n", "\n")

    if not firebase_admin._apps:
        cred = credentials.Certificate(creds_dict)
        firebase_admin.initialize_app(cred)

    firestore_module = firestore
    firestore_db = firestore.client()

    # Seed default menu items only if missing (never overwrites existing items or stock flags)
    menu_col = firestore_db.collection("menu_items")
    for idx, (item_name, item_price) in enumerate(DEFAULT_MENU_PRICES.items()):
        ref = menu_col.document(safe_doc_id(item_name))
        if not ref.get().exists:
            ref.set(
                {
                    "name": item_name,
                    "price": item_price,
                    "available": True,
                    "sort_order": idx,
                }
            )

    counter_ref = firestore_db.collection("meta").document("counters")
    if not counter_ref.get().exists:
        counter_ref.set({"next_order_id": 1})

    return True


@contextmanager
def get_db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with get_db() as conn:
        conn.execute("PRAGMA journal_mode=WAL;")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                call_id TEXT UNIQUE,
                name TEXT NOT NULL,
                phone TEXT,
                address TEXT NOT NULL,
                items TEXT NOT NULL,
                total INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'New',
                created TEXT NOT NULL
            )
            """
        )

        # Keep existing orders.db data and add call_id column if upgrading an older schema
        existing_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(orders)").fetchall()
        }
        if "call_id" not in existing_cols:
            conn.execute("ALTER TABLE orders ADD COLUMN call_id TEXT;")
        for col_name, col_def in (
            ("payment_method", "TEXT DEFAULT 'Cash on Delivery'"),
            ("estimated_delivery_at", "TEXT DEFAULT ''"),
            ("estimated_delivery_minutes", "INTEGER"),
            ("sms_status", "TEXT DEFAULT ''"),
            ("sms_last_error", "TEXT DEFAULT ''"),
            ("sms_sid", "TEXT DEFAULT ''"),
            ("sms_sent_events", "TEXT DEFAULT '[]'"),
            ("sms_updated_at", "TEXT DEFAULT ''"),
        ):
            if col_name not in existing_cols:
                conn.execute(f"ALTER TABLE orders ADD COLUMN {col_name} {col_def};")
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_call_id ON orders(call_id) WHERE call_id IS NOT NULL;"
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS customers (
                phone TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                address TEXT NOT NULL,
                last_order TEXT NOT NULL,
                updated TEXT NOT NULL
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS stock (
                name TEXT PRIMARY KEY,
                available INTEGER NOT NULL DEFAULT 1
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS menu_items (
                name TEXT PRIMARY KEY,
                price INTEGER NOT NULL,
                available INTEGER NOT NULL DEFAULT 1
            )
            """
        )

        legacy_stock = {
            row["name"]: int(row["available"])
            for row in conn.execute("SELECT name, available FROM stock").fetchall()
        }

        for item_name, item_price in DEFAULT_MENU_PRICES.items():
            conn.execute(
                "INSERT OR IGNORE INTO stock (name, available) VALUES (?, 1)",
                (item_name,),
            )
            conn.execute(
                "INSERT OR IGNORE INTO menu_items (name, price, available) VALUES (?, ?, ?)",
                (item_name, item_price, legacy_stock.get(item_name, 1)),
            )

        call_repo.init_sqlite_table(conn)


call_repo = CallHistoryRepository(
    get_firestore_db=lambda: firestore_db,
    get_sqlite_conn=get_db,
    local_recordings_dir=RECORDINGS_DIR,
    config=provider_config,
)


def _sync_calls_from_sarvam(days_back: int = 7) -> dict[str, Any]:
    """Pull interactions, transcripts, and available recordings from Sarvam AI."""
    now = datetime.now(IST_TZ)
    start_dt = now - timedelta(days=max(1, min(90, days_back)))
    interactions = call_service.fetch_sarvam_interactions(start_dt=start_dt, end_dt=now)

    synced = 0
    errors = 0
    for raw in interactions:
        if not isinstance(raw, dict):
            continue
        normalized = call_service.normalize_sarvam_interaction(raw)
        if not normalized:
            continue
        call_id = normalized["call_id"]

        # Fetch full transcript when missing inline
        if not normalized["transcript"]:
            try:
                transcript = call_service.fetch_sarvam_transcript(call_id)
                if transcript:
                    normalized["transcript"] = transcript
            except ProviderAPIError:
                pass

        # Attempt recording fetch only if not already stored privately
        existing = call_repo.get_raw_call(call_id)
        already_stored = bool(existing and existing.get("recording_storage_path"))
        if not already_stored and normalized["call_status"] == "completed":
            try:
                audio_bytes, content_type = call_service.fetch_sarvam_recording(call_id)
                if audio_bytes:
                    storage_path = call_repo.store_recording_bytes(
                        call_id, audio_bytes, content_type or "audio/wav"
                    )
                    normalized["recording_storage_path"] = storage_path
                    normalized["recording_content_type"] = content_type or "audio/wav"
                    normalized["recording_available"] = True
            except ProviderAPIError:
                # Recording may legitimately be unavailable for some calls
                pass

        try:
            call_repo.upsert_call(normalized)
            synced += 1
        except Exception as exc:
            errors += 1
            print(f"[SYNC ERROR] Failed saving call record: {exc}", flush=True)

    return {"synced": synced, "errors": errors, "fetched": len(interactions)}


async def _periodic_call_sync_loop(interval_seconds: int) -> None:
    while True:
        await asyncio.sleep(interval_seconds)
        if not provider_config.sarvam_configured:
            continue
        try:
            result = await asyncio.to_thread(_sync_calls_from_sarvam, 2)
            print(
                f"[CALL SYNC] Periodic sync complete: synced={result['synced']} errors={result['errors']}",
                flush=True,
            )
        except Exception as exc:
            print(f"[CALL SYNC] Periodic sync skipped: {exc}", flush=True)


@app.on_event("startup")
async def on_startup() -> None:
    global call_sync_task
    if not get_api_key():
        print(
            "[WARNING] API_KEY environment variable is not set. All data APIs will reject requests until it is configured.",
            flush=True,
        )

    using_firestore = False
    if os.environ.get("FIREBASE_CREDENTIALS_JSON", "").strip():
        try:
            using_firestore = init_firestore()
        except Exception as exc:
            print(
                f"[ERROR] Failed to initialize Firebase Firestore: {exc}. Falling back to SQLite.",
                flush=True,
            )

    if using_firestore:
        print("[STARTUP] Dine Agent ready. Storage: Firebase Cloud Firestore", flush=True)
    else:
        init_db()
        print(f"[STARTUP] Dine Agent ready. Storage: SQLite ({DB_PATH})", flush=True)

    # Always log provider configuration status without leaking secrets
    status = provider_config.status_summary()
    print(
        f"[STARTUP] Call providers: sarvam_analytics={status['sarvam_analytics']} "
        f"exotel_api={status['exotel_api']} firebase_storage={status['firebase_storage']}",
        flush=True,
    )

    try:
        interval = int(os.environ.get("CALL_SYNC_INTERVAL_SECONDS", "300").strip())
    except ValueError:
        interval = 300
    if interval > 0 and provider_config.sarvam_configured:
        call_sync_task = asyncio.create_task(_periodic_call_sync_loop(interval))


@app.on_event("shutdown")
async def on_shutdown() -> None:
    global call_sync_task
    if call_sync_task and not call_sync_task.done():
        call_sync_task.cancel()


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    reason = f"Validation error on {request.method} {request.url.path}: {exc.errors()}"
    print(f"[REJECTED 422] {reason}", flush=True)
    return JSONResponse(status_code=422, content={"detail": reason})


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_phone(raw_phone: Any) -> Optional[str]:
    if raw_phone is None:
        return None
    phone = re.sub(r"[\s\-()]+", "", str(raw_phone).strip())
    return phone if phone else None


def normalize_call_id(raw_call_id: Any) -> str:
    if raw_call_id is None:
        return f"gen-{uuid.uuid4().hex}"
    call_id = str(raw_call_id).strip()
    return call_id if call_id else f"gen-{uuid.uuid4().hex}"


def parse_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value == 1
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes")
    return False


def get_menu_prices(conn: sqlite3.Connection) -> dict[str, int]:
    rows = conn.execute("SELECT name, price FROM menu_items ORDER BY rowid ASC").fetchall()
    return {row["name"]: int(row["price"]) for row in rows}


def get_stock_map(conn: sqlite3.Connection) -> dict[str, bool]:
    rows = conn.execute("SELECT name, available FROM menu_items ORDER BY rowid ASC").fetchall()
    return {row["name"]: bool(row["available"]) for row in rows}


def firestore_get_menu_docs() -> list[dict[str, Any]]:
    docs = [doc.to_dict() for doc in firestore_db.collection("menu_items").stream()]
    docs.sort(key=lambda d: (int(d.get("sort_order", 10_000)), str(d.get("name", ""))))
    return docs


def parse_and_validate_items(
    raw_items: Any,
    prices: dict[str, int],
    stock: dict[str, bool],
) -> list[dict[str, Any]]:
    if isinstance(raw_items, str):
        text = raw_items.strip()
        if not text:
            reject(400, "Order items string is empty")
        try:
            items_data = json.loads(text)
        except json.JSONDecodeError as exc:
            reject(400, f"Order items is not valid JSON: {exc}")
    else:
        items_data = raw_items

    if not isinstance(items_data, list) or len(items_data) == 0:
        reject(400, "Order items must be a non-empty list")

    validated: list[dict[str, Any]] = []
    for idx, entry in enumerate(items_data):
        if not isinstance(entry, dict):
            reject(400, f"Item at index {idx} must be an object with name and qty")

        raw_name = entry.get("name")
        if not isinstance(raw_name, str) or not raw_name.strip():
            reject(400, f"Item at index {idx} is missing a valid name")

        canonical_name = raw_name.strip().lower()
        if canonical_name not in prices:
            reject(400, f"Unknown menu item: '{raw_name.strip()}'")

        if not stock.get(canonical_name, False):
            reject(400, f"Item is sold out: '{canonical_name}'")

        raw_qty = entry.get("qty")
        if isinstance(raw_qty, bool) or not isinstance(raw_qty, (int, str)):
            reject(400, f"Invalid qty for '{canonical_name}': must be an integer between 1 and 20")
        try:
            qty = int(raw_qty.strip()) if isinstance(raw_qty, str) else int(raw_qty)
        except ValueError:
            reject(400, f"Invalid qty for '{canonical_name}': '{raw_qty}'")

        if qty < 1 or qty > 20:
            reject(400, f"Invalid qty for '{canonical_name}': {qty} (must be between 1 and 20)")

        validated.append({"name": canonical_name, "qty": qty})

    return validated


@app.get("/menu", dependencies=[Depends(verify_api_key)])
def get_menu():
    if firestore_db is not None:
        docs = firestore_get_menu_docs()
        available_items = {
            d["name"]: int(d["price"]) for d in docs if bool(d.get("available", True))
        }
        return {"items": available_items, "delivery": DELIVERY_CHARGE}

    with get_db() as conn:
        prices = get_menu_prices(conn)
        stock = get_stock_map(conn)
    available_items = {
        name: price for name, price in prices.items() if stock.get(name, True)
    }
    return {"items": available_items, "delivery": DELIVERY_CHARGE}


@app.post("/menu", dependencies=[Depends(verify_api_key)])
async def add_menu_item(request: Request):
    try:
        payload = await request.json()
    except Exception as exc:
        reject(400, f"Invalid JSON request body: {exc}")

    if not isinstance(payload, dict):
        reject(400, "Menu item payload must be a JSON object")

    raw_name = payload.get("name")
    if not isinstance(raw_name, str) or not raw_name.strip():
        reject(400, "Menu item name is required")

    canonical_name = re.sub(r"\s+", " ", raw_name.strip().lower())
    if len(canonical_name) > 60:
        reject(400, "Menu item name must be 60 characters or fewer")

    raw_price = payload.get("price")
    if isinstance(raw_price, bool) or not isinstance(raw_price, (int, float, str)):
        reject(400, "Menu item price must be a whole number between 1 and 10000")
    try:
        price = int(raw_price) if not isinstance(raw_price, str) else int(raw_price.strip())
    except ValueError:
        reject(400, f"Invalid menu item price: '{raw_price}'")
    if price < 1 or price > 10000:
        reject(400, f"Menu item price must be between 1 and 10000 (got {price})")

    if firestore_db is not None:
        ref = firestore_db.collection("menu_items").document(safe_doc_id(canonical_name))
        if ref.get().exists:
            reject(409, f"Menu item already exists: '{canonical_name}'")
        existing_docs = firestore_get_menu_docs()
        next_sort = max((int(d.get("sort_order", 0)) for d in existing_docs), default=-1) + 1
        ref.set(
            {
                "name": canonical_name,
                "price": price,
                "available": True,
                "sort_order": next_sort,
            }
        )
        return {"name": canonical_name, "price": price, "available": True}

    with get_db() as conn:
        existing = conn.execute(
            "SELECT name FROM menu_items WHERE name = ?",
            (canonical_name,),
        ).fetchone()
        if existing:
            reject(409, f"Menu item already exists: '{canonical_name}'")

        conn.execute(
            "INSERT INTO menu_items (name, price, available) VALUES (?, ?, 1)",
            (canonical_name, price),
        )
        conn.execute(
            """
            INSERT INTO stock (name, available) VALUES (?, 1)
            ON CONFLICT(name) DO UPDATE SET available = 1
            """,
            (canonical_name,),
        )

    return {"name": canonical_name, "price": price, "available": True}


@app.get("/customer/{phone}", dependencies=[Depends(verify_api_key)])
def get_customer(phone: str):
    normalized = normalize_phone(phone)
    if not normalized:
        return {"found": False}

    if firestore_db is not None:
        snap = firestore_db.collection("customers").document(safe_doc_id(normalized)).get()
        if not snap.exists:
            return {"found": False}
        row = snap.to_dict() or {}
        raw_last = row.get("last_order", "[]")
        try:
            last_order = json.loads(raw_last) if isinstance(raw_last, str) else raw_last
        except json.JSONDecodeError:
            last_order = []
        return {
            "found": True,
            "name": row.get("name", ""),
            "address": row.get("address", ""),
            "last_order": last_order if isinstance(last_order, list) else [],
        }

    with get_db() as conn:
        row = conn.execute(
            "SELECT name, address, last_order FROM customers WHERE phone = ?",
            (normalized,),
        ).fetchone()

    if not row:
        return {"found": False}

    try:
        last_order = json.loads(row["last_order"])
    except json.JSONDecodeError:
        last_order = []

    return {
        "found": True,
        "name": row["name"],
        "address": row["address"],
        "last_order": last_order,
    }


@app.post("/order", dependencies=[Depends(verify_api_key)])
async def create_order(request: Request):
    try:
        payload = await request.json()
    except Exception as exc:
        reject(400, f"Invalid JSON request body: {exc}")

    if not isinstance(payload, dict):
        reject(400, "Order payload must be a JSON object")

    call_id = normalize_call_id(payload.get("call_id"))
    phone = normalize_phone(payload.get("phone"))
    name = str(payload.get("name") or "").strip()
    address = str(payload.get("address") or "").strip()
    payment_method = str(payload.get("payment_method") or "Cash on Delivery").strip() or "Cash on Delivery"
    remember_me = parse_bool(payload.get("remember_me"))

    if not name:
        reject(400, "Customer name is required")
    if not address:
        reject(400, "Delivery address is required")

    if firestore_db is not None:
        call_ref = firestore_db.collection("call_ids").document(safe_doc_id(call_id))
        existing_call = call_ref.get()
        if existing_call.exists:
            data = existing_call.to_dict() or {}
            return {"order_id": int(data["order_id"]), "total": int(data["total"])}

        menu_docs = firestore_get_menu_docs()
        prices = {d["name"]: int(d["price"]) for d in menu_docs}
        stock = {d["name"]: bool(d.get("available", True)) for d in menu_docs}
        items = parse_and_validate_items(payload.get("items"), prices, stock)

        subtotal = sum(prices[item["name"]] * item["qty"] for item in items)
        total = subtotal + DELIVERY_CHARGE
        items_json = json.dumps(items)
        created = utc_now_iso()
        eta_utc, eta_minutes = calculate_eta(created, sms_config)

        counter_ref = firestore_db.collection("meta").document("counters")
        orders_col = firestore_db.collection("orders")
        customers_col = firestore_db.collection("customers")

        transaction = firestore_db.transaction()

        @firestore_module.transactional
        def _place_in_txn(txn):
            call_snap = call_ref.get(transaction=txn)
            if call_snap.exists:
                data = call_snap.to_dict() or {}
                return int(data["order_id"]), int(data["total"]), False

            counter_snap = counter_ref.get(transaction=txn)
            next_id = int((counter_snap.to_dict() or {}).get("next_order_id", 1))
            txn.set(counter_ref, {"next_order_id": next_id + 1}, merge=True)

            order_doc = {
                "id": next_id,
                "call_id": call_id,
                "name": name,
                "phone": phone,
                "address": address,
                "items": items_json,
                "total": total,
                "payment_method": payment_method,
                "status": "New",
                "created": created,
                "estimated_delivery_at": eta_utc or "",
                "estimated_delivery_minutes": eta_minutes,
                "sms_status": "pending",
                "sms_last_error": "",
                "sms_sid": "",
                "sms_sent_events": [],
                "sms_updated_at": "",
            }
            txn.set(orders_col.document(str(next_id)), order_doc)
            txn.set(call_ref, {"call_id": call_id, "order_id": next_id, "total": total})

            if remember_me and phone:
                txn.set(
                    customers_col.document(safe_doc_id(phone)),
                    {
                        "phone": phone,
                        "name": name,
                        "address": address,
                        "last_order": items_json,
                        "updated": created,
                    },
                )
            return next_id, total, True

        order_id, final_total, is_new_order = _place_in_txn(transaction)
        if is_new_order:
            try:
                call_repo.link_order(call_id, order_id, customer_name=name, customer_phone=phone or "")
            except Exception as exc:
                print(f"[WARN] Could not link order to call history: {exc}", flush=True)
            try:
                _dispatch_order_sms(order_id, "order_confirmed", force=False)
            except Exception as exc:
                print(f"[WARN] Order confirmation SMS failed for #{order_id}: {exc}", flush=True)
        resp: dict[str, Any] = {"order_id": order_id, "total": final_total}
        if eta_utc:
            resp["estimated_delivery_at"] = eta_utc
            resp["estimated_delivery_minutes"] = eta_minutes
        return resp

    with get_db() as conn:
        existing = conn.execute(
            "SELECT id, total FROM orders WHERE call_id = ?",
            (call_id,),
        ).fetchone()
        if existing:
            return {"order_id": existing["id"], "total": existing["total"]}

        prices = get_menu_prices(conn)
        stock = get_stock_map(conn)
        items = parse_and_validate_items(payload.get("items"), prices, stock)

        subtotal = sum(prices[item["name"]] * item["qty"] for item in items)
        total = subtotal + DELIVERY_CHARGE
        items_json = json.dumps(items)
        created = utc_now_iso()
        eta_utc, eta_minutes = calculate_eta(created, sms_config)

        try:
            cursor = conn.execute(
                """
                INSERT INTO orders (
                    call_id, name, phone, address, items, total, payment_method,
                    status, created, estimated_delivery_at, estimated_delivery_minutes,
                    sms_status, sms_sent_events
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, 'New', ?, ?, ?, 'pending', '[]')
                """,
                (
                    call_id, name, phone, address, items_json, total, payment_method,
                    created, eta_utc or "", eta_minutes,
                ),
            )
            order_id = cursor.lastrowid
        except sqlite3.IntegrityError:
            existing = conn.execute(
                "SELECT id, total FROM orders WHERE call_id = ?",
                (call_id,),
            ).fetchone()
            if existing:
                return {"order_id": existing["id"], "total": existing["total"]}
            reject(409, f"Duplicate call_id conflict: '{call_id}'")

        if remember_me and phone:
            conn.execute(
                """
                INSERT INTO customers (phone, name, address, last_order, updated)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(phone) DO UPDATE SET
                    name = excluded.name,
                    address = excluded.address,
                    last_order = excluded.last_order,
                    updated = excluded.updated
                """,
                (phone, name, address, items_json, created),
            )

    try:
        call_repo.link_order(call_id, order_id, customer_name=name, customer_phone=phone or "")
    except Exception as exc:
        print(f"[WARN] Could not link order to call history: {exc}", flush=True)
    try:
        _dispatch_order_sms(order_id, "order_confirmed", force=False)
    except Exception as exc:
        print(f"[WARN] Order confirmation SMS failed for #{order_id}: {exc}", flush=True)

    resp = {"order_id": order_id, "total": total}
    if eta_utc:
        resp["estimated_delivery_at"] = eta_utc
        resp["estimated_delivery_minutes"] = eta_minutes
    return resp


def _parse_sent_events(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(x) for x in raw]
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                return [str(x) for x in parsed]
        except json.JSONDecodeError:
            pass
    return []


def _serialize_order_row(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": int(r.get("id", 0)),
        "name": r.get("name", ""),
        "phone": r.get("phone"),
        "address": r.get("address", ""),
        "items": r.get("items", "[]"),
        "total": int(r.get("total", 0)),
        "payment_method": r.get("payment_method") or "Cash on Delivery",
        "status": r.get("status", "New"),
        "created": r.get("created", ""),
        "estimated_delivery_at": r.get("estimated_delivery_at") or "",
        "estimated_delivery_minutes": r.get("estimated_delivery_minutes"),
        "sms_status": r.get("sms_status") or "",
        "sms_last_error": r.get("sms_last_error") or "",
        "sms_sid": r.get("sms_sid") or "",
        "sms_sent_events": _parse_sent_events(r.get("sms_sent_events")),
        "sms_updated_at": r.get("sms_updated_at") or "",
    }


def _save_order_sms_state(
    order_id: int,
    sms_status: str,
    sms_sid: str,
    sms_last_error: str,
    sent_events: list[str],
    sms_updated_at: str,
) -> None:
    if firestore_db is not None:
        firestore_db.collection("orders").document(str(order_id)).update(
            {
                "sms_status": sms_status,
                "sms_sid": sms_sid,
                "sms_last_error": sms_last_error,
                "sms_sent_events": sent_events,
                "sms_updated_at": sms_updated_at,
            }
        )
        return
    with get_db() as conn:
        conn.execute(
            """
            UPDATE orders
            SET sms_status = ?,
                sms_sid = ?,
                sms_last_error = ?,
                sms_sent_events = ?,
                sms_updated_at = ?
            WHERE id = ?
            """,
            (sms_status, sms_sid, sms_last_error, json.dumps(sent_events), sms_updated_at, order_id),
        )


def _dispatch_order_sms(order_id: int, event_key: str, force: bool = False) -> dict[str, Any]:
    order = _get_order_by_id(str(order_id))
    if not order:
        return {"status": "not_found", "error": f"Order #{order_id} not found"}

    sent_events = _parse_sent_events(order.get("sms_sent_events"))
    if not force and event_key in sent_events:
        return {"status": "duplicate_skipped", "event": event_key, "sid": order.get("sms_sid", "")}

    if event_key == "order_confirmed":
        body = build_order_confirmation_sms(order)
    else:
        status_for_event = next((k for k, v in STATUS_EVENT_MAP.items() if v == event_key), None)
        body = build_status_sms(status_for_event or "", order) or build_order_confirmation_sms(order)

    result = sms_service.send_sms(order.get("phone"), body)
    if result["status"] == "sent" and event_key not in sent_events:
        sent_events.append(event_key)

    _save_order_sms_state(
        order_id=order_id,
        sms_status=result["status"],
        sms_sid=result.get("sid", ""),
        sms_last_error=result.get("error", ""),
        sent_events=sent_events,
        sms_updated_at=result.get("updated_at", utc_now_iso()),
    )
    return {"event": event_key, **result}


@app.get("/orders", dependencies=[Depends(verify_api_key)])
def get_orders():
    if firestore_db is not None:
        docs = [doc.to_dict() for doc in firestore_db.collection("orders").stream()]
        docs.sort(key=lambda r: int(r.get("id", 0)), reverse=True)
        return [_serialize_order_row(r) for r in docs]

    with get_db() as conn:
        rows = conn.execute("SELECT * FROM orders ORDER BY id DESC").fetchall()

    return [_serialize_order_row(dict(row)) for row in rows]


@app.post("/orders/{order_id}/status/{status}", dependencies=[Depends(verify_api_key)])
def update_order_status(
    order_id: int,
    status: str,
    send_sms: Optional[bool] = Query(default=None),
):
    status_lookup = {s.lower(): s for s in VALID_STATUSES}
    canonical_status = status_lookup.get(status.strip().lower())
    if not canonical_status:
        reject(
            400,
            f"Invalid status '{status}'. Must be one of: {', '.join(VALID_STATUSES)}",
        )

    if firestore_db is not None:
        ref = firestore_db.collection("orders").document(str(order_id))
        if not ref.get().exists:
            reject(404, f"Order not found: id={order_id}")
        ref.update({"status": canonical_status})
    else:
        with get_db() as conn:
            cursor = conn.execute(
                "UPDATE orders SET status = ? WHERE id = ?",
                (canonical_status, order_id),
            )
            if cursor.rowcount == 0:
                reject(404, f"Order not found: id={order_id}")

    should_send = sms_config.send_status_sms if send_sms is None else bool(send_sms)
    sms_result = None
    event_key = STATUS_EVENT_MAP.get(canonical_status)
    if should_send and event_key:
        try:
            sms_result = _dispatch_order_sms(order_id, event_key, force=False)
        except Exception as exc:
            print(f"[WARN] Status SMS failed for #{order_id}: {exc}", flush=True)
            sms_result = {"status": "failed", "error": str(exc)}

    resp: dict[str, Any] = {"id": order_id, "status": canonical_status}
    if sms_result is not None:
        resp["sms"] = sms_result
    return resp


@app.post("/orders/{order_id}/sms/resend", dependencies=[Depends(verify_api_key)])
def resend_order_sms(order_id: int):
    order = _get_order_by_id(str(order_id))
    if not order:
        reject(404, f"Order not found: id={order_id}")
    event_key = STATUS_EVENT_MAP.get(str(order.get("status") or ""), "order_confirmed")
    result = _dispatch_order_sms(order_id, event_key, force=True)
    return {"id": order_id, "sms": result}


@app.get("/stock", dependencies=[Depends(verify_api_key)])
def get_stock():
    if firestore_db is not None:
        docs = firestore_get_menu_docs()
        return {d["name"]: bool(d.get("available", True)) for d in docs}

    with get_db() as conn:
        return get_stock_map(conn)


@app.post("/stock/{name}/{available}", dependencies=[Depends(verify_api_key)])
def update_stock(name: str, available: str):
    canonical_name = re.sub(r"\s+", " ", name.strip().lower())

    avail_text = available.strip().lower()
    if avail_text == "true":
        is_available = True
    elif avail_text == "false":
        is_available = False
    else:
        reject(400, f"Invalid availability value '{available}'. Must be true or false")

    if firestore_db is not None:
        ref = firestore_db.collection("menu_items").document(safe_doc_id(canonical_name))
        if not ref.get().exists:
            reject(400, f"Unknown menu item: '{name}'")
        ref.update({"available": is_available})
        return {canonical_name: is_available}

    with get_db() as conn:
        cursor = conn.execute(
            "UPDATE menu_items SET available = ? WHERE name = ?",
            (1 if is_available else 0, canonical_name),
        )
        if cursor.rowcount == 0:
            reject(400, f"Unknown menu item: '{name}'")

        conn.execute(
            """
            INSERT INTO stock (name, available) VALUES (?, ?)
            ON CONFLICT(name) DO UPDATE SET available = excluded.available
            """,
            (canonical_name, 1 if is_available else 0),
        )

    return {canonical_name: is_available}


@app.get("/dashboard")
def serve_dashboard():
    if not DASHBOARD_PATH.exists():
        reject(404, "dashboard.html not found")
    return FileResponse(DASHBOARD_PATH, media_type="text/html")


# Backend-backed routes for the vendor dashboard (keeps API_KEY strictly server-side;
# external calls to /menu, /order, /orders, /stock, /customer/* still require x-api-key).
@app.get("/dashboard/api/menu")
def dashboard_get_menu():
    return get_menu()


@app.post("/dashboard/api/menu")
async def dashboard_add_menu_item(request: Request):
    return await add_menu_item(request)


@app.get("/dashboard/api/orders")
def dashboard_get_orders():
    return get_orders()


@app.post("/dashboard/api/orders/{order_id}/status/{status}")
def dashboard_update_order_status(order_id: int, status: str, send_sms: Optional[bool] = Query(default=None)):
    return update_order_status(order_id, status, send_sms=send_sms)


@app.post("/dashboard/api/orders/{order_id}/sms/resend")
def dashboard_resend_order_sms(order_id: int):
    return resend_order_sms(order_id)


@app.get("/dashboard/api/stock")
def dashboard_get_stock():
    return get_stock()


@app.post("/dashboard/api/stock/{name}/{available}")
def dashboard_update_stock(name: str, available: str):
    return update_stock(name, available)


# ---------------------------------------------------------------------------
# Call History & Conversation Monitoring
# ---------------------------------------------------------------------------

def _get_order_by_id(order_id: str) -> Optional[dict[str, Any]]:
    oid = str(order_id or "").strip()
    if not oid:
        return None
    if firestore_db is not None:
        snap = firestore_db.collection("orders").document(oid).get()
        if not snap.exists:
            return None
        return _serialize_order_row(snap.to_dict() or {})
    try:
        oid_int = int(oid)
    except ValueError:
        return None
    with get_db() as conn:
        row = conn.execute("SELECT * FROM orders WHERE id = ?", (oid_int,)).fetchone()
    return _serialize_order_row(dict(row)) if row else None


def _build_call_detail(call_id: str) -> dict[str, Any]:
    record = call_repo.get_raw_call(call_id)
    if not record:
        reject(404, f"Call not found: '{call_id}'")

    # On-demand transcript fetch if missing and Sarvam Analytics is configured
    if not record.get("transcript") and record.get("provider") == "sarvam" and provider_config.sarvam_configured:
        try:
            transcript = call_service.fetch_sarvam_transcript(call_id)
            if transcript:
                record["transcript"] = transcript
                record = call_repo.upsert_call(record)
        except ProviderAPIError:
            pass

    order_id = str(record.get("order_id") or "").strip()
    associated_order = _get_order_by_id(order_id) if order_id else None

    return {
        "call_id": record.get("call_id", ""),
        "provider": record.get("provider", "sarvam"),
        "customer_phone_masked": mask_phone(record.get("customer_phone")),
        "customer_name": record.get("customer_name", ""),
        "started_at": record.get("started_at", ""),
        "ended_at": record.get("ended_at", ""),
        "duration_seconds": int(record.get("duration_seconds") or 0),
        "language": record.get("language", "Other"),
        "call_status": record.get("call_status", "completed"),
        "order_status": "Placed" if order_id else "Not Placed",
        "order_id": order_id,
        "transcript": record.get("transcript") or [],
        "recording_available": bool(record.get("recording_available")),
        "recording_content_type": record.get("recording_content_type") or "",
        "associated_order": associated_order,
        "providers": provider_config.status_summary(),
    }


def _resolve_recording_response(call_id: str, download: bool = False):
    record = call_repo.get_raw_call(call_id)
    if not record:
        reject(404, f"Call not found: '{call_id}'")

    storage_path = str(record.get("recording_storage_path") or "")
    content_type = str(record.get("recording_content_type") or "audio/wav")

    # 1. Serve from private Firebase Storage (V4 signed URL) or local private folder
    if storage_path:
        loaded = call_repo.load_stored_recording(storage_path, content_type)
        if loaded is not None:
            audio_bytes, mime, signed_url = loaded
            if signed_url and not download:
                return RedirectResponse(url=signed_url, status_code=307)
            if audio_bytes:
                ext = "mp3" if "mpeg" in mime.lower() or "mp3" in mime.lower() else "wav"
                safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", call_id)
                headers = {"Cache-Control": "private, max-age=300"}
                if download:
                    headers["Content-Disposition"] = f'attachment; filename="call_{safe_name}.{ext}"'
                return Response(content=audio_bytes, media_type=mime, headers=headers)

    # 2. Fetch fresh recording from Sarvam Analytics API (and cache privately if possible)
    if record.get("provider") == "sarvam" and provider_config.sarvam_configured:
        try:
            audio_bytes, mime = call_service.fetch_sarvam_recording(call_id)
            if audio_bytes:
                try:
                    new_path = call_repo.store_recording_bytes(call_id, audio_bytes, mime or "audio/wav")
                    record["recording_storage_path"] = new_path
                    record["recording_content_type"] = mime or "audio/wav"
                    record["recording_available"] = True
                    call_repo.upsert_call(record)
                except Exception as exc:
                    print(f"[WARN] Could not cache recording in private storage: {exc}", flush=True)
                ext = "mp3" if "mpeg" in mime.lower() or "mp3" in mime.lower() else "wav"
                safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", call_id)
                headers = {"Cache-Control": "private, max-age=300"}
                if download:
                    headers["Content-Disposition"] = f'attachment; filename="call_{safe_name}.{ext}"'
                return Response(content=audio_bytes, media_type=mime or "audio/wav", headers=headers)
        except ProviderAPIError:
            pass

    # 3. Fetch fresh recording from Exotel (authenticated download / redirect proxy)
    rec_url = str(record.get("recording_url") or "").strip()
    if rec_url:
        try:
            audio_bytes, mime = call_service.fetch_exotel_recording(rec_url)
            if audio_bytes:
                ext = "mp3" if "mpeg" in mime.lower() or "mp3" in mime.lower() else "wav"
                safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", call_id)
                headers = {"Cache-Control": "private, max-age=300"}
                if download:
                    headers["Content-Disposition"] = f'attachment; filename="call_{safe_name}.{ext}"'
                return Response(content=audio_bytes, media_type=mime or "audio/wav", headers=headers)
        except ProviderAPIError:
            pass

    reject(404, "Recording not available for this call.")


def _verify_webhook_secret(
    secret_env_name: str,
    header_secret: Optional[str],
    x_api_key: Optional[str],
    query_token: Optional[str] = None,
) -> None:
    configured_secret = os.environ.get(secret_env_name, "").strip()
    if not configured_secret:
        # Fallback to API_KEY if caller provided x-api-key; otherwise reject when no secret configured
        expected_api_key = get_api_key()
        if x_api_key and expected_api_key and hmac.compare_digest(x_api_key, expected_api_key):
            return
        if not expected_api_key:
            reject(500, f"Webhook authentication not configured ({secret_env_name} or API_KEY)")
        reject(401, f"Invalid or missing webhook credentials ({secret_env_name} or x-api-key)")

    candidate = (header_secret or query_token or x_api_key or "").strip()
    if not candidate or not hmac.compare_digest(candidate, configured_secret):
        reject(401, "Invalid webhook signature or secret")


@app.get("/call-history", dependencies=[Depends(verify_api_key)])
def list_call_history(
    date: Optional[str] = Query(default=None, description="IST date YYYY-MM-DD"),
    status: Optional[str] = Query(default=None, description="completed, failed, missed"),
    language: Optional[str] = Query(default=None, description="Telugu, English, Other"),
    phone: Optional[str] = Query(default=None, description="Search by phone or call_id"),
    search: Optional[str] = Query(default=None, description="Search by phone, name, call_id, or order_id"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
):
    if date and not re.match(r"^\d{4}-\d{2}-\d{2}$", date.strip()):
        reject(400, "Invalid date format. Use YYYY-MM-DD")
    query_text = (search or phone or "").strip() or None
    result = call_repo.list_calls(
        date_filter=date.strip() if date else None,
        status_filter=status.strip() if status else None,
        language_filter=language.strip() if language else None,
        search=query_text,
        page=page,
        page_size=page_size,
    )
    result["providers"] = provider_config.status_summary()
    return result


@app.post("/call-history/sync", dependencies=[Depends(verify_api_key)])
def sync_call_history(days: int = Query(default=7, ge=1, le=90)):
    global last_manual_sync_ts
    now_ts = time.monotonic()
    if now_ts - last_manual_sync_ts < MIN_SYNC_COOLDOWN_SECONDS:
        reject(429, "Sync requested too frequently. Please wait a few seconds.")
    last_manual_sync_ts = now_ts

    try:
        summary = _sync_calls_from_sarvam(days_back=days)
        return {"status": "ok", **summary}
    except ProviderAPIError as exc:
        reject(exc.status_code or 502, str(exc))


@app.get("/call-history/{call_id:path}/recording", dependencies=[Depends(verify_api_key)])
def get_call_recording(call_id: str, download: bool = Query(default=False)):
    return _resolve_recording_response(call_id, download=download)


@app.delete("/call-history/{call_id:path}/recording", dependencies=[Depends(verify_api_key)])
def delete_call_recording(call_id: str):
    deleted = call_repo.delete_recording(call_id)
    if not deleted:
        reject(404, f"Call not found: '{call_id}'")
    return {"deleted": True, "call_id": call_id}


@app.get("/call-history/{call_id:path}/transcript", dependencies=[Depends(verify_api_key)])
def get_call_transcript(call_id: str):
    record = call_repo.get_raw_call(call_id)
    if not record:
        reject(404, f"Call not found: '{call_id}'")
    transcript = record.get("transcript") or []
    if not transcript and record.get("provider") == "sarvam" and provider_config.sarvam_configured:
        try:
            transcript = call_service.fetch_sarvam_transcript(call_id)
            if transcript:
                record["transcript"] = transcript
                call_repo.upsert_call(record)
        except ProviderAPIError:
            pass
    return {
        "call_id": call_id,
        "language": record.get("language", "Other"),
        "transcript": transcript,
    }


@app.delete("/call-history/{call_id:path}", dependencies=[Depends(verify_api_key)])
def delete_call_history_item(call_id: str):
    deleted = call_repo.delete_call(call_id)
    if not deleted:
        reject(404, f"Call not found: '{call_id}'")
    return {"deleted": True, "call_id": call_id}


@app.get("/call-history/{call_id:path}", dependencies=[Depends(verify_api_key)])
def get_call_history_detail(call_id: str):
    return _build_call_detail(call_id)


@app.post("/webhooks/sarvam/call-events")
async def sarvam_call_event_webhook(
    request: Request,
    x_webhook_secret: Optional[str] = Header(default=None, alias="x-webhook-secret"),
    x_api_key: Optional[str] = Header(default=None, alias="x-api-key"),
    token: Optional[str] = Query(default=None),
):
    _verify_webhook_secret("SARVAM_WEBHOOK_SECRET", x_webhook_secret, x_api_key, token)
    try:
        payload = await request.json()
    except Exception as exc:
        reject(400, f"Invalid JSON webhook payload: {exc}")
    if not isinstance(payload, dict):
        reject(400, "Webhook payload must be a JSON object")

    normalized = call_service.normalize_sarvam_webhook(payload)
    if not normalized:
        reject(400, "Webhook payload missing interaction_id, attempt_id, or call_id")

    call_id = normalized["call_id"]
    if not normalized["transcript"] and provider_config.sarvam_configured:
        try:
            transcript = call_service.fetch_sarvam_transcript(call_id)
            if transcript:
                normalized["transcript"] = transcript
        except ProviderAPIError:
            pass

    if normalized["call_status"] == "completed" and provider_config.sarvam_configured:
        existing = call_repo.get_raw_call(call_id)
        if not (existing and existing.get("recording_storage_path")):
            try:
                audio_bytes, content_type = call_service.fetch_sarvam_recording(call_id)
                if audio_bytes:
                    normalized["recording_storage_path"] = call_repo.store_recording_bytes(
                        call_id, audio_bytes, content_type or "audio/wav"
                    )
                    normalized["recording_content_type"] = content_type or "audio/wav"
                    normalized["recording_available"] = True
            except ProviderAPIError:
                pass

    saved = call_repo.upsert_call(normalized)
    return {"status": "ok", "call_id": saved["call_id"]}


@app.post("/webhooks/exotel/call-events")
async def exotel_call_event_webhook(
    request: Request,
    x_webhook_secret: Optional[str] = Header(default=None, alias="x-webhook-secret"),
    x_api_key: Optional[str] = Header(default=None, alias="x-api-key"),
    token: Optional[str] = Query(default=None),
):
    _verify_webhook_secret("EXOTEL_WEBHOOK_SECRET", x_webhook_secret, x_api_key, token)
    content_type = request.headers.get("content-type", "").lower()
    if "application/json" in content_type:
        try:
            payload = await request.json()
        except Exception as exc:
            reject(400, f"Invalid JSON Exotel webhook payload: {exc}")
    else:
        raw_body = (await request.body()).decode("utf-8", errors="replace")
        import urllib.parse as _urlparse
        parsed_qs = _urlparse.parse_qs(raw_body, keep_blank_values=True)
        payload = {k: v[0] if v else "" for k, v in parsed_qs.items()}

    if not isinstance(payload, dict):
        reject(400, "Exotel webhook payload must be an object")

    normalized = call_service.normalize_exotel_webhook(payload)
    if not normalized:
        reject(400, "Exotel webhook payload missing CallSid")

    call_id = normalized["call_id"]
    rec_url = str(normalized.get("recording_url") or "").strip()
    if rec_url:
        try:
            audio_bytes, mime = call_service.fetch_exotel_recording(rec_url)
            if audio_bytes:
                normalized["recording_storage_path"] = call_repo.store_recording_bytes(
                    call_id, audio_bytes, mime or "audio/wav"
                )
                normalized["recording_content_type"] = mime or "audio/wav"
                normalized["recording_available"] = True
        except ProviderAPIError:
            pass

    saved = call_repo.upsert_call(normalized)
    return {"status": "ok", "call_id": saved["call_id"]}


# Backend-backed routes for the Call History tab inside /dashboard
@app.get("/dashboard/api/call-history")
def dashboard_list_call_history(
    date: Optional[str] = Query(default=None),
    status: Optional[str] = Query(default=None),
    language: Optional[str] = Query(default=None),
    search: Optional[str] = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
):
    return list_call_history(
        date=date,
        status=status,
        language=language,
        phone=None,
        search=search,
        page=page,
        page_size=page_size,
    )


@app.post("/dashboard/api/call-history/sync")
def dashboard_sync_call_history(days: int = Query(default=7, ge=1, le=90)):
    return sync_call_history(days=days)


@app.get("/dashboard/api/call-history/{call_id:path}/recording")
def dashboard_get_call_recording(call_id: str, download: bool = Query(default=False)):
    return _resolve_recording_response(call_id, download=download)


@app.get("/dashboard/api/call-history/{call_id:path}/transcript")
def dashboard_get_call_transcript(call_id: str):
    return get_call_transcript(call_id)


@app.delete("/dashboard/api/call-history/{call_id:path}")
def dashboard_delete_call(call_id: str):
    return delete_call_history_item(call_id)


@app.get("/dashboard/api/call-history/{call_id:path}")
def dashboard_get_call_detail(call_id: str):
    return _build_call_detail(call_id)

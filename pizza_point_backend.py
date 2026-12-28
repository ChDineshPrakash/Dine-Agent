import hmac
import json
import os
import re
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = Path(os.environ.get("DB_PATH", str(BASE_DIR / "orders.db")))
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
VALID_STATUSES = ("New", "Preparing", "Delivered")

app = FastAPI(title="Pizza Point Backend")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["x-api-key", "Content-Type"],
)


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


@app.on_event("startup")
def on_startup() -> None:
    init_db()
    if not get_api_key():
        print(
            "[WARNING] API_KEY environment variable is not set. All data APIs will reject requests until it is configured.",
            flush=True,
        )
    print(f"[STARTUP] Pizza Point ready. Database: {DB_PATH}", flush=True)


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
            if isinstance(raw_qty, str):
                qty = int(raw_qty.strip())
            else:
                qty = int(raw_qty)
        except ValueError:
            reject(400, f"Invalid qty for '{canonical_name}': '{raw_qty}'")

        if qty < 1 or qty > 20:
            reject(400, f"Invalid qty for '{canonical_name}': {qty} (must be between 1 and 20)")

        validated.append({"name": canonical_name, "qty": qty})

    return validated


@app.get("/menu", dependencies=[Depends(verify_api_key)])
def get_menu():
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
    remember_me = parse_bool(payload.get("remember_me"))

    if not name:
        reject(400, "Customer name is required")
    if not address:
        reject(400, "Delivery address is required")

    with get_db() as conn:
        # Check idempotency before validating stock so retried call_ids return the original order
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

        try:
            cursor = conn.execute(
                """
                INSERT INTO orders (call_id, name, phone, address, items, total, status, created)
                VALUES (?, ?, ?, ?, ?, ?, 'New', ?)
                """,
                (call_id, name, phone, address, items_json, total, created),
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

    return {"order_id": order_id, "total": total}


@app.get("/orders", dependencies=[Depends(verify_api_key)])
def get_orders():
    with get_db() as conn:
        rows = conn.execute(
            """
            SELECT id, name, phone, address, items, total, status, created
            FROM orders
            ORDER BY id DESC
            """
        ).fetchall()

    return [
        {
            "id": row["id"],
            "name": row["name"],
            "phone": row["phone"],
            "address": row["address"],
            "items": row["items"],
            "total": row["total"],
            "status": row["status"],
            "created": row["created"],
        }
        for row in rows
    ]


@app.post("/orders/{order_id}/status/{status}", dependencies=[Depends(verify_api_key)])
def update_order_status(order_id: int, status: str):
    status_lookup = {s.lower(): s for s in VALID_STATUSES}
    canonical_status = status_lookup.get(status.strip().lower())
    if not canonical_status:
        reject(
            400,
            f"Invalid status '{status}'. Must be one of: {', '.join(VALID_STATUSES)}",
        )

    with get_db() as conn:
        cursor = conn.execute(
            "UPDATE orders SET status = ? WHERE id = ?",
            (canonical_status, order_id),
        )
        if cursor.rowcount == 0:
            reject(404, f"Order not found: id={order_id}")

    return {"id": order_id, "status": canonical_status}


@app.get("/stock", dependencies=[Depends(verify_api_key)])
def get_stock():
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
def dashboard_update_order_status(order_id: int, status: str):
    return update_order_status(order_id, status)


@app.get("/dashboard/api/stock")
def dashboard_get_stock():
    return get_stock()


@app.post("/dashboard/api/stock/{name}/{available}")
def dashboard_update_stock(name: str, available: str):
    return update_stock(name, available)

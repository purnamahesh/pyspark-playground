"""Change simulator for M2.

Writes ordinary INSERT, UPDATE and DELETE statements to the source tables.
There is no trigger and no change log. ``updated_at`` is the wall clock at
the moment of the write, not the order's business time.

Bookkeeping (the next id and in-flight orders) stays in a JSON file, not in
Postgres. Touch ``PAUSE`` in the state directory to freeze the loop; delete
that file to resume.

    docker compose --profile sim up --build change-sim
    docker compose --profile sim stop change-sim
"""

from __future__ import annotations

import csv
import json
import os
import random
import signal
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

SCHEMA = os.environ.get("SCHEMA", "s")
if SCHEMA not in {"s", "m"}:
    raise SystemExit("SCHEMA must be s or m")

STATE_DIR = Path(os.environ.get("STATE_DIR", "/state"))
TICK_SECONDS = float(os.environ.get("TICK_SECONDS", "1"))
# How many real ticks each lifecycle stage waits. A full order is four stages.
STAGE_TICKS = int(os.environ.get("STAGE_TICKS", "2"))
NEW_ORDERS_PER_TICK = int(os.environ.get("NEW_ORDERS_PER_TICK", "1"))
LATE_EVERY = int(os.environ.get("LATE_EVERY", "5"))
TIER_EVERY = int(os.environ.get("TIER_EVERY", "8"))
ERASURE_EVERY = int(os.environ.get("ERASURE_EVERY", "20"))
OPEN_END = datetime(9999, 12, 31).date()

STOP = False


def _stop(signum, _frame):
    global STOP
    STOP = True
    print(f"stopping on signal {signum}", flush=True)


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)


def connect():
    return psycopg.connect(
        host=os.environ.get("PGHOST", "instacart"),
        port=int(os.environ.get("PGPORT", "5432")),
        dbname=os.environ.get("PGDATABASE", "instacart"),
        user=os.environ.get("PGUSER", "admin"),
        password=os.environ.get("PGPASSWORD", "admin"),
        row_factory=dict_row,
        autocommit=False,
    )


def q(table: str) -> str:
    return f"{SCHEMA}.{table}"


def load_state(conn) -> dict:
    path = STATE_DIR / "sim_state.json"
    if path.exists():
        return json.loads(path.read_text())
    with conn.cursor() as cur:
        cur.execute(f"SELECT COALESCE(MAX(order_id), 0) AS n FROM {q('orders')}")
        order_id = cur.fetchone()["n"]
        cur.execute(f"SELECT COALESCE(MAX(payment_id), 0) AS n FROM {q('payments')}")
        payment_id = cur.fetchone()["n"]
    conn.commit()
    return {
        "next_order_id": int(order_id) + 1,
        "next_payment_id": int(payment_id) + 1,
        "inflight": [],
        "delivered": [],
        "ticks": 0,
        "counts": {},
    }


def save_state(state: dict):
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    path = STATE_DIR / "sim_state.json"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state))
    tmp.replace(path)


def bump(state: dict, name: str, n: int = 1):
    state["counts"][name] = state["counts"].get(name, 0) + n


def paused() -> bool:
    return (STATE_DIR / "PAUSE").exists()


def sample_order(cur):
    """Pick a template order by a random existing id. Avoids sorting the table."""
    cur.execute(f"SELECT MIN(order_id) AS lo, MAX(order_id) AS hi FROM {q('orders')}")
    bounds = cur.fetchone()
    if bounds["hi"] is None:
        return None
    for _ in range(8):
        pick = random.randint(int(bounds["lo"]), int(bounds["hi"]))
        cur.execute(
            f"""
            SELECT * FROM {q('orders')}
            WHERE order_id >= %s AND has_lines IS TRUE AND is_deleted IS NOT TRUE
            ORDER BY order_id
            LIMIT 1
            """,
            (pick,),
        )
        row = cur.fetchone()
        if row is not None:
            return row
    return None


def insert_row(cur, table: str, row: dict):
    cols = list(row)
    sql = (
        f"INSERT INTO {q(table)} ({', '.join(cols)}) "
        f"VALUES ({', '.join(['%s'] * len(cols))})"
    )
    cur.execute(sql, [row[c] for c in cols])


def start_order(cur, state: dict, now: datetime):
    template = sample_order(cur)
    if template is None:
        return
    new_id = state["next_order_id"]
    state["next_order_id"] = new_id + 1
    order = dict(template)
    order["order_id"] = new_id
    order["status"] = "placed"
    order["placed_ts"] = now
    order["accepted_ts"] = None
    order["picking_started_ts"] = None
    order["delivered_ts"] = None
    order["cancelled_ts"] = None
    order["updated_at"] = now
    order["is_deleted"] = False
    order["order_number"] = int(template["order_number"] or 1) + 1
    insert_row(cur, "orders", order)

    cur.execute(
        f"SELECT * FROM {q('order_products')} WHERE order_id = %s",
        (template["order_id"],),
    )
    for line in cur.fetchall():
        line = dict(line)
        line["order_id"] = new_id
        line["updated_at"] = now
        line["is_deleted"] = False
        line["fulfillment_status"] = "fulfilled"
        line["replacement_product_id"] = None
        insert_row(cur, "order_products", line)

    state["inflight"].append(
        {"order_id": new_id, "status": "placed", "due_tick": state["ticks"] + STAGE_TICKS}
    )
    bump(state, "orders_placed")


def _set_status(cur, order_id: int, status: str, stamp_col: str, now: datetime):
    cur.execute(
        f"""
        UPDATE {q('orders')}
        SET status = %s, {stamp_col} = %s, updated_at = %s
        WHERE order_id = %s
        """,
        (status, now, now, order_id),
    )


def _maybe_substitute(cur, order_id: int, now: datetime):
    if random.random() > 0.06:
        return
    cur.execute(
        f"""
        SELECT product_id FROM {q('order_products')}
        WHERE order_id = %s
        ORDER BY add_to_cart_order
        LIMIT 1
        """,
        (order_id,),
    )
    line = cur.fetchone()
    if line is None:
        return
    if random.random() < 0.7:
        cur.execute(
            f"""
            SELECT p2.product_id
            FROM {q('products')} p1
            JOIN {q('products')} p2 ON p2.aisle_id = p1.aisle_id AND p2.product_id <> p1.product_id
            WHERE p1.product_id = %s
            LIMIT 1
            """,
            (line["product_id"],),
        )
        repl = cur.fetchone()
        if repl is None:
            return
        cur.execute(
            f"""
            UPDATE {q('order_products')}
            SET fulfillment_status = 'substituted',
                replacement_product_id = %s,
                updated_at = %s
            WHERE order_id = %s AND product_id = %s
            """,
            (repl["product_id"], now, order_id, line["product_id"]),
        )
    else:
        cur.execute(
            f"""
            UPDATE {q('order_products')}
            SET fulfillment_status = 'out_of_stock',
                line_total = 0,
                updated_at = %s
            WHERE order_id = %s AND product_id = %s
            """,
            (now, order_id, line["product_id"]),
        )


def advance(cur, state: dict, now: datetime):
    still = []
    for item in state["inflight"]:
        if item["due_tick"] > state["ticks"]:
            still.append(item)
            continue
        status = item["status"]
        order_id = item["order_id"]
        if status == "placed":
            _set_status(cur, order_id, "accepted", "accepted_ts", now)
            item["status"] = "accepted"
            item["due_tick"] = state["ticks"] + STAGE_TICKS
            still.append(item)
            bump(state, "accepted")
        elif status == "accepted":
            if random.random() < 0.03:
                _set_status(cur, order_id, "cancelled", "cancelled_ts", now)
                bump(state, "cancelled")
            else:
                _set_status(cur, order_id, "picking", "picking_started_ts", now)
                _maybe_substitute(cur, order_id, now)
                item["status"] = "picking"
                item["due_tick"] = state["ticks"] + STAGE_TICKS
                still.append(item)
                bump(state, "picking")
        elif status == "picking":
            _set_status(cur, order_id, "delivered", "delivered_ts", now)
            _capture_payment(cur, state, order_id, now)
            state["delivered"].append(order_id)
            state["delivered"] = state["delivered"][-200:]
            bump(state, "delivered")
    state["inflight"] = still


def _capture_payment(cur, state: dict, order_id: int, now: datetime):
    cur.execute(f"SELECT total FROM {q('orders')} WHERE order_id = %s", (order_id,))
    row = cur.fetchone()
    if row is None or row["total"] is None:
        return
    payment_id = state["next_payment_id"]
    state["next_payment_id"] = payment_id + 1
    cur.execute(
        f"""
        INSERT INTO {q('payments')}
            (payment_id, order_id, sequence, method, amount, status, paid_at, updated_at, is_deleted)
        VALUES (%s, %s, 1, 'card', %s, 'captured', %s, %s, FALSE)
        """,
        (payment_id, order_id, row["total"], now, now),
    )
    bump(state, "payments")


def late_change(cur, state: dict, now: datetime):
    if not state["delivered"] or state["ticks"] % LATE_EVERY != 0:
        return
    order_id = random.choice(state["delivered"])
    cur.execute(
        f"""
        UPDATE {q('orders')}
        SET tip = COALESCE(tip, 0) + 0.50,
            total = COALESCE(total, 0) + 0.50,
            updated_at = %s
        WHERE order_id = %s AND status = 'delivered'
        """,
        (now, order_id),
    )
    if cur.rowcount:
        bump(state, "late_changes")


def tier_change(cur, state: dict, now: datetime):
    if state["ticks"] % TIER_EVERY != 0:
        return
    cur.execute(f"SELECT MIN(user_id) AS lo, MAX(user_id) AS hi FROM {q('users')}")
    bounds = cur.fetchone()
    if bounds["hi"] is None:
        return
    pick = random.randint(int(bounds["lo"]), int(bounds["hi"]))
    cur.execute(
        f"""
        SELECT t.user_id, t.tier
        FROM {q('user_tiers')} t
        WHERE t.user_id >= %s AND t.valid_to = %s
        ORDER BY t.user_id
        LIMIT 1
        """,
        (pick, OPEN_END),
    )
    row = cur.fetchone()
    if row is None:
        return
    ladder = {"free": "plus", "plus": "pro", "pro": "plus"}
    nxt = ladder.get(row["tier"], "plus")
    today = now.date()
    cur.execute(
        f"""
        UPDATE {q('user_tiers')}
        SET valid_to = %s
        WHERE user_id = %s AND valid_to = %s
        """,
        (today, row["user_id"], OPEN_END),
    )
    cur.execute(
        f"""
        INSERT INTO {q('user_tiers')} (user_id, tier, valid_from, valid_to)
        VALUES (%s, %s, %s, %s)
        """,
        (row["user_id"], nxt, today, OPEN_END),
    )
    cur.execute(
        f"UPDATE {q('users')} SET updated_at = %s WHERE user_id = %s",
        (now, row["user_id"]),
    )
    bump(state, "tier_changes")


def _log_erasure(user_id: int, action: str, now: datetime):
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    path = STATE_DIR / "sim_erasures.csv"
    new = not path.exists()
    with path.open("a", newline="") as handle:
        writer = csv.writer(handle)
        if new:
            writer.writerow(["user_id", "action", "at"])
        writer.writerow([user_id, action, now.isoformat()])


def erasure(cur, state: dict, now: datetime):
    if state["ticks"] % ERASURE_EVERY != 0:
        return
    cur.execute(f"SELECT MIN(user_id) AS lo, MAX(user_id) AS hi FROM {q('users')}")
    bounds = cur.fetchone()
    if bounds["hi"] is None:
        return
    pick = random.randint(int(bounds["lo"]), int(bounds["hi"]))
    cur.execute(
        f"""
        SELECT user_id FROM {q('users')}
        WHERE user_id >= %s
          AND is_bulk_buyer IS NOT TRUE
          AND is_deleted IS NOT TRUE
        ORDER BY user_id
        LIMIT 1
        """,
        (pick,),
    )
    row = cur.fetchone()
    if row is None:
        return
    user_id = row["user_id"]
    if random.random() < 0.70:
        cur.execute(
            f"""
            UPDATE {q('users')}
            SET is_deleted = TRUE, region = NULL, updated_at = %s
            WHERE user_id = %s
            """,
            (now, user_id),
        )
        _log_erasure(user_id, "anonymize", now)
        bump(state, "anonymize")
        return
    cur.execute(
        f"SELECT order_id FROM {q('orders')} WHERE user_id = %s",
        (user_id,),
    )
    order_ids = [r["order_id"] for r in cur.fetchall()]
    if order_ids:
        cur.execute(
            f"DELETE FROM {q('order_products')} WHERE order_id = ANY(%s)",
            (order_ids,),
        )
        cur.execute(
            f"DELETE FROM {q('payments')} WHERE order_id = ANY(%s)",
            (order_ids,),
        )
        cur.execute(f"DELETE FROM {q('orders')} WHERE user_id = %s", (user_id,))
    for table in ("user_stores", "user_tiers", "users"):
        cur.execute(f"DELETE FROM {q(table)} WHERE user_id = %s", (user_id,))
    state["inflight"] = [i for i in state["inflight"] if i["order_id"] not in order_ids]
    state["delivered"] = [i for i in state["delivered"] if i not in order_ids]
    _log_erasure(user_id, "hard_delete", now)
    bump(state, "hard_delete")


def tick(conn, state: dict):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    with conn.cursor() as cur:
        for _ in range(NEW_ORDERS_PER_TICK):
            start_order(cur, state, now)
        advance(cur, state, now)
        late_change(cur, state, now)
        tier_change(cur, state, now)
        erasure(cur, state, now)
    conn.commit()
    state["ticks"] += 1


def main():
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    print(
        f"simulator schema={SCHEMA} tick={TICK_SECONDS}s stage_ticks={STAGE_TICKS} "
        f"state={STATE_DIR}",
        flush=True,
    )
    while not STOP:
        if paused():
            print("paused (delete the PAUSE file to resume)", flush=True)
            time.sleep(TICK_SECONDS)
            continue
        try:
            with connect() as conn:
                state = load_state(conn)
                tick(conn, state)
                save_state(state)
            if state["ticks"] % 10 == 0:
                print(f"tick {state['ticks']} {state['counts']}", flush=True)
        except psycopg.Error as exc:
            print(f"postgres error: {exc}", flush=True)
            time.sleep(TICK_SECONDS)
        time.sleep(TICK_SECONDS)


if __name__ == "__main__":
    main()

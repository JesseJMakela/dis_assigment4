"""Assignment 4: SQL (PostgreSQL) + NoSQL (MongoDB) with replication.

Data split (after removing duplicate Transaction_IDs):
  1/3 only in PostgreSQL, 1/3 only in MongoDB, 1/3 in both.

Replication protocol (primary-copy with a replication log):
  * For the shared third, PostgreSQL is the PRIMARY and MongoDB is the REPLICA.
  * A change to a shared record is written to PostgreSQL together with an entry in
    the replication_log table, in ONE transaction (so the change is never lost).
  * The log entry is then pushed to MongoDB. On success it is marked 'done'.
    If MongoDB cannot be reached (or the link is switched off) the entry stays
    'pending' and is re-sent, in order, on the next sync.
  * A consistency check compares every shared record in both databases and can
    repair the replica from the primary (anti-entropy).

Run:  docker compose up -d   then   python app.py   and open http://localhost:5000
"""
import csv
import datetime
import re
from decimal import Decimal

import psycopg
import pymongo
from flask import Flask, flash, redirect, render_template, request, url_for
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pymongo.errors import PyMongoError

CSV_FILE = "Sales_transactions_2022_2025.csv"
PG_DSN = "host=localhost port=5432 dbname=assignment_4 user=postgres password=admin"

mongo_client = pymongo.MongoClient("mongodb://localhost:27017", serverSelectionTimeoutMS=3000)
mongo = mongo_client["assignment_4"]["transactions"]

app = Flask(__name__)
app.secret_key = "assignment4"

# Simulated network link between primary (PostgreSQL) and replica (MongoDB).
REPLICATION_LINK = {"up": True}

# (column, PostgreSQL type, value type)
COLUMNS = [
    ("transaction_id", "TEXT PRIMARY KEY", "str"),
    ("order_id", "TEXT", "str"),
    ("customer_id", "TEXT", "str"),
    ("customer_name", "TEXT", "str"),
    ("customer_age", "INTEGER", "int"),
    ("customer_gender", "TEXT", "str"),
    ("customer_segment", "TEXT", "str"),
    ("order_date", "DATE", "date"),
    ("order_time", "TIME", "time"),
    ("sales_channel", "TEXT", "str"),
    ("store_id", "TEXT", "str"),
    ("store_name", "TEXT", "str"),
    ("country", "TEXT", "str"),
    ("region", "TEXT", "str"),
    ("city", "TEXT", "str"),
    ("product_id", "TEXT", "str"),
    ("product_name", "TEXT", "str"),
    ("product_category", "TEXT", "str"),
    ("product_subcategory", "TEXT", "str"),
    ("quantity", "INTEGER", "int"),
    ("unit_price", "NUMERIC", "float"),
    ("discount_percentage", "NUMERIC", "float"),
    ("sales_amount", "NUMERIC", "float"),
    ("cost_amount", "NUMERIC", "float"),
    ("profit", "NUMERIC", "float"),
    ("payment_method", "TEXT", "str"),
    ("order_status", "TEXT", "str"),
    ("shipping_method", "TEXT", "str"),
    ("delivery_days", "INTEGER", "int"),
    ("return_flag", "TEXT", "str"),
    ("return_reason", "TEXT", "str"),
    ("sales_representative", "TEXT", "str"),
    ("promotion_code", "TEXT", "str"),
    ("customer_rating", "NUMERIC", "float"),
    ("inventory_level", "INTEGER", "int"),
    ("order_year", "INTEGER", "int"),
]
COL_NAMES = [c[0] for c in COLUMNS]
COL_TYPES = {c[0]: c[2] for c in COLUMNS}
SEARCH_FIELDS = ["transaction_id", "customer_name", "product_name", "city", "order_status"]
LIST_COLUMNS = ["transaction_id", "customer_name", "product_name", "city",
                "order_date", "quantity", "sales_amount", "order_status"]


# ---------------------------------------------------------------- helpers
def pg():
    return psycopg.connect(PG_DSN, autocommit=True, row_factory=dict_row)


def convert(col, text):
    """Turn text from the CSV or the edit form into a typed value (None if empty)."""
    text = (text or "").strip()
    if text == "":
        return None
    kind = COL_TYPES[col]
    if kind == "int":
        return int(float(text))
    if kind == "float":
        return float(text)
    if kind == "date":
        return datetime.date.fromisoformat(text).isoformat()
    if kind == "time":
        return datetime.time.fromisoformat(text).isoformat()
    return text


def norm(value):
    """Normalise a value so PostgreSQL and MongoDB copies can be compared."""
    if value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, (Decimal, float)):
        return round(float(value), 2)
    if isinstance(value, (datetime.date, datetime.time)):
        return value.isoformat()
    return str(value)


def clean_pg(row):
    return {c: norm(row.get(c)) for c in COL_NAMES} if row else None


def clean_mongo(doc):
    return {c: norm(doc.get(c)) for c in COL_NAMES} if doc else None


def init_schema():
    cols = ", ".join(f"{name} {pgtype}" for name, pgtype, _ in COLUMNS)
    with pg() as c:
        c.execute(f"CREATE TABLE IF NOT EXISTS transactions ({cols}, replicated BOOLEAN NOT NULL DEFAULT FALSE)")
        c.execute("""CREATE TABLE IF NOT EXISTS replication_log (
                       id SERIAL PRIMARY KEY,
                       transaction_id TEXT NOT NULL,
                       op TEXT NOT NULL,
                       field TEXT,
                       new_value JSONB,
                       status TEXT NOT NULL DEFAULT 'pending',
                       created_at TIMESTAMP NOT NULL DEFAULT now(),
                       applied_at TIMESTAMP)""")
    mongo.create_index("transaction_id", unique=True)


# ---------------------------------------------------------------- loading
def load_csv():
    with open(CSV_FILE, newline="", encoding="utf-8") as f:
        raw = list(csv.DictReader(f))
    seen, rows = set(), []
    for r in raw:  # drop duplicate Transaction_IDs, keep the first one
        if r["Transaction_ID"] in seen:
            continue
        seen.add(r["Transaction_ID"])
        rows.append({key.lower(): convert(key.lower(), value) for key, value in r.items()})

    with pg() as c:
        c.execute("DROP TABLE IF EXISTS transactions")
        c.execute("DROP TABLE IF EXISTS replication_log")
    mongo.drop()
    init_schema()

    pg_rows, mongo_docs = [], []
    for i, row in enumerate(rows):
        part = i % 3  # 0 = PostgreSQL only, 1 = MongoDB only, 2 = both
        if part in (0, 2):
            pg_rows.append([row[c] for c in COL_NAMES] + [part == 2])
        if part in (1, 2):
            doc = {k: v for k, v in row.items() if v is not None}  # schemaless: skip empty fields
            if part == 2:
                doc["replica_of"] = "postgresql"
            mongo_docs.append(doc)

    with pg() as c:
        with c.cursor().copy(f"COPY transactions ({', '.join(COL_NAMES)}, replicated) FROM STDIN") as cp:
            for r in pg_rows:
                cp.write_row(r)
    mongo.insert_many(mongo_docs)
    return len(raw), len(rows)


# ---------------------------------------------------------------- statistics
def stats():
    with pg() as c:
        pg_total = c.execute("SELECT count(*) AS n FROM transactions").fetchone()["n"]
        shared = c.execute("SELECT count(*) AS n FROM transactions WHERE replicated").fetchone()["n"]
        pending = c.execute("SELECT count(*) AS n FROM replication_log WHERE status='pending'").fetchone()["n"]
        log = c.execute("SELECT * FROM replication_log ORDER BY id DESC LIMIT 8").fetchall()
    mongo_total = mongo.count_documents({})
    return {
        "pg_total": pg_total, "mongo_total": mongo_total, "shared": shared,
        "pg_only": pg_total - shared,
        "mongo_only": mongo.count_documents({"replica_of": {"$exists": False}}),
        "pending": pending, "log": log,
    }


# ---------------------------------------------------------------- search
def search(field, query, scope):
    if field not in SEARCH_FIELDS:
        field = "transaction_id"
    pg_rows, mongo_rows = [], []
    if scope in ("all", "pg"):
        with pg() as c:
            pg_rows = c.execute(
                f"SELECT * FROM transactions WHERE {field} ILIKE %s ORDER BY transaction_id",
                (f"%{query}%",)).fetchall()
    if scope in ("all", "mongo"):
        mongo_rows = list(mongo.find({field: {"$regex": re.escape(query), "$options": "i"}})
                          .sort("transaction_id", 1))

    with pg() as c:
        pg_ids = {r["transaction_id"] for r in c.execute("SELECT transaction_id FROM transactions")}
    mongo_ids = {d["transaction_id"] for d in mongo.find({}, {"transaction_id": 1})}

    results = {}
    for r in pg_rows:
        results[r["transaction_id"]] = clean_pg(r)
    for d in mongo_rows:
        results.setdefault(d["transaction_id"], clean_mongo(d))  # primary copy wins for shared rows
    out = []
    for tid in sorted(results):
        row = results[tid]
        where = [n for n, ids in (("PostgreSQL", pg_ids), ("MongoDB", mongo_ids)) if tid in ids]
        row["location"] = "Both" if len(where) == 2 else where[0]
        out.append(row)
    return out


# ---------------------------------------------------------------- replication
def apply_to_replica(entry):
    if not REPLICATION_LINK["up"]:
        raise PyMongoError("replication link is down")
    tid = entry["transaction_id"]
    if entry["op"] == "delete":
        mongo.delete_one({"transaction_id": tid})
    elif entry["new_value"] is None:
        mongo.update_one({"transaction_id": tid}, {"$unset": {entry["field"]: ""}})
    else:
        mongo.update_one({"transaction_id": tid}, {"$set": {entry["field"]: entry["new_value"]}})


def sync_pending():
    """Send pending log entries to MongoDB in order. Returns (applied, still_pending)."""
    applied = 0
    with pg() as c:
        entries = c.execute("SELECT * FROM replication_log WHERE status='pending' ORDER BY id").fetchall()
        for e in entries:
            try:
                apply_to_replica(e)
            except PyMongoError:
                break  # keep order: stop at the first failure
            c.execute("UPDATE replication_log SET status='done', applied_at=now() WHERE id=%s", (e["id"],))
            applied += 1
    return applied, len(entries) - applied


def check_consistency():
    """Compare every shared record in the primary and the replica."""
    with pg() as c:
        primary = {r["transaction_id"]: clean_pg(r)
                   for r in c.execute("SELECT * FROM transactions WHERE replicated")}
    replica = {d["transaction_id"]: clean_mongo(d) for d in mongo.find({"replica_of": {"$exists": True}})}
    issues = []
    for tid in sorted(set(primary) | set(replica)):
        p, r = primary.get(tid), replica.get(tid)
        if p is None:
            issues.append((tid, "exists only in MongoDB replica (deleted on primary)"))
        elif r is None:
            issues.append((tid, "missing from MongoDB replica"))
        else:
            diff = [f"{c}: PostgreSQL={p[c]!r} / MongoDB={r[c]!r}" for c in COL_NAMES if p[c] != r[c]]
            if diff:
                issues.append((tid, "; ".join(diff)))
    return len(primary), issues


def repair_replica():
    """Anti-entropy: send pending log, then overwrite any differing replica copy from the primary."""
    sync_pending()
    if not REPLICATION_LINK["up"]:
        return 0
    _, issues = check_consistency()
    with pg() as c:
        for tid, _ in issues:
            row = c.execute("SELECT * FROM transactions WHERE transaction_id=%s", (tid,)).fetchone()
            if row is None:
                mongo.delete_one({"transaction_id": tid})
            else:
                doc = {k: v for k, v in clean_pg(row).items() if v is not None}
                doc["replica_of"] = "postgresql"
                mongo.replace_one({"transaction_id": tid}, doc, upsert=True)
    return len(issues)


# ---------------------------------------------------------------- modification
def locate(tid):
    with pg() as c:
        pg_row = c.execute("SELECT * FROM transactions WHERE transaction_id=%s", (tid,)).fetchone()
    return pg_row, mongo.find_one({"transaction_id": tid})


def modify(tid, op, field=None, value=None):
    pg_row, mongo_doc = locate(tid)
    done = "Updated" if op == "update" else "Deleted"
    if pg_row:  # PostgreSQL holds it: write there (primary)
        with pg() as c, c.transaction():
            if op == "update":
                c.execute(f"UPDATE transactions SET {field}=%s WHERE transaction_id=%s", (value, tid))
            else:
                c.execute("DELETE FROM transactions WHERE transaction_id=%s", (tid,))
            if pg_row["replicated"]:
                c.execute("INSERT INTO replication_log (transaction_id, op, field, new_value) "
                          "VALUES (%s, %s, %s, %s)", (tid, op, field, Jsonb(value)))
        if not pg_row["replicated"]:
            return f"{done} in PostgreSQL (record exists only there)."
        applied, pending = sync_pending()
        if pending:
            return (f"{done} in PostgreSQL (primary). Replication link is DOWN: "
                    f"{pending} change(s) waiting in the replication log.")
        return f"{done} in PostgreSQL (primary) and replicated to MongoDB."
    if mongo_doc:  # MongoDB-only record
        if op == "delete":
            mongo.delete_one({"transaction_id": tid})
        elif value is None:
            mongo.update_one({"transaction_id": tid}, {"$unset": {field: ""}})
        else:
            mongo.update_one({"transaction_id": tid}, {"$set": {field: value}})
        return f"{done} in MongoDB (record exists only there)."
    return "Record not found."


# ---------------------------------------------------------------- web pages
@app.route("/")
def index():
    check = None
    if request.args.get("check"):
        check = check_consistency()
    return render_template("index.html", s=stats(), link=REPLICATION_LINK["up"], check=check)


@app.post("/load")
def load():
    total, unique = load_csv()
    flash(f"Loaded {unique} unique records ({total - unique} duplicates removed): "
          f"1/3 PostgreSQL only, 1/3 MongoDB only, 1/3 in both.")
    return redirect(url_for("index"))


@app.route("/search")
def search_page():
    field = request.args.get("field", "customer_name")
    query = request.args.get("q", "")
    scope = request.args.get("scope", "all")
    results = search(field, query, scope) if "q" in request.args else None
    return render_template("search.html", results=results, field=field, q=query, scope=scope,
                           fields=SEARCH_FIELDS, columns=LIST_COLUMNS)


@app.route("/record/<tid>")
def record(tid):
    pg_row, mongo_doc = locate(tid)
    return render_template("record.html", tid=tid, pg=clean_pg(pg_row), mongo=clean_mongo(mongo_doc),
                           shared=bool(pg_row and pg_row["replicated"]), columns=COL_NAMES)


@app.post("/record/<tid>/update")
def update(tid):
    field = request.form["field"]
    if field not in COL_NAMES or field == "transaction_id":
        flash("Field cannot be changed.")
        return redirect(url_for("record", tid=tid))
    try:
        value = convert(field, request.form.get("value"))
    except ValueError:
        flash(f"'{request.form.get('value')}' is not a valid {COL_TYPES[field]} value for {field}.")
        return redirect(url_for("record", tid=tid))
    flash(modify(tid, "update", field, value))
    return redirect(url_for("record", tid=tid))


@app.post("/record/<tid>/delete")
def delete(tid):
    flash(modify(tid, "delete"))
    return redirect(url_for("index"))


@app.post("/replication/link")
def toggle_link():
    REPLICATION_LINK["up"] = not REPLICATION_LINK["up"]
    flash(f"Replication link to MongoDB is now {'UP' if REPLICATION_LINK['up'] else 'DOWN'}.")
    return redirect(request.referrer or url_for("index"))


@app.post("/replication/sync")
def sync():
    applied, pending = sync_pending()
    flash(f"Sync: {applied} change(s) sent to MongoDB, {pending} still pending.")
    return redirect(url_for("index"))


@app.post("/replication/repair")
def repair():
    if not REPLICATION_LINK["up"]:
        flash("Cannot repair: replication link is DOWN.")
    else:
        flash(f"Repair: {repair_replica()} record(s) copied from PostgreSQL to MongoDB.")
    return redirect(url_for("index", check=1))


if __name__ == "__main__":
    init_schema()
    app.run(debug=False, port=5000)

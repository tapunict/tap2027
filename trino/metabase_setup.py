"""Configure Metabase over Trino through its REST API (reproducible demo).

Creates the Trino view lake.analytics.order_lines (if missing), the
admin user, the Trino database connection, a model, six questions and
the "Pizza lakehouse" dashboard with a City filter.

    pip install requests
    python metabase_setup.py            # Metabase at localhost:3001

If you already created the admin user in the browser, pass its credentials:

    MB_EMAIL=you@example.com MB_PASSWORD='...' python metabase_setup.py
"""

import os
import sys
import time

import requests

MB = "http://localhost:3001"
TRINO_URL = "http://localhost:8180"    # from the host
ADMIN = {"email": os.getenv("MB_EMAIL", "admin@tap.local"),
         "password": os.getenv("MB_PASSWORD", "TapMetabase2027!"),
         "first_name": "TAP", "last_name": "Admin"}
TRINO = {"host": "trino", "port": 8080, "catalog": "lake",
         "user": "metabase", "ssl": False}   # lab Trino: no auth, no TLS

s = requests.Session()


def api(method, path, **kw):
    r = s.request(method, MB + "/api" + path, timeout=60, **kw)
    if r.status_code >= 400:
        sys.exit(f"{method} {path} -> {r.status_code}: {r.text[:500]}")
    return r.json() if r.text else None


VIEW = [
    "CREATE SCHEMA IF NOT EXISTS lake.analytics",
    """CREATE OR REPLACE VIEW lake.analytics.order_lines AS
SELECT o.kafka_timestamp AS ordered_at, o.store_order_id,
       o.store_id, s.name AS store_name, s.city, s.region,
       l.category, l.quantity, l.net_price
FROM lake.pizza.orders o
CROSS JOIN UNNEST(o.order_lines) AS l
LEFT JOIN ref.public.stores s ON o.store_id = s.store_id""",
]


def trino(sql):
    """Run one statement with Trino's REST protocol (POST, follow nextUri)."""
    r = requests.post(f"{TRINO_URL}/v1/statement", data=sql,
                      headers={"X-Trino-User": "metabase-setup"}).json()
    while "nextUri" in r:
        r = requests.get(r["nextUri"]).json()
    if "error" in r:
        sys.exit(f"Trino: {r['error']['message']}")


def login():
    props = api("GET", "/session/properties")
    if not props.get("has-user-setup"):
        api("POST", "/setup", json={
            "token": props["setup-token"], "user": ADMIN,
            "prefs": {"site_name": "TAP 2026/2027", "allow_tracking": False}})
        print("admin user created")
    try:
        sid = api("POST", "/session", json={"username": ADMIN["email"],
                                             "password": ADMIN["password"]})
    except SystemExit as e:
        sys.exit(f"{e.code}\nlogin as {ADMIN['email']} failed: if you created the admin in the browser, "
                 "run with MB_EMAIL=... MB_PASSWORD=... (see the docstring)")
    s.headers["X-Metabase-Session"] = sid["id"]


def trino_database():
    for db in api("GET", "/database")["data"]:
        if db["engine"] == "starburst":
            return db["id"]
    db = api("POST", "/database", json={
        "engine": "starburst", "name": "Pizza lakehouse (Trino)",
        "details": TRINO})
    print(f"database {db['id']} created, engine starburst (Trino)")
    return db["id"]


def wait_for_table(db_id, schema, name):
    for _ in range(60):
        meta = api("GET", f"/database/{db_id}/metadata")
        for t in meta["tables"]:
            if t["schema"] == schema and t["name"] == name and t["fields"]:
                return t["id"], {f["name"]: f["id"] for f in t["fields"]}
        api("POST", f"/database/{db_id}/sync_schema")
        time.sleep(5)
    sys.exit(f"table {schema}.{name} not synced")


def card(name, db_id, query, display, viz=None, kind="question"):
    for c in api("GET", "/card", params={"f": "all"}):
        if c["name"] == name and not c.get("archived"):
            return c["id"]
    c = api("POST", "/card", json={
        "name": name, "type": kind, "display": display,
        "dataset_query": {"database": db_id, "type": "query",
                          "query": query},
        "visualization_settings": viz or {}})
    print(f"{kind} {c['id']}: {name}")
    return c["id"]


def native_card(name, db_id, sql, tags):
    for c in api("GET", "/card", params={"f": "all"}):
        if c["name"] == name and not c.get("archived"):
            return c["id"]
    c = api("POST", "/card", json={
        "name": name, "type": "question", "display": "table",
        "dataset_query": {"database": db_id, "type": "native",
                          "native": {"query": sql,
                                     "template-tags": tags}},
        "visualization_settings": {}})
    print(f"question {c['id']}: {name} (native SQL)")
    return c["id"]


def main():
    for sql in VIEW:                     # same view as sql/demo.sql
        trino(sql)
    login()
    db = trino_database()
    tid, f = wait_for_table(db, "analytics", "order_lines")
    F = lambda n: ["field", f[n], None]                    # noqa: E731
    revenue = ["sum", F("net_price")]

    card("Order lines", db, {"source-table": tid}, "table", kind="model")
    orders = ["distinct", F("store_order_id")]
    y = lambda t: {"graph.y_axis.title_text": t}           # noqa: E731
    cards = [  # (card id, col, row, width, height)
        (card("Orders", db, {"source-table": tid,
              "aggregation": [orders]}, "scalar"), 0, 0, 6, 3),
        (card("Revenue (EUR)", db, {"source-table": tid,
              "aggregation": [revenue]}, "scalar"), 6, 0, 6, 3),
        (card("Orders per minute", db, {
            "source-table": tid, "aggregation": [orders],
            "breakout": [["field", f["ordered_at"],
                          {"temporal-unit": "minute"}]]},
            "line", y("Orders")), 0, 3, 12, 6),
        (card("Revenue by category", db, {
            "source-table": tid, "aggregation": [revenue],
            "breakout": [F("category")]}, "pie"), 12, 0, 12, 9),
        (card("Revenue by city", db, {
            "source-table": tid, "aggregation": [revenue],
            "breakout": [F("city")],
            "order-by": [["desc", ["aggregation", 0]]]},
            "bar", y("Revenue (EUR)")), 0, 9, 24, 6),
    ]

    # A native SQL question with an optional variable ([[ ... ]])
    sql = """SELECT store_name, city,
       count(DISTINCT store_order_id) AS orders,
       round(sum(net_price), 2) AS revenue
FROM analytics.order_lines
WHERE 1 = 1 [[AND region = {{region}}]]
GROUP BY store_name, city
ORDER BY revenue DESC
LIMIT 5"""
    native_card("Top 5 stores (SQL)", db, sql, {"region": {
        "id": "region", "name": "region", "display-name": "Region",
        "type": "text", "default": None}})

    name = "Pizza lakehouse"
    dash = next((d for d in api("GET", "/dashboard")
                 if d["name"] == name), None)
    param = {"id": "city", "name": "City", "slug": "city",
             "type": "string/=", "sectionId": "string"}
    if dash is None:
        dash = api("POST", "/dashboard", json={
            "name": name, "parameters": [param],
            "description": "Iceberg orders + PostgreSQL stores, via Trino"})
    dashcards = [{
        "id": -(i + 1), "card_id": cid, "col": col, "row": row,
        "size_x": w, "size_y": h,
        "parameter_mappings": [{
            "parameter_id": "city", "card_id": cid,
            "target": ["dimension", F("city")]}],
    } for i, (cid, col, row, w, h) in enumerate(cards)]
    api("PUT", f"/dashboard/{dash['id']}",
        json={"parameters": [param], "width": "fixed",
              "dashcards": dashcards})
    print(f"dashboard: {MB}/dashboard/{dash['id']}")


if __name__ == "__main__":
    main()

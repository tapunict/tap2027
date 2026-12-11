"""Query Trino from Python (DB-API) and load the result into pandas.

    pip install trino pandas
    python trino_client.py
"""

import pandas as pd
from trino.dbapi import connect

conn = connect(
    host="localhost", port=8180,   # Trino coordinator
    user="student",                # no auth in the lab
    catalog="lake", schema="pizza",
)

SQL = """
SELECT s.city, l.category,
       count(DISTINCT o.store_order_id) AS orders,
       round(sum(l.net_price), 2)       AS revenue
FROM orders o
CROSS JOIN UNNEST(o.order_lines) AS l
JOIN ref.public.stores s ON o.store_id = s.store_id
WHERE o.kafka_timestamp > current_timestamp - INTERVAL '1' HOUR
GROUP BY s.city, l.category
"""

cur = conn.cursor()
cur.execute(SQL)
rows = cur.fetchall()
cols = [d[0] for d in cur.description]
df = pd.DataFrame(rows, columns=cols)

print(f"query id: {cur.query_id}, rows: {len(df)}")
print(df.pivot_table(index="city", columns="category",
                     values="revenue", aggfunc="sum").round(0))

-- Lesson 23 demo queries (Trino 484).
--   docker compose exec trino trino -f /sql/demo.sql
-- Or paste them one by one in the interactive CLI:
--   docker compose exec -it trino trino --catalog lake --schema pizza

-- 1. Catalogs, schemas, tables
SHOW CATALOGS;
SHOW SCHEMAS FROM lake;
SHOW TABLES FROM lake.pizza;
DESCRIBE lake.pizza.orders;

-- 2. Analytics on the Iceberg table written by Spark
SELECT count(*) AS orders,
       min(kafka_timestamp) AS first_order,
       max(kafka_timestamp) AS last_order
FROM lake.pizza.orders;

SELECT o.store_id,
       count(DISTINCT o.store_order_id) AS orders,
       round(sum(l.net_price), 2) AS revenue
FROM lake.pizza.orders o
CROSS JOIN UNNEST(o.order_lines) AS l
GROUP BY o.store_id
ORDER BY revenue DESC;

-- window functions: best category per store, running total per minute
WITH by_cat AS (
  SELECT o.store_id, l.category, sum(l.net_price) AS revenue
  FROM lake.pizza.orders o
  CROSS JOIN UNNEST(o.order_lines) AS l
  GROUP BY 1, 2)
SELECT store_id, category, round(revenue, 2) AS revenue,
       rank() OVER (PARTITION BY store_id
                    ORDER BY revenue DESC) AS rnk
FROM by_cat
ORDER BY store_id, rnk;

SELECT minute, orders,
       sum(orders) OVER (ORDER BY minute) AS running_total
FROM (SELECT date_trunc('minute', kafka_timestamp) AS minute,
             count(*) AS orders
      FROM lake.pizza.orders GROUP BY 1)
ORDER BY minute;

-- 3. Iceberg metadata tables and time travel
SELECT committed_at, snapshot_id, operation,
       summary['added-records'] AS added
FROM lake.pizza."orders$snapshots"
ORDER BY committed_at DESC LIMIT 5;

SELECT count(*) AS files, sum(record_count) AS records,
       round(avg(file_size_in_bytes)) AS avg_bytes
FROM lake.pizza."orders$files";

SELECT count(*) AS two_minutes_ago
FROM lake.pizza.orders
FOR TIMESTAMP AS OF current_timestamp - INTERVAL '2' MINUTE;

-- 4. Federation: Iceberg (RustFS) JOIN PostgreSQL
SELECT s.name, s.city, count(o.store_order_id) AS orders
FROM ref.public.stores s
LEFT JOIN lake.pizza.orders o ON o.store_id = s.store_id
GROUP BY s.name, s.city
ORDER BY orders DESC;

-- 5. Trino writes Iceberg too: a view and a table for Metabase
CREATE SCHEMA IF NOT EXISTS lake.analytics;

CREATE OR REPLACE VIEW lake.analytics.order_lines AS
SELECT o.kafka_timestamp AS ordered_at, o.store_order_id,
       o.store_id, s.name AS store_name, s.city, s.region,
       l.category, l.quantity, l.net_price
FROM lake.pizza.orders o
CROSS JOIN UNNEST(o.order_lines) AS l
LEFT JOIN ref.public.stores s ON o.store_id = s.store_id;

CREATE OR REPLACE TABLE lake.analytics.store_revenue
WITH (partitioning = ARRAY['region']) AS
SELECT region, city, store_name,
       count(DISTINCT store_order_id) AS orders,
       round(sum(net_price), 2) AS revenue
FROM lake.analytics.order_lines
GROUP BY 1, 2, 3;

SELECT * FROM lake.analytics.store_revenue ORDER BY revenue DESC;

-- Real-Time Sales Analytics — schema
-- Applied automatically by the postgres container on first boot
-- (mounted at /docker-entrypoint-initdb.d/01_init.sql).

-- ============================================================
-- Fact table: raw, append-only sales events
-- ============================================================
CREATE TABLE IF NOT EXISTS raw_sales (
    transaction_id  UUID PRIMARY KEY,
    ts              TIMESTAMPTZ NOT NULL,
    store_id        INTEGER NOT NULL,
    region          TEXT NOT NULL,
    product_id      TEXT NOT NULL,
    category        TEXT NOT NULL,
    quantity        INTEGER NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),
    payment_method  TEXT NOT NULL,
    revenue         NUMERIC(12, 2) GENERATED ALWAYS AS (quantity * unit_price) STORED,
    is_anomaly      BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_raw_sales_ts        ON raw_sales (ts);
CREATE INDEX IF NOT EXISTS idx_raw_sales_region     ON raw_sales (region);
CREATE INDEX IF NOT EXISTS idx_raw_sales_category   ON raw_sales (category);
CREATE INDEX IF NOT EXISTS idx_raw_sales_store      ON raw_sales (store_id);

-- Stretch goal note: if data volume grows enough to matter, convert this to
-- a declaratively partitioned table (PARTITION BY RANGE (ts), daily ranges,
-- pg_partman or manual monthly migration) — schema shape doesn't need to
-- change, just table creation + a partition-maintenance job.

-- ============================================================
-- Aggregate tables: tumbling window KPIs
-- ============================================================
CREATE TABLE IF NOT EXISTS sales_kpis_1min (
    window_start    TIMESTAMPTZ NOT NULL,
    region          TEXT NOT NULL,
    category        TEXT NOT NULL,
    revenue         NUMERIC(14, 2) NOT NULL DEFAULT 0,
    orders          INTEGER NOT NULL DEFAULT 0,
    avg_order_value NUMERIC(12, 2) NOT NULL DEFAULT 0,
    revenue_zscore  NUMERIC(8, 4),
    is_anomalous    BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, region, category)
);

CREATE TABLE IF NOT EXISTS sales_kpis_5min (
    window_start    TIMESTAMPTZ NOT NULL,
    region          TEXT NOT NULL,
    category        TEXT NOT NULL,
    revenue         NUMERIC(14, 2) NOT NULL DEFAULT 0,
    orders          INTEGER NOT NULL DEFAULT 0,
    avg_order_value NUMERIC(12, 2) NOT NULL DEFAULT 0,
    revenue_zscore  NUMERIC(8, 4),
    is_anomalous    BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, region, category)
);

CREATE INDEX IF NOT EXISTS idx_kpis_1min_window ON sales_kpis_1min (window_start DESC);
CREATE INDEX IF NOT EXISTS idx_kpis_5min_window ON sales_kpis_5min (window_start DESC);

-- Delivery state for sales_kpis_1min / sales_kpis_5min.
-- scored_at: when the consumer last scored the window (NULL while it is open or was never scored).
-- pushed_at: the scored_at value push_to_powerbi.py last delivered (NULL if never pushed).
-- Idempotent. The columns are added once; rows that already existed then are backfilled as scored
-- and pushed (their windows were scored before this migration), so an upgrade re-scores, re-alerts
-- and re-pushes nothing. The consumer runs this at startup only if a column is missing.
DO $$
DECLARE
    t TEXT;
    size INTERVAL;
BEGIN
    FOR t, size IN VALUES ('sales_kpis_1min', INTERVAL '1 minute'), ('sales_kpis_5min', INTERVAL '5 minutes') LOOP
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                       WHERE table_schema = current_schema() AND table_name = t AND column_name = 'scored_at') THEN
            EXECUTE format('ALTER TABLE %I ADD COLUMN scored_at TIMESTAMPTZ, ADD COLUMN pushed_at TIMESTAMPTZ', t);
            EXECUTE format('UPDATE %I SET scored_at = updated_at, pushed_at = updated_at WHERE window_start + $1 <= now()', t)
                USING size;
        END IF;
    END LOOP;
END $$;
CREATE INDEX IF NOT EXISTS idx_kpis_1min_unpushed ON sales_kpis_1min (window_start, region, category)
    WHERE scored_at IS NOT NULL AND pushed_at IS DISTINCT FROM scored_at;


-- ============================================================
-- Analytical views
-- ============================================================

-- Top products by revenue, for "today" (server-local calendar day)
CREATE OR REPLACE VIEW top_products_today AS
SELECT
    product_id,
    category,
    SUM(revenue)   AS total_revenue,
    SUM(quantity)  AS total_units,
    COUNT(*)       AS order_count
FROM raw_sales
WHERE ts >= date_trunc('day', now())
GROUP BY product_id, category
ORDER BY total_revenue DESC;

-- Live revenue by region (last 24h, biased toward recency for a "live" feel)
CREATE OR REPLACE VIEW revenue_by_region_live AS
SELECT
    region,
    SUM(revenue)                                   AS total_revenue,
    COUNT(*)                                        AS order_count,
    ROUND(SUM(revenue) / NULLIF(COUNT(*), 0), 2)    AS avg_order_value,
    MAX(ts)                                         AS last_transaction_at
FROM raw_sales
WHERE ts >= now() - INTERVAL '24 hours'
GROUP BY region
ORDER BY total_revenue DESC;

-- Hourly revenue trend (last 48h) for a Power BI line chart
CREATE OR REPLACE VIEW hourly_revenue_trend AS
SELECT
    date_trunc('hour', ts) AS hour_bucket,
    SUM(revenue)           AS revenue,
    COUNT(*)               AS orders
FROM raw_sales
WHERE ts >= now() - INTERVAL '48 hours'
GROUP BY hour_bucket
ORDER BY hour_bucket;

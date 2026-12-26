-- Delivery state for sales_kpis_1min / sales_kpis_5min.
-- scored_at: when the consumer last scored the window (NULL while it is open or was never scored).
-- pushed_at: the scored_at value push_to_powerbi.py last delivered (NULL if never pushed).
-- The consumer also runs these idempotent statements at startup, so an existing database upgrades itself.
ALTER TABLE sales_kpis_1min ADD COLUMN IF NOT EXISTS scored_at TIMESTAMPTZ;
ALTER TABLE sales_kpis_1min ADD COLUMN IF NOT EXISTS pushed_at TIMESTAMPTZ;
ALTER TABLE sales_kpis_5min ADD COLUMN IF NOT EXISTS scored_at TIMESTAMPTZ;
ALTER TABLE sales_kpis_5min ADD COLUMN IF NOT EXISTS pushed_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_kpis_1min_unpushed ON sales_kpis_1min (window_start, region, category)
    WHERE scored_at IS NOT NULL AND pushed_at IS DISTINCT FROM scored_at;

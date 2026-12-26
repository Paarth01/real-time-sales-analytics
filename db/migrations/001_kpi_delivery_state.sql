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

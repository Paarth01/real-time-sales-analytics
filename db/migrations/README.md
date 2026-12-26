# Migrations

`db/init.sql` is the source of truth applied on first container boot. This directory is
where incremental migrations would go once the schema needs to evolve after initial
deployment. `init.sql` already includes every migration below, so a fresh database needs none of them.

| File | What it does | Applied by |
|---|---|---|
| `001_kpi_delivery_state.sql` | Adds `scored_at` / `pushed_at` to the KPI tables, for scoring recovery and `push_to_powerbi.py`; existing rows are backfilled as already scored and pushed | The consumer at startup, if the columns are missing (needs the tables' owner); or run it by hand with `psql -f`. Idempotent |

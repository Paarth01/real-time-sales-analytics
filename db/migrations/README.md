# Migrations

`db/init.sql` is the source of truth applied on first container boot. This directory is
where incremental migrations would go once the schema needs to evolve after initial
deployment (e.g., `001_partition_raw_sales_by_day.sql`). None are needed yet — kept empty
intentionally rather than duplicating `init.sql`'s statements as a fake "001_init.sql".

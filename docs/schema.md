# Schema Reference

## Entity-Relationship Diagram

```mermaid
erDiagram
    raw_sales {
        UUID transaction_id PK
        TIMESTAMPTZ ts
        INTEGER store_id
        TEXT region
        TEXT product_id
        TEXT category
        INTEGER quantity
        NUMERIC unit_price
        TEXT payment_method
        NUMERIC revenue "generated: quantity * unit_price"
        BOOLEAN is_anomaly
        TIMESTAMPTZ ingested_at
    }

    sales_kpis_1min {
        TIMESTAMPTZ window_start PK
        TEXT region PK
        TEXT category PK
        NUMERIC revenue
        INTEGER orders
        NUMERIC avg_order_value
        NUMERIC revenue_zscore
        BOOLEAN is_anomalous
        TIMESTAMPTZ updated_at
        TIMESTAMPTZ scored_at
        TIMESTAMPTZ pushed_at
    }

    sales_kpis_5min {
        TIMESTAMPTZ window_start PK
        TEXT region PK
        TEXT category PK
        NUMERIC revenue
        INTEGER orders
        NUMERIC avg_order_value
        NUMERIC revenue_zscore
        BOOLEAN is_anomalous
        TIMESTAMPTZ updated_at
        TIMESTAMPTZ scored_at
        TIMESTAMPTZ pushed_at
    }

    raw_sales ||--o{ sales_kpis_1min : "aggregated into (region, category, 1-min tumbling window)"
    raw_sales ||--o{ sales_kpis_5min : "aggregated into (region, category, 5-min tumbling window)"
```

Note: `sales_kpis_1min` / `sales_kpis_5min` aren't foreign-keyed to `raw_sales` in the DDL — the consumer recomputes them from `raw_sales` with a SQL aggregate (`INSERT … SELECT … ON CONFLICT DO UPDATE` over the windows a batch touches), so the relationship above is derivational rather than a physical constraint. This is intentional: enforcing an FK would require the consumer to hold a reference to every contributing `transaction_id` per window, which the consumer doesn't (and shouldn't) track.

## Views

| View | Grain | Window | Purpose |
|---|---|---|---|
| `top_products_today` | product_id, category | since midnight (server-local day) | Ranks products by revenue for a "best sellers today" tile |
| `revenue_by_region_live` | region | last 24h | Regional revenue/order-count/AOV, feeds the map/bar chart |
| `hourly_revenue_trend` | hour bucket | last 48h | Line-chart-ready revenue trend |

## Indexes

- `raw_sales`: `ts`, `region`, `category`, `store_id` — covers the view filters above plus ad-hoc slicing in Power BI.
- `sales_kpis_1min` / `sales_kpis_5min`: `window_start DESC` — optimizes "most recent windows" queries, which is the dashboard's dominant access pattern.

## Why two window tables instead of one with a `window_size` column

A single table with a `window_size` discriminator would need `window_size` as part of the primary key and every query would need to filter on it — easy to forget in a Power BI measure and silently double-count revenue across both grains. Separate tables make the grain unambiguous by construction, at the cost of a small amount of DDL duplication (acceptable here since there are exactly two grains and they're unlikely to grow — a 15-min or 1-hour grain would be better served by a Postgres materialized view over `sales_kpis_5min` than a third hand-maintained table).

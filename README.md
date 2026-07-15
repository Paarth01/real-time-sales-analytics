# Real-Time Sales Analytics Pipeline

A streaming analytics pipeline that ingests synthetic retail sales transactions through Apache Kafka, aggregates them into rolling KPI windows with a Python consumer, persists raw and aggregated data in PostgreSQL, and visualizes live KPIs in Power BI.

```
[Sales Event Generator] --> [Kafka Topic: sales_transactions]
                                      |
                                      v
                    [Kafka Consumer / Stream Processor (Python)]
                          |                        |
                          v                        v
                [PostgreSQL: raw_sales]   [PostgreSQL: agg tables /
                                             materialized views]
                                      |
                                      v
                          [Power BI: DirectQuery/Import
                           + optional Streaming Dataset via REST API]
```

See `docs/architecture.md` for a Mermaid diagram (renders directly on GitHub), and `docs/schema.md` for the ER diagram and per-view/index notes.

## Stack

Python 3.11, Apache Kafka (Confluent images), PostgreSQL 16, Docker Compose, Power BI.

## Quickstart

```bash
cp .env.example .env
docker-compose up --build
```

This brings up, in order (via healthchecks): `zookeeper` → `kafka` → `postgres` (auto-applies `db/init.sql`) → `producer` (starts emitting events) → `consumer` (starts aggregating). `pgadmin` is optional and available at `http://localhost:5050`.

To confirm data is flowing:

```bash
docker exec -it sales-postgres psql -U sales -d sales_analytics -c "SELECT count(*) FROM raw_sales;"
docker exec -it sales-postgres psql -U sales -d sales_analytics -c "SELECT * FROM sales_kpis_1min ORDER BY window_start DESC LIMIT 5;"
```

Or run the automated smoke test, which checks tables exist, `raw_sales` is actively growing, and `sales_kpis_1min` has valid recent windows — a clearer signal than "the containers are up" before you demo or screen-share:

```bash
pip install -r requirements-dev.txt --break-system-packages   # if not already installed
python scripts/smoke_test.py --timeout 30
```

## Environment Variables

All connection strings and topic names are externalized — see `.env.example`. Nothing is hardcoded in application code; both `producer` and `consumer` read config exclusively from environment variables (with sane local defaults for solo development outside Docker).

## Power BI Connection Steps

**Option A — DirectQuery / scheduled refresh (implemented):**
1. Open Power BI Desktop → Get Data → PostgreSQL database.
2. Server: `localhost:5432` (or whatever port you've mapped Postgres to locally — check `docker-compose ps`), Database: `sales_analytics`.
3. Choose **DirectQuery** for near-live refresh, or Import with a 1–5 min scheduled refresh.
4. When prompted for credentials, use the values from `.env` (`sales` / `sales_dev_password` by default). Leave the "apply to" level as the server address.
5. If Power BI shows an "Encryption Support" dialog offering to fall back to an unencrypted connection, click **OK** — this Postgres container doesn't run SSL (deliberately, to keep local dev simple; see the note below).
6. Pull in the views `revenue_by_region_live`, `top_products_today`, `hourly_revenue_trend`, and table `sales_kpis_1min`.
7. Build visuals: KPI cards (SUM(revenue), SUM(orders), AOV), a line chart on `hourly_revenue_trend`, a map/bar on `revenue_by_region_live`, a table on `top_products_today`.

![Live dashboard](docs/dashboard.png)

*Note on the numbers above:* revenue figures look large (well into eight figures) because the stack was left running unattended for several hours during testing. This isn't a bug — it's the anomaly injector in `generate_events.py` working as designed: ~3% of events get a 4–10x price spike or a 20–100 unit bulk order, and those heavy-tailed outliers pull the *mean* order value up substantially even though they're individually rare (observed AOV of ~$808 vs. a naive expected value of ~$520 from the base price ranges alone matches the math of that anomaly rate almost exactly). It's intentionally aggressive so the z-score anomaly flagging in `sales_kpis_1min` has something real to catch — see the "Anomaly indicator" table on the dashboard, filtered to `is_anomalous = TRUE`. For a "realistic-looking" demo number instead, lower `ANOMALY_RATE` in `.env` and let the stream run fresh for a shorter window.

*Note on SSL:* an earlier version of this stack tried terminating SSL on Postgres with a self-signed cert, since some Power BI Desktop versions default to requesting an encrypted connection. That created a worse problem — Power BI's driver won't trust a self-signed cert either, so it just traded one connection error for another with no clean fix in the UI. Simplest and most reliable for local dev: no SSL on the server, and accept Power BI's unencrypted-fallback prompt when it appears.

**Option B — Push (Streaming Dataset, extension):**
`powerbi/push_to_powerbi.py` polls `sales_kpis_1min` for new rows and pushes them to a Power BI **Streaming Dataset** via REST API for a tile that updates without manual refresh. Requires a Power BI Pro account, an Azure AD app registration, and a Push/Streaming dataset created in a Power BI workspace. See the script header for the exact setup steps and required env vars (`POWERBI_PUSH_URL`, or `AZURE_TENANT_ID`/`AZURE_CLIENT_ID`/`AZURE_CLIENT_SECRET`/`POWERBI_GROUP_ID`/`POWERBI_DATASET_ID` for the REST-auth flow).

## Design Decisions

**Kafka over a simpler queue (e.g., Redis Streams, RabbitMQ).** The brief specifically simulates a retail event stream at scale with multiple independent consumers in mind (raw persistence + windowed aggregation could just as easily be split into two consumer groups). Kafka's partitioned log and consumer-group model is the standard for this pattern and is what the target job postings (data engineering / backend) actually list, so it's the more representative choice for a portfolio piece even though it's heavier to operate than a queue.

**Window sizes (1-min and 5-min tumbling).** 1-minute windows give a dashboard tile that feels "live" without excessive write amplification to Postgres; 5-minute windows smooth noise for trend charts. Both are tumbling (non-overlapping) rather than sliding, which keeps the aggregation logic simple (`floor(timestamp / window_size)`) and idempotent — safe to upsert repeatedly if the consumer reprocesses a window.

**In-process Python windowing instead of Faust/Flink/Spark Streaming.** At the throughput this simulator produces (5–20 events/sec), a full stream-processing framework is overkill. The consumer buffers events per window key in memory and flushes completed windows to Postgres with `INSERT ... ON CONFLICT DO UPDATE`. This keeps the codebase small and dependency-light, at the cost of not being horizontally scalable — see below.

**Dedup by `transaction_id` at the consumer.** Kafka's at-least-once delivery means the consumer may see a message more than once after a rebalance. A `raw_sales` unique constraint on `transaction_id` plus `INSERT ... ON CONFLICT DO NOTHING` makes raw persistence idempotent; aggregate upserts are naturally idempotent because they recompute per window key.

## What I'd Do With More Time

- **Schema Registry (Avro/Protobuf)** instead of raw JSON, for stronger data contracts between producer and consumer and to catch schema drift at write time rather than read time.
- **Exactly-once semantics** via Kafka transactions (`enable.idempotence` + transactional producer, `isolation.level=read_committed` consumer) instead of relying on dedup-by-constraint.
- **Horizontal scaling** of the consumer: the current in-memory windowing assumes a single consumer instance per partition set holds all window state. A real deployment would partition `sales_transactions` by `region` or `store_id` and run one consumer replica per partition, or move to Faust/Flink for proper distributed window state.
- **Kubernetes deployment** (k3d/minikube manifests) instead of Compose, with a Kafka operator (Strimzi) rather than hand-rolled Zookeeper/Kafka containers.
- **Anomaly alerting** beyond the z-score flag already in the aggregation — push alerts to Slack/email when a window's revenue z-score crosses a threshold.
- **Partitioning `raw_sales` by day** (declarative partitioning) once data volume actually warrants it — schema is written to make this a straightforward migration (see comment in `db/init.sql`).

## Repo Structure

```
real-time-sales-analytics/
├── docker-compose.yml
├── .env.example
├── .github/workflows/ci.yml
├── producer/            # Kafka event generator
├── consumer/            # Kafka consumer + windowed aggregation
├── db/                  # schema + migrations
├── powerbi/             # optional streaming-dataset push script
├── tests/               # pytest unit tests
├── scripts/             # smoke_test.py — verifies the live stack end to end
└── docs/                # architecture + schema diagrams
```
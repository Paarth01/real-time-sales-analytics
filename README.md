# Real-Time Sales Analytics Pipeline

[![CI](https://github.com/Paarth01/real-time-sales-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/Paarth01/real-time-sales-analytics/actions/workflows/ci.yml)
[![Tests](https://img.shields.io/badge/tests-37%20passing-brightgreen)](tests/)
[![Python 3.11](https://img.shields.io/badge/python-3.11-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

**A Kafka → PostgreSQL → Power BI streaming pipeline with Avro schema contracts, real-time anomaly alerting, and a Kubernetes deployment path — built, tested, and CI'd end to end.**

<!--
  Record a short screen capture of the Power BI dashboard's Page Refresh
  visibly updating (ScreenToGif on Windows, or macOS's built-in Cmd+Shift+5
  screen recording -> convert to GIF), save it as docs/demo.gif, and this
  renders automatically. A live dashboard beats a static screenshot by a
  wide margin for a first impression — this is the single highest-leverage
  thing left to add to this README.
-->
![Live dashboard demo](docs/demo.gif)

**What this demonstrates:**
- **Event streaming** — Kafka producer/consumer with tumbling-window aggregation (1-min / 5-min), not just a toy pub/sub example
- **Schema contracts** — Avro + Confluent Schema Registry, including a real backward-compatible schema evolution (`is_anomaly` field with a default)
- **Production concerns handled, not skipped** — idempotent dedup, anomaly detection via rolling z-score, real Slack/email alerting with cooldown, honest documentation of what's simplified vs. production-grade
- **Actually tested** — 37 unit tests (including a real Avro round-trip test against the schema, not a mock), green CI on every push
- **Two deployment paths** — Docker Compose for local dev, Kubernetes manifests (validated against the real K8s OpenAPI schema) for a cluster
- **BI integration** — live Power BI dashboard via DirectQuery, with an optional Streaming Dataset push path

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

This brings up, in order (via healthchecks): `zookeeper` → `kafka` → `schema-registry` (Avro schema validation) + `postgres` (auto-applies `db/init.sql`) → `producer` (registers the schema, starts emitting events) → `consumer` (starts aggregating). `pgadmin` is optional and available at `http://localhost:5050`.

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

**Alternative: Kubernetes.** The whole stack also deploys to a local k3d/minikube cluster instead of Compose — see [`k8s/README.md`](k8s/README.md) for full setup, teardown, and an honest list of what's simplified vs. a production Kubernetes deployment.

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

## Anomaly Alerting

The consumer already flags anomalous windows via a rolling z-score (`sales_kpis_1min.is_anomalous`, visible in the dashboard's anomaly table). `consumer/alerting.py` turns that flag into a real notification — Slack and/or email, both independently optional. Nothing fires unless configured; this is safe to leave enabled with no channels set up (CI, local dev with no `.env` alerting section filled in).

**Slack setup:**
1. Create an [Incoming Webhook](https://api.slack.com/messaging/webhooks) in a Slack workspace, pick a channel.
2. Set `SLACK_WEBHOOK_URL` in `.env` to the generated webhook URL.

**Email setup (any SMTP provider — Gmail, SendGrid, etc.):**
1. Set `ALERT_EMAIL_TO`, `ALERT_EMAIL_FROM`, `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASSWORD` in `.env`. Leave `SMTP_USE_TLS=true` unless your provider specifically requires otherwise.
2. For Gmail specifically: `SMTP_HOST=smtp.gmail.com`, `SMTP_PORT=587`, and `SMTP_PASSWORD` must be an [app password](https://myaccount.google.com/apppasswords), not your regular account password.

**Cooldown:** `ALERT_COOLDOWN_SECONDS` (default 300) suppresses repeat alerts for the same `(region, category)` pair within the window — without it, the anomaly injector's ~3% event-level trigger rate would flood both channels with near-duplicate alerts for what's really one ongoing spike. It also naturally dedupes the 1-minute and 5-minute aggregation tables both flagging the same underlying event moments apart.

## Design Decisions

**Kafka over a simpler queue (e.g., Redis Streams, RabbitMQ).** The brief specifically simulates a retail event stream at scale with multiple independent consumers in mind (raw persistence + windowed aggregation could just as easily be split into two consumer groups). Kafka's partitioned log and consumer-group model is the standard for this pattern and is what the target job postings (data engineering / backend) actually list, so it's the more representative choice for a portfolio piece even though it's heavier to operate than a queue.

**Avro + Schema Registry over raw JSON.** JSON gives zero enforcement that producer and consumer agree on field names/types — a typo or a field rename produces malformed events the consumer either crashes on or silently drops, discovered only at runtime. `schemas/sales_transaction.avsc` is the single source of truth, registered with the Confluent Schema Registry (`schema-registry` service) and validated by both sides via `AvroSerializer`/`AvroDeserializer`. The `is_anomaly` field is deliberately given a `default: false` rather than being a bare required field — that's what makes it a backward-compatible schema addition (old data missing the field still deserializes cleanly against the new schema) instead of a breaking change, which is the actual point of having a registry rather than just "JSON but stricter." Tradeoff: one more service to run, and messages aren't human-readable off the wire without a schema-aware tool (`kafka-avro-console-consumer` instead of plain `kafka-console-consumer`). Protobuf would have been a reasonable alternative — Avro was chosen for tighter native integration with the Confluent stack already in use (`confluent-kafka[avro]`) and because the schema-evolution story (defaults on new fields) maps directly onto this pipeline's actual needs.

**Alerting fails open, not closed.** `dispatch_alerts()` catches and logs Slack/SMTP errors rather than letting them propagate — a downed webhook or an SMTP timeout must not crash the consumer's main loop and stop the actual pipeline (raw persistence, aggregation) over what's ultimately a best-effort notification. The cooldown state lives in plain process memory rather than Redis or Postgres, matching the same single-consumer-instance assumption as `WindowAggregator`'s window state (see "Horizontal scaling" below) — acceptable for this pipeline's scale, and called out as a real gap rather than left implicit.

**Window sizes (1-min and 5-min tumbling).** 1-minute windows give a dashboard tile that feels "live" without excessive write amplification to Postgres; 5-minute windows smooth noise for trend charts. Both are tumbling (non-overlapping) rather than sliding, which keeps the aggregation logic simple (`floor(timestamp / window_size)`) and idempotent — safe to upsert repeatedly if the consumer reprocesses a window.

**In-process Python windowing instead of Faust/Flink/Spark Streaming.** At the throughput this simulator produces (5–20 events/sec), a full stream-processing framework is overkill. The consumer buffers events per window key in memory and flushes completed windows to Postgres with `INSERT ... ON CONFLICT DO UPDATE`. This keeps the codebase small and dependency-light, at the cost of not being horizontally scalable — see below.

**Dedup by `transaction_id` at the consumer.** Kafka's at-least-once delivery means the consumer may see a message more than once after a rebalance. A `raw_sales` unique constraint on `transaction_id` plus `INSERT ... ON CONFLICT DO NOTHING` makes raw persistence idempotent; aggregate upserts are naturally idempotent because they recompute per window key.

## What I'd Do With More Time

- **Exactly-once semantics** via Kafka transactions (`enable.idempotence` + transactional producer, `isolation.level=read_committed` consumer) instead of relying on dedup-by-constraint.
- **Horizontal scaling** of the consumer: the current in-memory windowing assumes a single consumer instance per partition set holds all window state. A real deployment would partition `sales_transactions` by `region` or `store_id` and run one consumer replica per partition, or move to Faust/Flink for proper distributed window state.
- **Strimzi operator** for Kafka/Zookeeper/Schema Registry instead of hand-rolled Deployments — see `k8s/README.md`'s "What's Simplified" section for the full list of what a production Kubernetes deployment would add on top of what's here (Helm chart, real registry, NetworkPolicies, measured resource limits, autoscaling).
- **Partitioning `raw_sales` by day** (declarative partitioning) once data volume actually warrants it — schema is written to make this a straightforward migration (see comment in `db/init.sql`).
- **Shared alert cooldown state** (currently in-process memory in `consumer/alerting.py`) would need to move to Redis or a Postgres table before the consumer could run multiple replicas — otherwise each replica alerts independently with no shared cooldown.

## Repo Structure

```
real-time-sales-analytics/
├── docker-compose.yml
├── .env.example
├── .github/workflows/ci.yml
├── schemas/              # Avro schema (source of truth for the Schema Registry)
├── producer/             # Kafka event generator
├── consumer/             # Kafka consumer + windowed aggregation + alerting.py
├── db/                   # schema + migrations
├── powerbi/              # optional streaming-dataset push script
├── tests/                # pytest unit tests
├── scripts/              # smoke_test.py — verifies the live stack end to end
├── k8s/                  # Kubernetes manifests (alternative to docker-compose)
└── docs/                 # architecture + schema diagrams
```

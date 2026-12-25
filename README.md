# Real-Time Sales Analytics Pipeline

> Kafka streaming pipeline: Avro sales events become windowed KPIs and z-score anomaly alerts in PostgreSQL, read by Power BI.

[![CI](https://github.com/Paarth01/real-time-sales-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/Paarth01/real-time-sales-analytics/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-0ea5e9)
![Kafka](https://img.shields.io/badge/kafka-Confluent%207.6%20%2B%20Avro-0ea5e9)
![PostgreSQL](https://img.shields.io/badge/postgresql-16-0ea5e9)
![License](https://img.shields.io/badge/license-MIT-0ea5e9)

![Power BI dashboard reading the pipeline's PostgreSQL views](docs/dashboard.png)

<sub>Revenue in the screenshot is high on purpose. The default 3% anomaly injection raises the expected order value from about $521 to about $816 (derived from the distributions in `producer/generate_events.py`). Lower `ANOMALY_RATE` for realistic-looking numbers.</sub>

## Problem

Sales dashboards fed by nightly batch jobs surface a pricing error or an unusual bulk order hours after it happens. Streaming the events fixes the latency but brings its own failure modes. Producer and consumer can drift apart on the event format, a restarted consumer can see duplicates, and a single spike that lands in several windows can flood the on-call channel.

## Solution

A producer emits synthetic retail transactions as Avro, validated against a Confluent Schema Registry, to a Kafka topic. A Python consumer validates each event and stores it idempotently. It aggregates revenue per region × category into 1-minute and 5-minute tumbling windows, flags windows whose revenue is far from that series' recent history, and sends Slack and/or email alerts with a cooldown. Power BI reads the results from PostgreSQL views. All data is synthetic.

## Key features

- **Schema contract:** Avro + Schema Registry on both sides. `is_anomaly` was added with `default: false`, a backward-compatible schema change ([`schemas/sales_transaction.avsc`](schemas/sales_transaction.avsc)).
- **Windowed aggregation:** 1-min and 5-min tumbling windows keyed by `(window_start, region, category)`, flushed every 15 s with `INSERT … ON CONFLICT DO UPDATE` ([`consumer/consume_and_aggregate.py`](consumer/consume_and_aggregate.py)).
- **Anomaly flag:** rolling z-score over the last 20 windows of each series. A window is flagged at |z| ≥ 2.5 once 3 or more windows of history exist.
- **Idempotent raw writes:** `transaction_id` is a UUID primary key, and inserts use `ON CONFLICT DO NOTHING`.
- **Alerting:** Slack webhook and/or SMTP, both optional. A per-`(region, category)` cooldown (default 300 s) applies, and delivery failures are logged, not raised ([`consumer/alerting.py`](consumer/alerting.py)).
- **Event generator:** weighted regions, categories and payment methods across 25 stores. About 3% of events get a 4–10× price spike or a 20–100 unit bulk order ([`producer/generate_events.py`](producer/generate_events.py)).
- **Two ways to run:** Docker Compose with healthcheck-ordered startup, or Kubernetes manifests for a local k3d/minikube cluster ([`k8s/`](k8s/README.md)).
- **Tests + CI:** 37 unit tests and ruff run on every push and PR to `main`, followed by Docker builds of both images.

## Tech stack

| Layer | Tech |
|---|---|
| Streaming | Apache Kafka + Zookeeper, Confluent Schema Registry (Confluent Platform 7.6.1 images) |
| Producer / consumer | Python 3.11, `confluent-kafka[avro]` 2.5.3, `psycopg2`, `requests` |
| Storage | PostgreSQL 16 (tables, indexes, analytical views in [`db/init.sql`](db/init.sql)) |
| BI | Power BI Desktop (DirectQuery); optional REST push to a streaming dataset |
| Infra | Docker Compose, Kubernetes manifests (k3d / minikube) |
| Quality | pytest, ruff, GitHub Actions |

## Architecture

```mermaid
flowchart LR
    P["Producer<br/>generate_events.py"] -->|"Avro, key = transaction_id"| K[("Kafka topic<br/>sales_transactions")]
    P -.->|"registers schema"| SR[("Schema Registry")]
    SR -.->|"schema lookup"| C["Consumer<br/>consume_and_aggregate.py"]
    K --> C
    C -->|"batch insert every 15 s"| RS[("raw_sales")]
    C -->|"closed windows: upsert + z-score"| KPI[("sales_kpis_1min<br/>sales_kpis_5min")]
    C -->|"anomalous windows"| A["alerting.py<br/>Slack / SMTP + cooldown"]
    RS --> V[["Views: revenue_by_region_live,<br/>top_products_today, hourly_revenue_trend"]]
    V --> BI["Power BI<br/>DirectQuery"]
    KPI --> BI
    KPI -.->|"optional"| PUSH["push_to_powerbi.py"] -.-> ST["Power BI<br/>streaming dataset"]
```

The consumer polls Kafka continuously and buffers events in memory. Every 15 s it writes the buffered raw rows, then closes every window that has fully elapsed (`window_start ≤ floor(now) − size`). It scores each closed window against that series' history, upserts it, and passes anomalous rows to the alerter. The ER diagram and view definitions are in [`docs/schema.md`](docs/schema.md).

## Getting started

### Prerequisites
Docker with Docker Compose. Python 3.11 is only needed for the tests and the smoke test. Power BI Desktop is optional.

### Run the stack

```bash
git clone https://github.com/Paarth01/real-time-sales-analytics.git
cd real-time-sales-analytics
cp .env.example .env          # local-dev defaults only; .env is git-ignored
docker compose up --build
```

Healthchecks gate the startup. Kafka waits for Zookeeper, and the Schema Registry waits for Kafka. The producer waits for both, and the consumer also waits for Postgres, which applies `db/init.sql` on first boot. pgAdmin sits behind a Compose profile: `docker compose --profile debug up` serves it on <http://localhost:5050>.

### Configuration

All settings are environment variables (see [`.env.example`](.env.example)):

| Variable | Default | Meaning |
|---|---|---|
| `EVENTS_PER_SECOND` | `10` | Producer rate |
| `ANOMALY_RATE` | `0.03` | Share of events given a price spike or bulk quantity |
| `ALERT_COOLDOWN_SECONDS` | `300` | Minimum gap between alerts for the same region + category |
| `SLACK_WEBHOOK_URL` | empty | Enables Slack alerts when set |
| `ALERT_EMAIL_TO`, `ALERT_EMAIL_FROM`, `SMTP_HOST`, … | empty | Enable email alerts when all three named ones are set |
| `POSTGRES_*`, `KAFKA_*`, `SCHEMA_REGISTRY_URL` | Compose service names | Connection settings |

## Usage

**Check that data is flowing:**

```bash
docker exec -it sales-postgres psql -U sales -d sales_analytics \
  -c "SELECT * FROM sales_kpis_1min ORDER BY window_start DESC LIMIT 5;"

pip install -r requirements-dev.txt          # in a virtualenv
python scripts/smoke_test.py --timeout 30    # tables exist, raw_sales growing, recent KPI windows valid
```

**Power BI (DirectQuery):** Get Data → PostgreSQL. Use server `localhost:5432`, database `sales_analytics` and the credentials from `.env`. Load `revenue_by_region_live`, `top_products_today`, `hourly_revenue_trend` and `sales_kpis_1min`. The local Postgres runs without SSL, so accept Power BI's unencrypted-connection prompt.

**Optional push path:** [`powerbi/push_to_powerbi.py`](powerbi/push_to_powerbi.py) polls `sales_kpis_1min` and pushes new rows to a Power BI streaming dataset. It needs `POWERBI_PUSH_URL` or an Azure AD app registration; setup steps are in the script header.

**Kubernetes:** [`k8s/README.md`](k8s/README.md) covers building and loading the images, applying the manifests, port-forwarding Postgres and running the same smoke test.

## Testing

```bash
pip install -r requirements-dev.txt
ruff check producer consumer powerbi tests scripts
pytest tests -v          # 37 tests
```

| Test file | Tests | What it covers |
|---|---|---|
| `tests/test_producer.py` | 10 | Event shape, value ranges, anomaly rate, schema validity, Avro round-trip of generated events with `fastavro` |
| `tests/test_consumer.py` | 14 | Validation and rejection rules, window flooring, per-key aggregation, open windows not flushed, z-score flagging |
| `tests/test_alerting.py` | 13 | Channel configuration, per-key cooldown, Slack dispatch (mocked HTTP), fail-open on Slack errors |

> [!NOTE]
> The unit tests don't start Kafka or PostgreSQL. `scripts/smoke_test.py` checks the running stack end to end, but it is run by hand and isn't part of CI.

## Project structure

```
producer/generate_events.py        Synthetic events → Avro → Kafka
consumer/consume_and_aggregate.py  Validation, tumbling windows, z-score, Postgres writes
consumer/alerting.py               Slack / SMTP alerts with cooldown
schemas/sales_transaction.avsc     Avro schema (registry source of truth)
db/init.sql                        Tables, indexes, analytical views
powerbi/push_to_powerbi.py         Optional streaming-dataset push
scripts/smoke_test.py              End-to-end check against the running stack
k8s/                               Manifests + build-and-load script for k3d/minikube
docs/                              Architecture, schema/ER diagram, dashboard screenshot
tests/                             37 unit tests
.github/workflows/ci.yml           Lint + tests, then Docker image builds
```

## Technical implementation

**Window flushing.** `floor_to_window` floors a UTC timestamp to the window size since the epoch. `pop_completed_windows` closes only windows that end at or before the start of the current window, so an in-progress window is never written half-full ([`consume_and_aggregate.py`](consumer/consume_and_aggregate.py)).

**Z-score before append.** Each closed window is scored against the mean and population standard deviation of the previous (up to 20) windows for the same region and category. Only after scoring is it appended to the history, so a spike can't dilute its own baseline.

**Alert de-duplication.** The cooldown key is `(region, category)` and leaves out the table name. When a spike shows up in both the 1-minute and 5-minute tables moments apart, only one alert goes out. A window is marked as alerted only if at least one channel actually delivered.

## Design decisions & trade-offs

| Decision | Why | Trade-off |
|---|---|---|
| Kafka instead of Redis Streams / RabbitMQ | Partitioned log and consumer groups let raw persistence and aggregation be split into separate consumers later | Heavier to run locally (Zookeeper, broker, registry) |
| Avro + Schema Registry instead of JSON | Type and field contract enforced at produce and consume time; schema evolution is checked | One more service; messages aren't human-readable without schema-aware tools |
| In-process windowing instead of Flink/Faust/Spark | At 10 events/s a dict of window state is enough; the code stays small | Window state lives in one process, so the consumer can't scale out as written |
| Tumbling instead of sliding windows | One key per event per window size; simple flooring math | Coarser than sliding windows for spike detection |
| Separate 1-min and 5-min tables | Grain is unambiguous, so a Power BI measure can't double-count across sizes | Some duplicated DDL |
| Fail-open alerting | A Slack or SMTP outage must not stop persistence and aggregation | Alerts can be lost; there's no retry queue |
| No SSL on the local Postgres | Power BI Desktop rejected the self-signed certificate, so SSL traded one connection error for another | Local development only |

## Limitations & future work

Known gaps, listed so a reviewer doesn't have to find them:

- **Delivery semantics:** the consumer uses `enable.auto.commit: True`. Offsets are committed on a timer, independently of the 15-second Postgres flush. A crash after an auto-commit but before the flush loses the buffered events, so buffered data is at-most-once, not at-least-once. Manual commits after `conn.commit()` protect the raw batch, but not windows that are still open in memory: after a crash those events are not replayed, so their KPI contributions are lost. A full fix needs durable window state, or rebuilding open windows from `raw_sales` on startup.
- **Late events overwrite flushed windows:** if an event arrives for a window that was already flushed, the window is re-created with only that event. The upsert (`revenue = EXCLUDED.revenue`) then *replaces* the stored total. For example, a window holding 200.00 / 2 orders becomes 5.00 / 1 order. The same happens across a restart: on exit the consumer force-flushes partial windows, and after restart the next event for that window replaces the stored total. An allowed-lateness grace period only helps while the process runs; restarts need additive upserts keyed on event IDs (or recomputing the window from `raw_sales`).
- **Processing-time windows:** windows close by the consumer's wall clock, not an event-time watermark. A backlog (for example after a restart) is therefore cut into several partial flushes.
- **Single consumer:** window state and alert cooldowns live in process memory. Running several replicas needs partitioning by `region` or `store_id` and shared cooldown state (Redis or a Postgres table).
- **Kubernetes:** manifests only, each service a single replica with `imagePullPolicy: Never`. They aren't schema-validated (e.g. `kubeconform`) or exercised in CI.
- **Host access to Kafka:** `PLAINTEXT_HOST://localhost:29092` is advertised, but `docker-compose.yml` only publishes port 9092. Running the producer or consumer from the host against the Compose broker needs a `29092:29092` port mapping.
- **Dashboard reproducibility:** the Power BI `.pbix` file isn't committed; only the connection steps and the screenshot are.
- **Next:** manual offset commits plus a Compose-based integration job in CI; Kafka transactions for exactly-once; daily partitioning of `raw_sales` once volume warrants it ([`db/init.sql`](db/init.sql) notes the migration path).

## License

MIT — see [LICENSE](LICENSE).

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
- **Windowed aggregation:** 1-min and 5-min tumbling windows keyed by `(window_start, region, category)`. Every 15 s each window touched by new events is recomputed from `raw_sales` with `INSERT … SELECT … ON CONFLICT DO UPDATE` ([`consumer/consume_and_aggregate.py`](consumer/consume_and_aggregate.py)).
- **Anomaly flag:** rolling z-score over the previous 20 windows of each series, read from the table. A window is flagged at |z| ≥ 2.5 once 3 or more windows of history exist.
- **At-least-once, idempotent:** `transaction_id` is a UUID primary key, and inserts use `ON CONFLICT DO NOTHING`. Kafka offsets are committed by hand, only after the Postgres transaction that stores a batch, so a crash replays the batch, and the replay changes nothing already stored. An event Postgres would reject fails validation instead, and a batch Postgres still rejects is retried item by item, so one bad value can't stall the consumer.
- **Alerting:** Slack webhook and/or SMTP, both optional. A per-`(region, category)` cooldown (default 300 s) applies, and delivery failures are logged, not raised ([`consumer/alerting.py`](consumer/alerting.py)).
- **Event generator:** weighted regions, categories and payment methods across 25 stores. About 3% of events get a 4–10× price spike or a 20–100 unit bulk order ([`producer/generate_events.py`](producer/generate_events.py)).
- **Two ways to run:** Docker Compose with healthcheck-ordered startup, or Kubernetes manifests for a local k3d/minikube cluster ([`k8s/`](k8s/README.md)).
- **Tests + CI:** 93 tests (72 unit tests, plus 21 that run against a real PostgreSQL service in CI) and ruff run on every push and PR to `main`, followed by Docker builds of both images.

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
    RS -->|"touched windows recomputed;<br/>ended ones scored"| KPI[("sales_kpis_1min<br/>sales_kpis_5min")]
    C -->|"anomalous windows"| A["alerting.py<br/>Slack / SMTP + cooldown"]
    RS --> V[["Views: revenue_by_region_live,<br/>top_products_today, hourly_revenue_trend"]]
    V --> BI["Power BI<br/>DirectQuery"]
    KPI --> BI
    KPI -.->|"optional"| PUSH["push_to_powerbi.py"] -.-> ST["Power BI<br/>streaming dataset"]
```

The consumer polls Kafka continuously and buffers events in memory. Every 15 s, in one Postgres transaction, it:
- inserts the buffered raw rows (duplicates are skipped);
- recomputes every window those events fall into from `raw_sales`;
- scores each window that has fully elapsed (`window_start + size ≤ now`) against that series' previous windows.

Only after that transaction commits does it commit its Kafka offsets and pass anomalous windows to the alerter. The current, still-open window is stored too, and its totals grow every 15 s. The ER diagram and view definitions are in [`docs/schema.md`](docs/schema.md).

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

From the host, Kafka is on `localhost:29092`, Schema Registry on `localhost:8081` and Postgres on `localhost:5432`. `localhost:29092` is the producer's and consumer's default when `KAFKA_BOOTSTRAP_SERVERS` is unset, so either can run outside Compose against the Compose services.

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

**Optional push path:** [`powerbi/push_to_powerbi.py`](powerbi/push_to_powerbi.py) pushes `sales_kpis_1min` rows to a Power BI streaming dataset. It sends each window once the consumer has scored it (`scored_at`), and again if a late event changes it (a correction). It records what it sent in `pushed_at`, so `--once` runs from cron and restarts don't resend rows, and late windows are still found. Only one pusher runs at a time (a Postgres advisory lock), and it holds no transaction between polls. In continuous mode a failed push is retried on the next poll; `--once` exits with the error so cron reports it. Delivery is at-least-once. It needs `POWERBI_PUSH_URL` or an Azure AD app registration; setup steps are in the script header.

**Kubernetes:** [`k8s/README.md`](k8s/README.md) covers building and loading the images, applying the manifests, port-forwarding Postgres and running the same smoke test.

## Testing

```bash
pip install -r requirements-dev.txt
ruff check producer consumer powerbi tests scripts
pytest tests -v          # 72 tests; 93 with TEST_DATABASE_URL set (see below)
```

| Test file | Tests | What it covers |
|---|---|---|
| `tests/test_producer.py` | 10 | Event shape, value ranges, anomaly rate, schema validity, Avro round-trip of generated events with `fastavro` |
| `tests/test_consumer.py` | 49 | Validation, including every value PostgreSQL would reject; window flooring; which windows get recomputed and scored; z-score flagging and clamping; no auto-commit; offsets committed only after the Postgres commit; the poll loop: a stop signal keeps the message in hand, undecodable messages are skipped, a Schema Registry outage stops without committing; periodic flushes; signal handlers restored; a second stop signal exits without committing; the migration file matches what the consumer runs; IDs and timestamps are stored canonically (UTC) |
| `tests/test_postgres.py` | 21 | Against real PostgreSQL: a late event adds to a flushed window; a replayed batch changes nothing; an open window survives a restart; offsets are committed only once the rows are visible to another connection; series, quantities and window boundaries stay apart; a window Postgres rejects is skipped (and not scored on its old total) while the rest of the batch is stored; z-scores are clamped; scoring history and windows left open at shutdown are scored across restarts; the largest valid values are stored; the startup migration; a replayed batch creates no new version, alert or push; startup takes no table lock and an upgrade re-scores nothing; `push_to_powerbi.py` pushes only scored windows, each version once, including late windows and corrections, runs one at a time, retries a failed push and holds no transaction between polls |
| `tests/test_alerting.py` | 13 | Channel configuration, per-key cooldown, Slack dispatch (mocked HTTP), fail-open on Slack errors |

> [!NOTE]
> `tests/test_postgres.py` needs a PostgreSQL to create throwaway schemas in, for example `TEST_DATABASE_URL=postgresql://sales:sales_dev_password@localhost:5432/sales_analytics` with the Compose stack running. CI provides one; without it those tests are skipped. No test starts Kafka. `scripts/smoke_test.py` checks the running stack end to end, but it is run by hand and isn't part of CI.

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
tests/                             Unit tests, plus PostgreSQL tests (test_postgres.py)
.github/workflows/ci.yml           Lint + tests, then Docker image builds
```

## Technical implementation

**Windows recomputed from `raw_sales`.** `floor_to_window` floors a UTC timestamp to the window size since the epoch. `WindowTracker` only remembers which windows new events fell into. Each flush recomputes those windows from the deduplicated raw rows with `INSERT … SELECT … CROSS JOIN LATERAL (SELECT SUM(revenue), COUNT(*) …) … ON CONFLICT DO UPDATE`, which is one index range scan on `raw_sales.ts` per window, so its cost doesn't grow with the table. A stored total is therefore always the full total of its raw rows: a late event adds to its window instead of replacing it, and a replayed batch changes nothing ([`consume_and_aggregate.py`](consumer/consume_and_aggregate.py)).

**Offsets after the transaction.** `enable.auto.commit` is off. The raw insert, the window recompute and the scoring run in one Postgres transaction, and `consumer.commit()` runs only after it commits. A crash at any point replays at most the batch since the last commit (at-least-once), and the replay is idempotent: a window whose totals and score don't change keeps its `scored_at`, so it isn't alerted on or pushed again. Window state no longer lives only in memory, so an open window survives a restart.

**Never stuck on one message.** Committing only after the write means a value Postgres refuses would fail the same batch on every restart. So `validate_event` rejects whatever the columns can't hold: non-UUID IDs, NUL characters, text over 200 characters, timestamps outside 1970–9998, and non-finite or out-of-range numbers (checked after rounding the price to cents, as Postgres does). If Postgres still rejects a batch, it is retried with one savepoint per event, window and score, and only the rejected items are skipped and logged. A window whose total doesn't fit its column is removed rather than left with a stale total. Undecodable messages are skipped, but a Schema Registry that is down, slow, rate-limited, refusing credentials or returning 5xx stops the consumer without committing, so those messages are replayed rather than lost. SIGINT and SIGTERM only set a stop flag: the loop finishes the message in hand, flushes, and commits. A second signal (for example when a Schema Registry request hangs) exits at once without committing, so the batch is replayed.

**Z-score against earlier windows.** A window is scored once it has fully elapsed, against the mean and population standard deviation of the previous (up to 20) windows of the same region and category in the table. A spike can't dilute its own baseline, and the history survives restarts. A late event re-scores its window with the corrected total.

**Alert de-duplication.** The cooldown key is `(region, category)` and leaves out the table name. When a spike shows up in both the 1-minute and 5-minute tables moments apart, only one alert goes out. A window is marked as alerted only if at least one channel actually delivered.

## Design decisions & trade-offs

| Decision | Why | Trade-off |
|---|---|---|
| Kafka instead of Redis Streams / RabbitMQ | Partitioned log and consumer groups let raw persistence and aggregation be split into separate consumers later | Heavier to run locally (Zookeeper, broker, registry) |
| Avro + Schema Registry instead of JSON | Type and field contract enforced at produce and consume time; schema evolution is checked | One more service; messages aren't human-readable without schema-aware tools |
| In-process windowing instead of Flink/Faust/Spark | At 10 events/s, recomputing the touched windows in Postgres every 15 s is enough; the code stays small | One consumer writes the windows; scaling out needs the partitioning described below |
| Tumbling instead of sliding windows | One key per event per window size; simple flooring math | Coarser than sliding windows for spike detection |
| Separate 1-min and 5-min tables | Grain is unambiguous, so a Power BI measure can't double-count across sizes | Some duplicated DDL |
| Fail-open alerting | A Slack or SMTP outage must not stop persistence and aggregation | Alerts can be lost; there's no retry queue |
| No SSL on the local Postgres | Power BI Desktop rejected the self-signed certificate, so SSL traded one connection error for another | Local development only |

## Limitations & future work

Known gaps, listed so a reviewer doesn't have to find them:

- **Processing-time windows:** a window is scored once the consumer's wall clock passes its end, not by an event-time watermark. While a backlog is replayed (for example after a restart), an old window can be scored on part of its events and re-scored as the rest arrive, so an alert can fire on a partial total. Stored totals are always exact.
- **Scoring after a restart:** which windows still wait to be scored is kept in memory. On startup the consumer scores ended windows from the last day that were never scored (`scored_at` is NULL), for example because they were still open when it stopped. Windows older than that stay unscored.
- **Open windows are visible:** the current window is stored with its running totals, so a Power BI measure over `sales_kpis_*` that should only see complete windows needs `window_start + interval '1 minute' <= now()` (or `'5 minutes'`). `push_to_powerbi.py` pushes only scored windows.
- **Single consumer:** alert cooldowns live in process memory, and two consumers recomputing the same window at once could overwrite each other's total. Running several replicas needs partitioning by `region`, so that each window has exactly one writer, plus shared cooldown state (Redis or a Postgres table).
- **Kubernetes:** manifests only, each service a single replica with `imagePullPolicy: Never`. They aren't schema-validated (e.g. `kubeconform`) or exercised in CI.
- **Dashboard reproducibility:** the Power BI `.pbix` file isn't committed; only the connection steps and the screenshot are.
- **Next:** a Compose-based end-to-end job in CI (with Kafka); daily partitioning of `raw_sales` once volume warrants it ([`db/init.sql`](db/init.sql) notes the migration path).

## License

MIT — see [LICENSE](LICENSE).

# FluxPipe

A Java 21 integration service that keeps a ClickHouse view of eligible orders up to date from a PostgreSQL snapshot and subsequent row changes. One preconfigured pipeline demonstrates the delivery protocol, quality rules and operational controls behind an Airbyte-style integration.

## Run locally

Use Docker Engine with Compose v2 or later, Python 3.10+ for the checks and curl for API examples. Allow several GB for images and about 6 GB of free RAM. Maven and the JDK run inside Docker.

```sh
cd ~/dev/fluxpipe
docker compose build api
docker compose up -d
docker compose ps -a
python3 scripts/check.py demo
```

The API build tests and packages the shared API/worker image. The broker-init and register jobs should exit with code 0. Allow about a minute for the initial snapshot, group assignment and metric scrapes. Run the demo on this local stack with default rules. It creates a test order, pauses consumption, publishes a duplicate, takes ClickHouse offline and restarts workers. Avoid concurrent benchmarks or manual changes during the drill.

| Local endpoint | Purpose |
|---|---|
| [Pipeline](http://127.0.0.1:18080/pipelines/orders) | Desired state, rule settings and durable counts |
| [Quarantine](http://127.0.0.1:18080/pipelines/orders/quarantine) | Latest 50 failures, paginate with ?before=VERSION |
| [Health](http://127.0.0.1:18080/actuator/health) | Spring health |
| [Grafana](http://127.0.0.1:13000/d/fluxpipe) | Sign in as admin with password fluxpipe |
| [Prometheus](http://127.0.0.1:19090/targets) | API and worker scrape targets |

All published ports bind to loopback. The example credentials are public development defaults. Keep this stack isolated and use synthetic data.

## Follow an order

```text
PostgreSQL orders → Debezium (pgoutput) → Kafka shop.public.orders
                                             │ 3 keyed partitions
                                   orders-v1 worker group × 2
                                             │
 REST API ↔ PostgreSQL rules + ledger ←──────┤
              + quarantine                   └→ ClickHouse order_versions
                                                     ↓ FINAL
 Prometheus ← API and workers                     orders_current
      ↓
 Grafana
```

1. Debezium snapshots orders once, records its position in Kafka and follows the PostgreSQL WAL. The publication excludes control tables. Order 1 is accepted, 2 is pending and filtered, 3 has an empty customer and is quarantined.
2. Each worker reads a batch of up to 500 events with one rule snapshot. It trims names, optionally uppercases them, checks customer, integer cents and status format, then filters statuses. Amounts stay in integer cents. An invalid or filtered update must also remove an older eligible version. A malformed envelope without a trustworthy key goes only to quarantine.
3. A bulk PostgreSQL insert reserves a stable version and the first mapping decision. A unique key combines operation, primary key and source LSN, or the initial snapshot identity. Malformed records use partition and offset. Concurrent retries reuse the stored row. One source, immutable IDs, stable key partitioning and a single initial snapshot are assumed.
4. One synchronous JSONEachRow insert sends pending versions to ClickHouse. PostgreSQL marks success and clears the staged row before Spring commits Kafka offsets. Transient failures retry the batch every two seconds. With one batch in flight per worker, a slow sink applies backpressure and backlog stays in Kafka. The fetch limits are soft for an oversized Kafka batch. Enforce source and broker message limits too.
5. A crash after ClickHouse accepts data can cause another physical insert. ReplacingMergeTree and the FINAL view collapse identical versions and select the latest version per order before hiding removals. Query orders_current for logical results. Transport is at least once. There is no distributed transaction or cross-order atomicity.

## Interview walkthrough

```sh
api=http://127.0.0.1:18080/pipelines/orders
curl -fsS "$api"
curl -fsS "$api/quarantine"
curl -fsS -X PUT "$api/running" -H 'Content-Type: application/json' -d false
curl -fsS -X PUT "$api/rules" -H 'Content-Type: application/json' \
  -d '{"uppercase":true,"minCents":100,"statuses":["PAID","SHIPPED"]}'
docker compose exec -T postgres psql -U postgres flux -c \
  "INSERT INTO orders VALUES (42,'Ada',1750,'PAID') ON CONFLICT (id) DO UPDATE SET amount_cents=1750"
curl -fsS -X PUT "$api/running" -H 'Content-Type: application/json' -d true
# Allow the next poll to finish
docker compose exec -T clickhouse clickhouse-client --password local \
  -q 'SELECT * FROM orders_current WHERE id=42'
curl -fsS -X PUT "$api/rules" -H 'Content-Type: application/json' \
  -d '{"uppercase":false,"minCents":1,"statuses":["PAID","SHIPPED"]}'
```

Controls converge on a one-second poll. In-flight work can finish during pause. Changes apply to new decisions. Correct quarantined orders at the source for a new event. Quarantine history remains available. The API manages this fixed orders pipeline only.

## Tests and performance

```sh
docker compose build --no-cache api   # run Maven tests in the build
python3 scripts/check.py demo
python3 scripts/check.py bench --rows 10000 --workers 1 2
python3 scripts/check.py monitor
```

The benchmark adds 500 warm-up orders per configuration, then inserts a unique range in one PostgreSQL transaction. It measures from source transaction start to ledger completion after sink acknowledgement on the same database clock. Rates include the source insert. The p50 and p95 represent burst completion latency. Each run restarts workers, requires a new marker to arrive and compares the entire range for missing keys, duplicate keys and incorrect amounts/statuses in the logical view. The script leaves the final worker count and synthetic rows in place. Use 1–100000 rows and 1–3 workers. Repeat in both orders before drawing scaling conclusions.

### Observed local run · 21 December 2026

One pass on a single host, three partitions, 512 MiB per worker, all services sharing the machine. The order of runs was one worker followed by two. The two-worker group split the partitions 2+1.

| Workers | Measured rows | Elapsed | Rows/s | p50 | p95 | Missing / duplicates / wrong values after restart |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 10,000 | 1,665.0 ms | 6,006 | 874.6 ms | 1,630.6 ms | 0 / 0 / 0 |
| 2 | 10,000 | 1,150.7 ms | 8,690 | 775.1 ms | 1,112.0 ms | 0 / 0 / 0 |

These short runs include JVM warm-up effects, shared disk contention and connector buffering. They establish a repeatable comparison, with no sustained capacity or production SLA implied. The separate outage drill restarts consumers while an actual write is pending.

### Reading the dashboard

Grafana shows recent rates by outcome, Kafka timestamp to delivered p95, invalid counts, batch failures, worker activity, connector/task state, ClickHouse ping and total end offset minus committed offsets. Lag of −1 means the probe failed. Counters reset on worker restart. Rates need multiple scrapes and latency can be empty when idle. The monitor command checks actual dashboard queries through Grafana. Use API counts for durable totals.

## Recovery and cleanup

```sh
docker compose logs --tail=80 worker connect register
docker compose exec -T connect curl -s localhost:8083/connectors/orders/status
docker compose down       # retain named volumes
docker compose up -d      # reuse built image and persisted state
```

Only for a disposable reset, `docker compose down -v` deletes this project's named volumes including source data, offsets, analytics and dashboards' local state. Initialization SQL runs on empty volumes. For deployment requirements, failure modes and sizing see [operations](ops/README.md).

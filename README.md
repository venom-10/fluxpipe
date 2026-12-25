# FluxPipe

FluxPipe keeps a ClickHouse view of paid and shipped orders in sync with PostgreSQL. It takes an initial snapshot, then follows inserts, updates and deletes through Debezium and Kafka. The workers and HTTP API are written in Java 21 with Spring Boot.

Suppose an order for $19.99 shows up in a sales report. Someone later changes the amount to −$1. If the worker simply skips that update, the report still counts $19.99. FluxPipe removes the order from the report, saves the bad update for inspection and puts the order back when the source data is corrected.

## Run it locally

From the repository root, run the following with Docker Compose v2 or later. The image build runs the Maven tests and packages the same application for the API and workers. You don't need a local JDK.

```sh
docker compose build api
docker compose up -d
docker compose ps -a
```

Allow about a minute for the first snapshot. The two setup jobs, `broker-init` and `register`, should exit with code 0.

[The seed data](init.sql) contains three orders. Sam's order is paid, Jo's is pending and the third has no customer name. On a fresh database, this query should return only Sam.

```sh
docker compose exec -T clickhouse clickhouse-client --password local \
  -q 'SELECT id, customer, amount_cents, status FROM orders_current ORDER BY id'
```

```text
1    Sam    1999    PAID
```

Open the [pipeline status](http://127.0.0.1:18080/pipelines/orders) to see how many orders passed each check. The [quarantine](http://127.0.0.1:18080/pipelines/orders/quarantine) shows why the third order failed. Jo's order is valid, so it stays out of quarantine.

## Try a failure

With the default rules in place, open [Grafana](http://127.0.0.1:13000/d/fluxpipe) and sign in with `admin` / `fluxpipe`. Then run the demo with Python 3.10 or newer. It **stops the local ClickHouse container and restarts the workers**, so run it separately from the benchmark.

```sh
python3 scripts/check.py demo
```

Watch Kafka lag while consumption is paused. The script resumes the pipeline, checks a name transformation, sends an invalid update and replays it. Then it takes ClickHouse offline, submits a correction and restarts the workers with that write still pending. After recovery, it checks that the order appears exactly once and that filtering and deletion both remove it.

If a graph is empty, check the [Prometheus targets](http://127.0.0.1:19090/targets). Rates need several samples, and latency has no value when there are no deliveries. Run `python3 scripts/check.py monitor` to check the dashboard queries through Grafana.

## How writes survive a restart

```mermaid
flowchart LR
    PG[(PostgreSQL orders)] -->|snapshot and WAL| D[Debezium]
    D --> K[Kafka]
    K --> W[Java workers]
    W --> V[(ClickHouse order_versions)]
    V --> C[orders_current]
    W <--> L[(PostgreSQL rules and deliveries)]
    API[Spring Boot API] <--> L
```

The [connector](connector.json) captures only `public.orders`. Kafka keeps changes for the same order on one partition. Two workers share three partitions by default. Each worker processes one batch of up to 500 events at a time.

The tricky case is a crash **after ClickHouse accepts a write but before Kafka records the worker's progress**. Here's how [Worker.deliver()](src/main/java/io/fluxpipe/Worker.java) handles it.

1. Save the rule decision and a version number in PostgreSQL before writing to ClickHouse. A replay reuses that decision, even if someone has changed the rules.
2. Send pending rows to ClickHouse in one request. Mark them delivered in PostgreSQL after acknowledgement. Spring commits the Kafka offsets when the listener returns successfully.
3. On retry, skip completed deliveries. A pending write may reach ClickHouse twice with the same version. The [orders_current view](sink.sql) uses `FINAL` to select the latest version per order before excluding removals.

Delivery is **at least once**. Query `orders_current` for reports. The underlying `order_versions` table can contain duplicates until ClickHouse merges them. The cost of keeping decisions stable across retries is an extra PostgreSQL insert and update per event, issued in batches.

## Pipeline API

The [controller](src/main/java/io/fluxpipe/PipelineApi.java) manages one preconfigured orders pipeline. All paths below are relative to `http://127.0.0.1:18080/pipelines/orders`.

| Request | Purpose |
|---|---|
| `GET` on the base URL | Read rules, requested running state and durable delivery counts |
| `PUT /running` | Send the JSON boolean `false` to pause or `true` to resume |
| `PUT /rules` | Replace the mapping, minimum amount in cents and allowed statuses |
| `GET /quarantine` | Read the latest 50 failures. Pass `?before=VERSION` for older entries |

For example, to uppercase customer names and require at least one dollar, send the complete rule set.

```sh
curl -fsS -X PUT http://127.0.0.1:18080/pipelines/orders/rules \
  -H 'Content-Type: application/json' \
  -d '{"uppercase":true,"minCents":100,"statuses":["PAID","SHIPPED"]}'
```

Workers check the running state about once a second. A batch already in progress can finish. New rules apply to future decisions only. To restore the defaults, repeat the request with `uppercase` set to `false` and `minCents` set to `1`.

## Local benchmark

```sh
python3 scripts/check.py bench --rows 10000 --workers 1 2
```

One run on a single machine with three Kafka partitions and a 512 MiB memory limit per worker gave these results.

| Workers | Orders | Orders/s | Median completion | p95 completion |
|---:|---:|---:|---:|---:|
| 1 | 10,000 | 6,006 | 875 ms | 1,631 ms |
| 2 | 10,000 | 8,690 | 775 ms | 1,112 ms |

The [benchmark](scripts/check.py) warms up each configuration with 500 orders, then inserts the measured orders in a single transaction. Each completion time starts at the beginning of that transaction and ends when PostgreSQL records delivery after ClickHouse acknowledges the write. Grafana starts its latency clock later, at the Kafka timestamp.

After each worker restart, the script waited for a new order and checked the measured range. Both runs had zero missing IDs, duplicate IDs or incorrect amounts and statuses in the view. These were short bursts on shared hardware. Sustained throughput and multi-host failover remain untested.

## Troubleshooting and cleanup

If changes stop arriving, check that both the connector and its task are running.

```sh
docker compose exec -T connect curl -s localhost:8083/connectors/orders/status
docker compose logs --tail=80 worker connect register
```

Use `docker compose down` to stop the stack and keep the data. **`docker compose down -v` deletes the project's volumes**, including orders, Kafka offsets and benchmark data.

The local stack uses development passwords and an unauthenticated API bound to loopback. Keep it isolated. See the [operations guide](ops/README.md) for deployment considerations.

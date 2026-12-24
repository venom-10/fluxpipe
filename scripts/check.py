"""Local black-box tests. Run from the project root with Python 3.10+."""
import argparse
import base64
import json
import subprocess
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API = "http://127.0.0.1:18080/pipelines/orders"
GRAFANA = "http://127.0.0.1:13000"


def compose(*args, data=None):
    return subprocess.run(["docker", "compose", *args], input=data, text=True,
                          stdout=subprocess.PIPE, check=True, timeout=150).stdout.strip()


def pg(sql):
    return compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "flux",
                   "-XqAt", "-v", "ON_ERROR_STOP=1", data=sql)


def ch(sql):
    return compose("exec", "-T", "clickhouse", "clickhouse-client", "--password", "local",
                   "--query", sql)


def request(url, value=None):
    headers = {"Content-Type": "application/json"}
    if url.startswith(GRAFANA):
        headers["Authorization"] = "Basic " + base64.b64encode(b"admin:fluxpipe").decode()
    body = None if value is None else json.dumps(value).encode()
    with urlopen(Request(url, body, headers, method="GET" if body is None else "PUT"),
                 timeout=6) as response:
        return json.load(response)


def wait(label, test, seconds=120):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            last = test()
            if last:
                return last
        except (OSError, subprocess.CalledProcessError) as error:
            last = error
        time.sleep(.5)
    raise RuntimeError(f"Timeout waiting for {label}, last result {last}")


def query(expr, proxy=False):
    host = GRAFANA + "/api/datasources/proxy/uid/fluxprom" if proxy else "http://127.0.0.1:19090"
    return request(host + "/api/v1/query?" + urlencode({"query": expr}))["data"]["result"]


def scalar(expr):
    result = query(expr)
    return float(result[0]["value"][1]) if result else None


def monitoring():
    dashboard = request(GRAFANA + "/api/dashboards/uid/fluxpipe")["dashboard"]
    for panel in dashboard["panels"]:
        expr = panel["targets"][0]["expr"]
        values = wait(panel["title"], lambda: query(expr, True), 30)
        assert values, panel["title"]
        print(panel["title"], [v["value"][1] for v in values])
    assert scalar("max(fluxpipe_connector)") == scalar("max(fluxpipe_sink)") == 1
    assert scalar("max(fluxpipe_lag)") == 0


def demo():
    state = request(API)
    assert state["running"] and "PAID" in state["rules"]["statuses"]
    assert state["rules"]["minCents"] <= 500 and "PENDING" not in state["rules"]["statuses"]
    wait("snapshot", lambda: ch("SELECT groupArray(id) FROM orders_current WHERE id IN (1,2,3)") == "[1]"
         and pg("select count(*) from deliveries where event_id like 'r:%' and delivered") != "0")
    key = time.time_ns() // 1000
    count = f"SELECT count() FROM orders_current WHERE id={key}"
    try:
        request(API + "/running", False)
        wait("pause", lambda: scalar("sum(fluxpipe_running)") == 0)
        pg(f"insert into orders values ({key},'Example',500,'PAID')")
        wait("visible lag", lambda: (scalar("max(fluxpipe_lag)") or 0) > 0)
        assert ch(count) == "0"
        request(API + "/rules", dict(state["rules"], uppercase=True))
        request(API + "/running", True)
        wait("resume and mapping", lambda: ch(count+" AND customer='EXAMPLE'") == "1")
    finally:
        request(API + "/running", True)
        request(API + "/rules", state["rules"])
    pg(f"update orders set amount_cents=-1 where id={key}")
    wait("quarantine", lambda: any(row["order_id"] == key and row["reason"] == "amount"
                                   for row in request(API + "/quarantine")) and ch(count) == "0")
    # Replay the exact Debezium envelope under another Kafka offset.
    raw = pg(f"select payload from deliveries where order_id={key} and outcome='invalid'")
    duplicates = 'sum(fluxpipe_events_total{outcome="duplicate"})'
    baseline = scalar(duplicates) or 0
    compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", "kafka:9092", "--topic", "shop.public.orders", data=raw+"\n")
    wait("duplicate", lambda: (scalar(duplicates) or 0) > baseline)
    assert pg(f"select count(*) from deliveries where order_id={key}") == "2"
    print("Snapshot, pause, resume, invalidation and duplicate checks passed", flush=True)
    try:
        failures = scalar("sum(fluxpipe_failures_total)") or 0
        compose("stop", "clickhouse")
        pg(f"update orders set amount_cents=900 where id={key}")
        wait("pending delivery", lambda: pg(f"select count(*) from deliveries where order_id={key} and not delivered") == "1")
        wait("sink down", lambda: scalar("max(fluxpipe_sink)") == 0)
        wait("retry", lambda: (scalar("sum(fluxpipe_failures_total)") or 0) > failures)
        compose("restart", "worker")
    finally:
        compose("up", "-d", "--no-deps", "--wait", "clickhouse")
    wait("restart recovery", lambda: ch(count+" AND amount_cents=900") == "1")
    pg(f"update orders set status='PENDING' where id={key}")
    wait("filter", lambda: ch(count) == "0")
    pg(f"update orders set status='PAID' where id={key}")
    wait("reentry", lambda: ch(count) == "1")
    pg(f"delete from orders where id={key}")
    wait("delete", lambda: ch(count) == "0")
    wait("healthy", lambda: scalar("max(fluxpipe_lag)") == 0 and scalar("max(fluxpipe_sink)") == 1)
    print("Sink outage, restart, correction, filter, delete passed")
    monitoring()


def benchmark(n, workers):
    compose("up", "-d", "--no-deps", "--scale", f"worker={workers}", "worker")
    wait("worker count", lambda: scalar("sum(fluxpipe_running)") == workers)
    time.sleep(8)
    base = time.time_ns() // 1000
    pg(f"""insert into orders select {base}+i,'Bench',1000+i,'PAID'
           from generate_series(1,500) i""")
    wait("warmup", lambda: pg(f"select count(*) from deliveries where order_id between {base+1} and {base+500} and delivered") == "500")
    base += 500
    bounds = f"between {base+1} and {base+n}"
    start = pg(f"""begin;
        select extract(epoch from transaction_timestamp());
        insert into orders select {base}+i,'Bench',1000+i,'PAID' from generate_series(1,{n}) i;
        commit;""")
    wait("benchmark delivery", lambda: pg(f"select count(*) from deliveries where order_id {bounds} and delivered and outcome='accepted'") == str(n), 300)
    timing = pg(f"""select round(max(ms)::numeric,1), round(percentile_cont(.5) within group(order by ms)::numeric,1),
        round(percentile_cont(.95) within group(order by ms)::numeric,1)
        from (select (extract(epoch from processed_at)-{start})*1000 ms from deliveries where order_id {bounds}) t""")
    elapsed, p50, p95 = map(float,timing.split("|"))
    compose("restart","worker")
    wait("restart", lambda: scalar("sum(fluxpipe_running)") == workers and scalar("max(fluxpipe_lag)") == 0)
    marker = base + n + 1
    pg(f"insert into orders values ({marker},'Restart',1500,'PAID')")
    wait("post-restart CDC", lambda: pg(f"select count(*) from deliveries where order_id={marker} and delivered") == "1")
    wait("settled offsets", lambda: scalar("max(fluxpipe_lag)") == 0)
    result = ch(f"""SELECT count(),uniqExact(id),countIf(amount_cents!=id-{base}+1000 OR status!='PAID')
                    FROM orders_current WHERE id {bounds}""")
    total, unique, wrong = map(int,result.split())
    print(json.dumps(dict(workers=workers, rows=n, elapsed_ms=elapsed, rows_per_s=round(n*1000/elapsed),
                          p50_ms=p50, p95_ms=p95, missing=n-unique, duplicate=total-unique, wrong=wrong)),flush=True)
    assert total == unique == n and wrong == 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["demo","monitor","bench"])
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument("--workers", nargs="+", type=int, default=[1,2])
    args = parser.parse_args()
    wait("API", lambda: request(API))
    wait("CDC", lambda: scalar("max(fluxpipe_connector)") == 1)
    if args.mode == "demo":
        demo()
    elif args.mode == "monitor":
        monitoring()
    else:
        assert 1 <= args.rows <= 100000 and all(1 <= w <= 3 for w in args.workers)
        for workers in args.workers:
            benchmark(args.rows,workers)

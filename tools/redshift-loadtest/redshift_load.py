"""Concurrent read/write load on a Redshift endpoint (floci proxy or its backing Postgres).

Fails (exit 1) on any lost, duplicated or misrouted result. Prints latency per kind of statement,
so two runs (image before and after the proxy fix) can be compared.
Password comes from PGPASSWORD.
"""
import argparse
import json
import statistics
import sys
import threading
import time

import psycopg

p = argparse.ArgumentParser()
p.add_argument("--host", required=True)
p.add_argument("--port", type=int, required=True)
p.add_argument("--user", default="admin")
p.add_argument("--dbname", default="dev")
p.add_argument("--clients", type=int, default=8)
p.add_argument("--ops", type=int, default=100, help="write+read rounds per client")
p.add_argument("--copies", type=int, default=0, help="COPY from S3 this many times while the clients run (needs --s3-endpoint)")
p.add_argument("--s3-endpoint", default="http://localhost:4566")
p.add_argument("--bucket", default="redshift-loadtest")
p.add_argument("--label", default="")
args = p.parse_args()

COPY_ROWS = 200
timings: dict[str, list[float]] = {}
errors: list[str] = []
lock = threading.Lock()


def connect():
    return psycopg.connect(host=args.host, port=args.port, user=args.user, dbname=args.dbname, autocommit=True, connect_timeout=10)


def timed(kind, fn):
    start = time.perf_counter()
    result = fn()
    with lock:
        timings.setdefault(kind, []).append((time.perf_counter() - start) * 1000)
    return result


def fail(message):
    with lock:
        errors.append(message)


def client(worker):
    try:
        conn = timed("connect", connect)
        conn.prepare_threshold = None  # no client-side statement cache: the `deallocate all` below would empty it behind psycopg's back
        for seq in range(args.ops):
            # No parameters: psycopg sends a simple query, the path the proxy delays.
            timed("write simple", lambda: conn.execute(f"insert into loadtest_rw values ({worker}, {seq}, 's')"))
            timed("write extended", lambda: conn.execute("insert into loadtest_rw values (%s, %s, 'e')", (worker, seq)))
            # A unique value per call: another connection's answer here means the proxy mixed up two sessions.
            token = worker * 1_000_000 + seq
            got = timed("read simple", lambda: conn.execute(f"select {token}").fetchone()[0])
            if got != token:
                fail(f"client {worker}: simple read returned {got}, expected {token}")
            count = timed("read extended", lambda: conn.execute("select count(*) from loadtest_rw where worker = %s", (worker,)).fetchone()[0])
            if count != 2 * (seq + 1):
                fail(f"client {worker}: read {count} own rows after {2 * (seq + 1)} writes")
            # What PDO sends after each prepared query; nothing is prepared here, so it only measures the round trip.
            if seq % 10 == 9:
                timed("deallocate", lambda: conn.execute("deallocate all"))
        conn.close()
    except Exception as error:
        fail(f"client {worker}: {type(error).__name__}: {error}")


def copier():
    try:
        conn = connect()
        for _ in range(args.copies):
            timed("copy from s3", lambda: conn.execute(
                f"copy loadtest_copy from 's3://{args.bucket}/rows.json' iam_role 'arn:aws:iam::000000000000:role/loadtest' format as json 'auto'"))
        conn.close()
    except Exception as error:
        fail(f"copy: {type(error).__name__}: {error}")


setup = connect()
setup.execute("drop table if exists loadtest_rw")
setup.execute("drop table if exists loadtest_copy")
setup.execute("create table loadtest_rw (worker int, seq int, kind varchar(1))")
setup.execute("create table loadtest_copy (id int, payload varchar(64))")

threads = [threading.Thread(target=client, args=(worker,)) for worker in range(args.clients)]
if args.copies:
    import boto3

    s3 = boto3.client("s3", endpoint_url=args.s3_endpoint, region_name="eu-west-1", aws_access_key_id="test", aws_secret_access_key="test")
    if args.bucket not in [bucket["Name"] for bucket in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=args.bucket, CreateBucketConfiguration={"LocationConstraint": "eu-west-1"})
    s3.put_object(Bucket=args.bucket, Key="rows.json", Body="\n".join(json.dumps({"id": i, "payload": f"row-{i}"}) for i in range(COPY_ROWS)))
    threads.append(threading.Thread(target=copier))

started = time.perf_counter()
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
elapsed = time.perf_counter() - started

# Final state: every write landed exactly once.
expected = args.clients * args.ops
for kind in ("s", "e"):
    rows, distinct = setup.execute("select count(*), count(distinct worker * 1000000 + seq) from loadtest_rw where kind = %s", (kind,)).fetchone()
    if (rows, distinct) != (expected, expected):
        fail(f"kind {kind}: {rows} rows, {distinct} distinct, expected {expected}")
if args.copies:
    rows, distinct = setup.execute("select count(*), count(distinct id) from loadtest_copy").fetchone()
    if (rows, distinct) != (args.copies * COPY_ROWS, COPY_ROWS):
        fail(f"copy: {rows} rows, {distinct} distinct ids, expected {args.copies * COPY_ROWS} rows of {COPY_ROWS} ids")
setup.execute("drop table loadtest_rw")
setup.execute("drop table loadtest_copy")

statements = sum(len(values) for kind, values in timings.items() if kind != "connect")
print(f"\n{args.label or args.host}:{args.port}  clients={args.clients} ops={args.ops} copies={args.copies}  {elapsed:.1f} s  {statements / elapsed:.0f} statements/s")
print(f"{'statement':<16}{'n':>7}{'p50 ms':>9}{'p95 ms':>9}{'max ms':>9}")
for kind, values in timings.items():
    values.sort()
    print(f"{kind:<16}{len(values):>7}{statistics.median(values):>9.1f}{values[int(len(values) * 0.95) - 1]:>9.1f}{values[-1]:>9.1f}")
print(f"errors: {len(errors)}")
for message in errors[:20]:
    print("  " + message)
sys.exit(1 if errors else 0)

import argparse
from datetime import datetime
import base64
import json
import os
import re
import sqlite3
import time
from collections import defaultdict

import boto3
import requests
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from domain import decode, events, now

K = {"bootstrap.servers": "kafka:9092"}
TX, AL, DL = "transaction-events", "risk-alerts", "dead-letter-events"
BUCKET = "paysim"


def db():
    c = sqlite3.connect("/state/pay.db", timeout=30)
    c.row_factory = sqlite3.Row
    return c


def s3():
    return boto3.client(
        "s3",
        endpoint_url="http://storage:8333",
        aws_access_key_id="local",
        aws_secret_access_key="local",
        region_name="us-east-1",
    )


def ch(sql, body=b""):
    r = requests.post(
        "http://ch:8123/",
        params={"query": sql},
        data=body,
        auth=("p3", os.environ["CH_PASSWORD"]),
        timeout=30,
    )
    if not r.ok:
        raise RuntimeError(r.text)
    return r.text.strip()


def init():
    admin = AdminClient(K)
    known = admin.list_topics(timeout=20).topics
    for topic in (TX, AL, DL):
        if topic not in known:
            admin.create_topics([NewTopic(topic, 3, 1)])[topic].result()
    client = s3()
    if BUCKET not in [b["Name"] for b in client.list_buckets()["Buckets"]]:
        client.create_bucket(Bucket=BUCKET)
    ch(
        "CREATE TABLE IF NOT EXISTS payments (run String,eid String,ts Int64,step UInt64,kind String,src String,amount Int64,alerts Array(String),fraud UInt8) ENGINE=ReplacingMergeTree ORDER BY (run,eid)"
    )
    db().executescript("""pragma journal_mode=WAL;
    create table if not exists tx(run,eid,ts,step,kind,src,amount,alerts,fraud,primary key(run,eid));
    create index if not exists bytime on tx(run,ts);
    create table if not exists errors(id primary key,run,reason);
    create table if not exists windows(run,width,start,n,total,primary key(run,width,start));""")
    print("Ready", now())


def producer():
    return Producer({**K, "enable.idempotence": True, "message.timeout.ms": 30000})


def send(p, records):
    failed = []
    for topic, key, value in records:
        p.produce(
            topic,
            json.dumps(value).encode(),
            key=key,
            on_delivery=lambda err, msg: failed.append(str(err)) if err else None,
        )
        p.poll(0)
    pending = p.flush(35)
    if pending or failed:
        raise RuntimeError((pending, failed[:3]))


def replay(a):
    assert a.rate > 0 and a.limit > 0 and re.fullmatch("[A-Za-z0-9_-]{1,48}", a.run)
    p = producer()
    sent = failed = 0
    start = time.monotonic()

    def ack(err, msg):
        nonlocal sent, failed
        if err:
            failed += 1
            print(err)
        else:
            sent += 1

    for i, e in enumerate(events(a.limit, a.run, a.bad), 1):
        p.produce(TX, json.dumps(e).encode(), key=e["payload"]["src"], on_delivery=ack)
        p.poll(0)
        if i % 100 == 0:
            print(now(), a.run, "queued", i)
        time.sleep(max(0, start + i / a.rate - time.monotonic()))
    pending = p.flush(35)
    print(
        now(),
        a.run,
        "sent",
        sent,
        "failed",
        failed,
        "pending",
        pending,
        "eps",
        round(sent / (time.monotonic() - start), 2),
    )
    if sent != a.limit:
        raise RuntimeError("Check CSV length and delivery logs")


def consumer(group):
    return Consumer(
        {
            **K,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )


def freshness(c, current):
    if not c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='progress'").fetchone():
        return None
    row = c.execute("SELECT latest FROM progress WHERE id=1").fetchone()
    return max(0, current - row[0]) if row else None


def hot(c, p, rows, errors):
    outgoing = []
    with c:
        for r in rows:
            result = c.execute(
                "insert or ignore into tx values (:run,:eid,:ts,:step,:kind,:src,:amount,:alerts,:fraud)",
                {**r, "alerts": json.dumps(r["alerts"])},
            )
            if not result.rowcount:
                continue
            if "produced" in r:
                c.execute("CREATE TABLE IF NOT EXISTS progress(id INTEGER PRIMARY KEY, latest REAL)")
                c.execute("""INSERT INTO progress VALUES(1,?)
                    ON CONFLICT(id) DO UPDATE SET latest=max(latest,excluded.latest)""",
                    (r["produced"],))
            for w in (60, 300):
                c.execute(
                    """insert into windows values(?,?,?,1,?) on conflict(run,width,start)
                do update set n=n+1,total=total+excluded.total""",
                    (r["run"], w, r["ts"] // w * w, r["amount"]),
                )
            for rule in r["alerts"]:
                key = f"{r['run']}/{r['eid']}/{rule}"
                outgoing.append(
                    (AL, key, dict(id=key, rule=rule, ts=r["ts"], src=r["src"]))
                )
        for err in errors:
            if c.execute(
                "insert or ignore into errors values(:id,:run,:reason)", err
            ).rowcount:
                outgoing.append((DL, err["id"], err))
                print(now(), "DLQ", err["id"], err["reason"])
        send(p, outgoing)


def archive(client, groups):
    for date, items in groups.items():
        first = items[0]
        key = f"transaction.created/date={date}/p={first['partition']}/{first['offset']}-{items[-1]['offset']}.jsonl"
        client.put_object(
            Bucket=BUCKET,
            Key=key,
            Body=("\n".join(map(json.dumps, items)) + "\n").encode(),
        )
        rows = []
        for line in (
            client.get_object(Bucket=BUCKET, Key=key)["Body"].read().splitlines()
        ):
            item = json.loads(line)
            if item["valid"]:
                rows.append(json.dumps(decode(item["raw"])))
        if rows:
            ch("INSERT INTO payments FORMAT JSONEachRow", "\n".join(rows).encode())


def process(group):
    print(now(), "starting", group)
    con = consumer(group)
    con.subscribe([TX])
    if group == "hot":
        c, p = db(), producer()
    else:
        client = s3()
    while True:
        batch = con.consume(250, timeout=0.65)
        if not batch:
            continue
        groups = defaultdict(list)
        rows, errors = [], []
        for m in batch:
            if m.error():
                raise RuntimeError(m.error())
            part, off = m.partition(), m.offset()
            raw = m.value() or b""
            item = dict(
                partition=part,
                offset=off,
                raw=raw.decode(errors="replace"),
                valid=False,
            )
            try:
                row = decode(raw.decode("utf-8"))
                if group == "hot":
                    row["produced"] = datetime.fromisoformat(json.loads(raw)["producer_time"]).timestamp()
                rows.append(row)
                date = time.strftime("%Y-%m-%d", time.gmtime(row["ts"]))
                item["valid"] = True
            except (
                ValueError,
                TypeError,
                KeyError,
                OverflowError,
                OSError,
                RecursionError,
            ) as ex:
                date = "invalid"
                try:
                    run = json.loads(raw)["run"]
                except Exception:
                    run = "unknown"
                item["base64"] = base64.b64encode(raw).decode()
                errors.append(
                    dict(id=f"{part}:{off}", run=str(run), reason=str(ex), **item)
                )
            groups[date, part].append(item)
        if group == "hot":
            hot(c, p, rows, errors)
        else:
            for (date, part), items in groups.items():
                archive(client, {date: items})
        con.commit(asynchronous=False)
        print(now(), group, "valid", len(rows), "invalid", len(errors))


def lag(con):
    partitions = [TopicPartition(TX, i) for i in range(3)]
    return sum(
        con.get_watermark_offsets(tp, timeout=5)[1] - max(0, tp.offset)
        for tp in con.committed(partitions, timeout=5)
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["init", "hot", "history", "replay", "lag"])
    ap.add_argument("--limit", type=int, default=1000)
    ap.add_argument("--rate", type=float, default=50)
    ap.add_argument("--bad", type=int, default=0)
    ap.add_argument("--run", default="demo")
    a = ap.parse_args()
    if a.action == "init":
        init()
    elif a.action == "replay":
        replay(a)
    elif a.action == "lag":
        print(lag(consumer("hot")))
    else:
        process(a.action)

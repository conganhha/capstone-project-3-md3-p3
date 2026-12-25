import json
import re
import sys

from pipeline import (
    AL,
    BUCKET,
    DL,
    TopicPartition,
    ch,
    consumer,
    db,
    events,
    decode,
    s3,
)

if not __debug__:
    sys.exit("Audit requires assertions")
run = sys.argv[1]
if not re.fullmatch("[A-Za-z0-9_-]{1,48}", run):
    sys.exit("Invalid run")
c = db()
if "--sql" in sys.argv:
    for q in open("reports.sql"):
        print(
            ch(
                q.strip().rstrip(";").replace("{run}", run)
                + " FORMAT PrettyCompactMonoBlock"
            )
        )
    sys.exit()
source = {e["event_id"]: e for e in events(1000, run, 100)}
client = s3()
raw = {}
physical = 0
for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
    for obj in page.get("Contents", []):
        for line in (
            client.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read().splitlines()
        ):
            item = json.loads(line)
            try:
                e = json.loads(item["raw"])
            except ValueError:
                continue
            if not isinstance(e, dict) or e.get("run") != run:
                continue
            if physical == 0:
                print("S3", obj["Key"], item["raw"])
            original = source[e["event_id"]]
            assert all(e[k] == v for k, v in original.items() if k != "producer_time"), e["event_id"]
            physical += 1
            raw[item["partition"], item["offset"]] = e["event_id"]


def read_topic(topic):
    con = consumer("audit")
    try:
        for i in range(3):
            tp = TopicPartition(topic, i)
            lo, hi = con.get_watermark_offsets(tp, timeout=10)
            if hi <= lo:
                continue
            tp.offset = lo
            con.assign([tp])
            while True:
                msg = con.poll(10)
                assert msg and not msg.error()
                value = json.loads(msg.value())
                if value.get("run") == run or value["id"].startswith(run + "/"):
                    yield value["id"]
                if msg.offset() + 1 >= hi:
                    break
    finally:
        con.close()


dl = list(read_topic(DL))
al = list(read_topic(AL))
hot = dict(c.execute("select eid,amount from tx where run=?", (run,)))
cold = {
    r[0]: int(r[1])
    for r in (
        line.split("\t")
        for line in ch(
            f"SELECT eid,amount FROM payments FINAL WHERE run='{run}'"
        ).splitlines()
    )
}
expected = {
    e["event_id"]: e["payload"]["amount"]
    for e in events(1000, run, 100)
    if "amount" in e["payload"]
}
print(
    "raw physical",
    physical,
    "unique offsets",
    len(raw),
    "DLQ",
    len(dl),
    "alerts",
    len(al),
    "SQLite",
    len(hot),
    "ClickHouse FINAL",
    len(cold),
    "amount cents",
    sum(hot.values()),
)
stored = int(ch(f"SELECT count() FROM payments WHERE run='{run}'"))
print("ClickHouse rows before FINAL at audit time", stored, "extra", stored - len(cold))
expected_alerts = {
    f"{run}/{eid}/{rule}"
    for eid in expected
    for rule in decode(json.dumps(source[eid]))["alerts"]
}
assert set(al) == expected_alerts, "alert IDs differ from CSV replay"
assert hot == cold == expected and len(hot) == 990
assert len(raw) == physical == 1000 and set(raw.values()) == {
    e["event_id"] for e in events(1000, run)
}
assert (
    set(dl) == {f"{p}:{o}" for (p, o), eid in raw.items() if eid not in expected}
    and len(dl) == 10
)
assert (
    len(set(al))
    == len(al)
    == c.execute(
        "select sum(json_array_length(alerts)) from tx where run=?", (run,)
    ).fetchone()[0]
)
for width in [60, 300]:
    rows = [
        tuple(r)
        for r in c.execute(
            "select start,n,total from windows where run=? and width=? order by start",
            (run, width),
        )
    ]
    sql = f"SELECT intDiv(ts,{width})*{width} AS t,count(),sum(amount) FROM payments FINAL WHERE run='{run}' GROUP BY t ORDER BY t"
    assert rows == [tuple(map(int, x.split())) for x in ch(sql).splitlines()]
    print(width, "seconds:", len(rows), "windows matched")
print("PASS")

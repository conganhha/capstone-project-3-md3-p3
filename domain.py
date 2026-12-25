import csv
import json
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from itertools import islice


def now():
    return datetime.now(timezone.utc).isoformat()


def events(limit, run, bad=0, path="data/paysim.csv"):
    step = 0
    with open(path) as f:
        for i, r in enumerate(islice(csv.DictReader(f), limit), 1):
            s = int(r["step"])
            if s < 1 or s < step:
                raise ValueError("CSV must be sorted by step")
            if s != step:
                start = i
            step = s
            t = datetime(2024, 1, 1, tzinfo=timezone.utc) + timedelta(
                hours=s - 1, seconds=min(i - start, 3599)
            )
            p = dict(step=s, kind=r["type"], src=r["nameOrig"], dst=r["nameDest"])
            for k, col in [
                ("amount", "amount"),
                ("before", "oldbalanceOrg"),
                ("after", "newbalanceOrig"),
            ]:
                p[k] = int(Decimal(r[col]) * 100)
            if bad and i % bad == 0:
                del p["amount"]
            yield dict(
                run=run,
                event_id=f"ps-{i:09}",
                event_type="transaction.created",
                event_time=t.isoformat(),
                producer_time=now(),
                schema_version=1,
                payload=p,
                label=int(r["isFraud"]),
                source=r,
            )


def rules(p):
    result = []
    if p["amount"] >= 100000000:
        result.append("LARGE")
    if p["kind"] in ("CASH_OUT", "TRANSFER") and p["before"] > 0 and p["after"] == 0:
        result.append("DRAIN")
    if (
        p["kind"] in ("TRANSFER", "PAYMENT", "DEBIT", "CASH_OUT")
        and p["amount"] > p["before"]
    ):
        result.append("OVER")
    return result


def decode(raw):
    e = json.loads(raw)
    if not re.fullmatch("[A-Za-z0-9_-]{1,48}", e["run"]):
        raise ValueError("run")
    if not re.fullmatch("ps-[0-9]+", e["event_id"]):
        raise ValueError("id")
    if (
        e["event_type"] != "transaction.created"
        or type(e["schema_version"]) is not int
        or e["schema_version"] != 1
        or type(e["label"]) is not int
        or e["label"] not in (0, 1)
    ):
        raise ValueError("schema")
    for k in ("producer_time", "event_time"):
        if datetime.fromisoformat(e[k]).tzinfo is None:
            raise ValueError(k)
    p = e["payload"]
    for k in ("amount", "before", "after", "step"):
        if type(p[k]) != int or not 0 <= p[k] < 2**63:
            raise ValueError(k)
    if not p["step"]:
        raise ValueError("step")
    if p["kind"] not in ("TRANSFER", "PAYMENT", "DEBIT", "CASH_OUT", "CASH_IN"):
        raise ValueError("kind")
    if not all(isinstance(p[k], str) and p[k] for k in ("src", "dst")):
        raise ValueError("account")
    return dict(
        run=e["run"],
        eid=e["event_id"],
        ts=int(datetime.fromisoformat(e["event_time"]).timestamp()),
        step=p["step"],
        kind=p["kind"],
        src=p["src"],
        amount=p["amount"],
        alerts=rules(p),
        fraud=e["label"],
    )

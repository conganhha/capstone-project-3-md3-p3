import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from pipeline import consumer, db, lag, freshness

groups = {g: consumer(g) for g in ["hot", "history"]}


def stats(params):
    c = db()

    def query(sql, *args):
        return [list(x) for x in c.execute(sql, args)]

    runs = [
        x[0] for x in query("select run from tx group by run order by max(rowid) desc")
    ]
    if not runs:
        return {}
    run = params.get("run", [runs[0]])[0]
    if run not in runs:
        run = runs[0]
    w = 300 if params.get("w") == ["300"] else 60
    series = query(
        "select start,n,total from windows where run=? and width=? order by start desc limit 40",
        run,
        w,
    )[::-1]
    start = series[-1][0]
    return dict(
        run=run,
        runs=runs,
        series=series,
        totals=query(
            "select count(*),sum(amount),sum(json_array_length(alerts)) from tx where run=?",
            run,
        )[0],
        errors=query("select count(*) from errors where run=?", run)[0][0],
        kinds=query(
            "select kind,count(*) from tx where run=? group by kind order by 2 desc",
            run,
        ),
        top=query(
            "select src,sum(amount) from tx where run=? and ts>=? group by src order by 2 desc limit 5",
            run,
            start,
        ),
        alerts=query(
            "select value,count(*),sum(ts>=?) from tx,json_each(alerts) where run=? group by value order by 2 desc",
            start,
            run,
        ),
    )


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlparse(self.path)
        if path.path == "/metrics":
            c = db()
            body = "".join(
                f'p3_lag{{group="{g}"}} {lag(con)}\n' for g, con in groups.items()
            )
            age = freshness(c, time.time())
            if age is not None:
                body += f"p3_freshness_seconds {age:.3f}\n"
            for name, table in [("valid", "tx"), ("errors", "errors")]:
                body += f"p3_{name}_total {c.execute('select count(*) from ' + table).fetchone()[0]}\n"
            mime = "text/plain; version=0.0.4"
        elif path.path == "/api":
            body = json.dumps(stats(parse_qs(path.query)))
            mime = "application/json"
        else:
            body = open("index.html").read()
            mime = "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()

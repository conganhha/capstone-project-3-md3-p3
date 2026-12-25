SELECT kind,count() AS n,sum(amount)/100 AS value FROM payments FINAL WHERE run='{run}' GROUP BY kind ORDER BY n DESC;
SELECT step,count() AS n,sum(amount)/100 AS value FROM payments FINAL WHERE run='{run}' GROUP BY step ORDER BY step LIMIT 20;
SELECT src,count() AS n,sum(amount)/100 AS value FROM payments FINAL WHERE run='{run}' GROUP BY src ORDER BY value DESC LIMIT 5;
SELECT arrayJoin(alerts) AS rule,count() AS hits,sum(fraud) AS matched,round(avg(fraud)*100,3) AS pct FROM payments FINAL WHERE run='{run}' GROUP BY rule ORDER BY hits DESC;
SELECT intDiv(ts,300)*300 AS window_start,count() AS n,sum(amount)/100 AS value FROM payments FINAL WHERE run='{run}' GROUP BY window_start ORDER BY window_start LIMIT 20;
SELECT count() AS n,sum(amount)/100 AS value,sum(fraud) AS labelled,countIf(fraud=1 AND notEmpty(alerts)) AS detected,countIf(notEmpty(alerts)) AS flagged FROM payments FINAL WHERE run='{run}';

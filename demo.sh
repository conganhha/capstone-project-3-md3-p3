#!/bin/sh
set -eu
run="test$(date +%s)"
mkdir -p evidence
set -C
log=evidence/$run
echo "$run"
execute(){ docker compose exec -T web python "$@"; }
measure(){
  lag=$(execute pipeline.py lag)
  echo "$(date -u +%FT%TZ) $1 lag=$lag" >> "$log.log"
  tail -1 "$log.log"
}
[ ! -e "$log.log" ] || exit 1
docker compose ps --status running --services | grep -qx hot
measure before
execute pipeline.py replay --run "$run" --limit 1000 --bad 100 --rate 40 > "$log.producer" &
pid=$!
sleep 5
trap 'docker compose start hot' EXIT
docker compose stop -t 1 hot
sleep 7
measure stopped
[ "$lag" -gt 0 ] || { echo "Không ghi nhận tồn đọng"; exit 1; }
docker compose start hot
trap - EXIT
wait "$pid"
cat "$log.producer"
for i in $(seq 1 60); do
  metrics=$(curl -fsS http://127.0.0.1:18501/metrics)
  if [ "$(echo "$metrics" | grep -c '^p3_lag.* 0$')" -eq 2 ]; then break; fi
  sleep 1
done
[ "$(echo "$metrics" | grep -c '^p3_lag.* 0$')" -eq 2 ] || { echo "Lag chưa về 0"; exit 1; }
measure after
execute audit.py "$run" > "$log.audit"
cat "$log.audit"
execute audit.py "$run" --sql > "$log.sql.txt"
cat "$log.sql.txt"

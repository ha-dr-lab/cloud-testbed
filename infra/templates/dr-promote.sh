#!/bin/bash
# Promocja ciepłej rezerwy w regionie B (etap 3, E13). Przed promocją PostgreSQL odtwarza jeszcze cały WAL
# dostępny w archiwum (dokumentacja: "Before failover, any WAL immediately available in the archive or in
# pg_wal will be restored"), więc utracone są tylko zapisy spoza archiwum (RPO <= archive_timeout + wysyłka).
# Na wyjściu tylko JSON: czas promocji i czas ostatniej odtworzonej transakcji przed i po promocji
# (zegar bazy produkcyjnej) - różnica = ile danych dociągnięto z archiwum w chwili promocji.
set -euo pipefail
cd /
PGDATA=/var/lib/postgresql/16/dr
LOG=/var/log/dr/postgres.log
BIN=/usr/lib/postgresql/16/bin
as_pg() { runuser -u postgres -- "$@"; }
now() { date +%s.%N; }
query() {
  as_pg psql -h /var/run/postgresql -XAtc "select pg_is_in_recovery(),
    coalesce(extract(epoch from pg_last_xact_replay_timestamp()), 0), pg_last_wal_replay_lsn()"
}
trap 'echo "dr-promote: błąd w linii $LINENO" >&2; tail -n 15 "$LOG" >&2' ERR

before=$(query)
restored_before=$(grep -c 'restored log file' "$LOG" || true)
t0=$(now)
# -w: czeka, aż baza zakończy odtwarzanie i przyjmuje zapisy.
as_pg "$BIN/pg_ctl" -D "$PGDATA" -w -t 600 promote >/dev/null
t1=$(now)
# Po zakończeniu odtwarzania pg_last_xact_replay_timestamp() zostaje na ostatniej odtworzonej transakcji.
after=$(query)
restored_after=$(grep -c 'restored log file' "$LOG" || true)
python3 - "$t0" "$t1" "$before" "$after" "$restored_before" "$restored_after" <<'PY'
import json, sys
t0, t1, before, after, rb, ra = sys.argv[1:]
t0, t1 = float(t0), float(t1)
b, a = before.split("|"), after.split("|")
print(json.dumps({
    "t_start": t0, "t_done": t1, "promote_s": round(t1 - t0, 3),
    "in_recovery_before": b[0], "in_recovery_after": a[0],
    "replay_ts_before": float(b[1]) or None, "replay_ts_after": float(a[1]) or None,
    "replay_lsn_before": b[2], "replay_lsn_after": a[2],
    "wal_files_during_promote": int(ra or 0) - int(rb or 0)}))
PY

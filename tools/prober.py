#!/usr/bin/env python3
"""
Prober - generator ruchu i rejestrator wyników do eksperymentów HA/DR.

Wysyła żądania ze stałą częstotliwością w modelu "open-loop": kolejne żądanie
wychodzi o zaplanowanej porze niezależnie od tego, czy poprzednie już wróciło.
Dzięki temu awaria nie "spowalnia" generatora i nie zaniża liczby błędów
(problem tzw. coordinated omission w testach obciążeniowych).

Każde żądanie trafia jako wiersz do pliku CSV:
  seq         - numer kolejny żądania (w trybie write: numer zapisu),
  t_send      - czas wysłania (epoch, s), t_recv - czas odpowiedzi/błędu,
  latency_ms  - czas odpowiedzi,
  ok          - 1 = sukces (HTTP 200), 0 = błąd,
  status      - kod HTTP (0 = brak odpowiedzi),
  error       - typ błędu: ConnectError, ReadTimeout, HTTP_503_app (błąd aplikacji/bazy),
                HTTP_503_lb (błąd zwrócony przez load balancer) itd.,
  app_node, db_node, site - który węzeł aplikacji / bazy obsłużył żądanie.

Tryby:
  info  - GET  /api/info   (tylko warstwa aplikacji - etap 1)
  read  - GET  /api/read   (odczyt z bazy - etap 2+)
  write - POST /api/write  (zapis z numerem sekwencyjnym - pomiar RPO)
  pg    - INSERT prosto do bazy przez stałe połączenia (E10): bez HTTP, aplikacji i zestawiania
          połączenia przy każdym zapisie, więc czas zapisu = INSERT + COMMIT (z replikacją). Ten sam
          format CSV (status 200 = zatwierdzone, app_node = "pg"; błędy m.in. POOL_BUSY, NO_CONNECTION,
          TimeoutError, OperationalError); DSN z --dsn albo ze zmiennej PROBER_PG_DSN (hasło nie trafia
          wtedy do listy procesów).

Przykład:
  python3 prober.py --url http://1.2.3.4 --mode info --rate 20 --duration 120 --out probe.csv
  PROBER_PG_DSN="host=10.0.1.11,10.0.1.12 dbname=app user=app password=..." \\
      python3 prober.py --mode pg --rate 200 --pool 64 --duration 60 --out probe_db.csv

Zatrzymanie przed czasem: Ctrl+C albo SIGTERM (dane są zapisywane na bieżąco).
"""
import argparse
import asyncio
import csv
import os
import signal
import time
import uuid

import httpx

FIELDS = ["seq", "t_send", "t_recv", "latency_ms", "ok", "status", "error",
          "app_node", "db_node", "site"]

# Tryb pg. Martwego serwera nie wykrywa limit czasu po stronie probera, tylko jądro: tcp_user_timeout
# (wysłane dane bez potwierdzenia TCP) i keepalive (zapytanie przyjęte, odpowiedź nie przychodzi), oba po
# ~2-3 s. Anulowanie zapytania przez asyncio odpada: psycopg wysyła wtedy żądanie odwołania zapytania NOWYM
# połączeniem do serwera (protokół PostgreSQL), a nawiązywanie połączenia z wyłączonym hostem trwa do
# wyczerpania prób SYN (~2 min) - prober stanąłby w chwili awarii.
PG_DEAD_PEER = {"tcp_user_timeout": 2000, "keepalives": 1, "keepalives_idle": 1,
                "keepalives_interval": 1, "keepalives_count": 2}
PG_INSERT = ("INSERT INTO probe_writes (run_id, seq, client_ts, app_node, db_node) "
             "VALUES (%s, %s, %s, 'pg', host(inet_server_addr())) "
             "ON CONFLICT (run_id, seq) DO NOTHING RETURNING db_node")


def classify_http_error(resp):
    """Odróżnia błąd zwrócony przez aplikację (JSON) od strony błędu load balancera."""
    is_json = resp.headers.get("content-type", "").startswith("application/json")
    return f"HTTP_{resp.status_code}_{'app' if is_json else 'lb'}"


def finish_row(row, t_send):
    t_recv = time.time()
    row.update(
        t_send=f"{t_send:.4f}",
        t_recv=f"{t_recv:.4f}",
        latency_ms=f"{(t_recv - t_send) * 1000:.1f}",
        ok=1 if row["status"] == 200 and not row["error"] else 0,
    )
    return row


async def one_request(client, args, seq):
    t_send = time.time()
    row = {"seq": seq, "status": 0, "error": "", "app_node": "", "db_node": "", "site": ""}
    try:
        if args.mode == "write":
            resp = await client.post(
                "/api/write", json={"run_id": args.run_id, "seq": seq, "client_ts": t_send})
        else:
            resp = await client.get(f"/api/{args.mode}")
        row["status"] = resp.status_code
        if resp.status_code == 200:
            data = resp.json()
            row["app_node"] = data.get("node", "")
            row["db_node"] = data.get("db") or ""
            row["site"] = data.get("site", "")
        else:
            row["error"] = classify_http_error(resp)
    except httpx.HTTPError as exc:  # timeouty, odmowa i zerwanie połączenia, błędy protokołu
        row["error"] = type(exc).__name__
    except ValueError:  # odpowiedź 200, ale nie-JSON
        row["error"] = "BadResponse"
    return finish_row(row, t_send)


class PgPool:
    """Stałe połączenia z bazą dla trybu pg. Zapis bierze wolne połączenie albo od razu kończy się błędem:
    w modelu open-loop nie czekamy w kolejce, bo to ukryłoby przerwę. Połączenie po błędzie jest porzucane
    i w tle otwierane jest nowe; DSN z kilkoma hostami i target_session_attrs=read-write (jak LAB_DB_DSN)
    sam znajduje nowego lidera po przełączeniu."""

    def __init__(self, dsn, size):
        from psycopg.conninfo import make_conninfo
        self.dsn = make_conninfo(dsn, **PG_DEAD_PEER)
        self.size = size
        self.idle = []
        self.busy = 0
        self.closed = False
        self.tasks = set()
        self.abandoned = {}  # zadanie zapytania -> połączenie (przekroczony czas, bez anulowania)

    def _spawn(self, coro):
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _open(self):
        import psycopg
        while not self.closed:
            try:
                # connect_timeout z DSN działa osobno dla każdego hosta z listy
                conn = await psycopg.AsyncConnection.connect(self.dsn, autocommit=True)
            except (OSError, psycopg.Error):
                await asyncio.sleep(0.5)
                continue
            if self.closed:
                await self._close(conn)
            else:
                self.idle.append(conn)
            return

    @staticmethod
    async def _close(conn):
        try:
            await conn.close()
        except Exception:  # noqa: BLE001 - zamykamy porzucone połączenie "best effort"
            pass

    async def start(self, warmup_s=20):
        """Otwiera pulę przed rozpoczęciem harmonogramu; zwraca liczbę gotowych połączeń."""
        for _ in range(self.size):
            self._spawn(self._open())
        deadline = time.monotonic() + warmup_s
        while len(self.idle) < self.size and time.monotonic() < deadline:
            await asyncio.sleep(0.1)
        return len(self.idle)

    def take(self):
        if not self.idle:
            return None
        self.busy += 1
        return self.idle.pop()

    def give_back(self, conn):
        self.busy -= 1
        self.idle.append(conn)

    def discard(self, conn):
        self.busy -= 1
        self._spawn(self._close(conn))
        self._spawn(self._open())

    def abandon(self, conn, query):
        """Zapytanie przekroczyło czas: połączenie wypada z puli (na jego miejsce nowe), a zapytanie dobiega
        końca samo (odpowiedź albo błąd TCP) - dopiero wtedy zamykamy połączenie."""
        self.busy -= 1
        self.abandoned[query] = conn

        def done(task):
            self.abandoned.pop(task, None)
            if not task.cancelled():
                task.exception()  # odebrany - bez komunikatu "Task exception was never retrieved"
            if not self.closed:
                self._spawn(self._close(conn))

        query.add_done_callback(done)
        self._spawn(self._open())

    async def close(self):
        self.closed = True
        for query, conn in list(self.abandoned.items()):
            # Zamknięte gniazdo = status transakcji "nieznany", więc przy anulowaniu psycopg nie próbuje
            # odwoływać zapytania na (być może martwym) serwerze.
            try:
                conn.pgconn.finish()
            except Exception:  # noqa: BLE001
                pass
            query.cancel()
        for task in list(self.tasks):
            task.cancel()
        await asyncio.gather(*self.abandoned, *self.tasks, return_exceptions=True)
        idle, self.idle = self.idle, []
        await asyncio.gather(*(self._close(conn) for conn in idle), return_exceptions=True)


async def pg_insert(conn, run_id, seq, t_send):
    cur = await conn.execute(PG_INSERT, (run_id, seq, t_send))
    res = await cur.fetchone()
    return res[0] if res else None


async def pg_write(args, pool, seq):
    """Jeden zapis prosto do bazy (tryb pg): INSERT w trybie autocommit, potwierdzony po COMMIT."""
    t_send = time.time()
    row = {"seq": seq, "status": 0, "error": "", "app_node": "", "db_node": "", "site": ""}
    conn = pool.take()
    if conn is None:
        # POOL_BUSY: wszystkie połączenia czekają na bazę (np. zatwierdzenie stoi); NO_CONNECTION: część
        # połączeń jest właśnie otwierana na nowo (np. po awarii lidera).
        row["error"] = "POOL_BUSY" if pool.busy >= pool.size else "NO_CONNECTION"
        return finish_row(row, t_send)
    query = asyncio.ensure_future(pg_insert(conn, args.run_id, seq, t_send))
    done, _ = await asyncio.wait({query}, timeout=args.timeout)  # bez anulowania - patrz PG_DEAD_PEER
    if not done:
        row["error"] = "TimeoutError"
        pool.abandon(conn, query)
    elif query.exception() is not None:  # zerwane połączenie (np. martwy lider), błąd SQL
        row["error"] = type(query.exception()).__name__
        pool.discard(conn)
    else:
        row.update(status=200, app_node="pg", db_node=query.result() or "")
        pool.give_back(conn)
    return finish_row(row, t_send)


async def report(stats, fh, label, every=5.0):
    """Co kilka sekund: zrzut danych na dysk i krótki raport na konsolę (label = tryb: przy dwóch proberach
    naraz, np. E10, inaczej nie wiadomo, który pisze)."""
    start = time.monotonic()
    last = dict(stats)
    while True:
        await asyncio.sleep(every)
        fh.flush()
        ok, err = stats["ok"] - last["ok"], stats["err"] - last["err"]
        last = dict(stats)
        print(f"[prober {label} {time.monotonic() - start:6.1f} s] ostatnie {every:.0f} s: "
              f"ok={ok} błędy={err} | łącznie ok={stats['ok']} błędy={stats['err']}", flush=True)


async def open_loop(args, send, record, stop, max_inflight):
    """Harmonogram open-loop: żądanie nr seq wychodzi o start + seq/rate, niezależnie od poprzednich."""
    inflight = set()

    async def task(seq):
        record(await send(seq))

    start = time.monotonic()
    total = int(args.duration * args.rate)
    for seq in range(total):
        delay = start + seq / args.rate - time.monotonic()
        if delay > 0:
            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass
        if stop.is_set():
            break
        if len(inflight) >= max_inflight:
            # Klient sam nie nadąża - zapisujemy to uczciwie jako błąd po stronie klienta.
            now = time.time()
            record({"seq": seq, "t_send": f"{now:.4f}", "t_recv": f"{now:.4f}",
                    "latency_ms": "0.0", "ok": 0, "status": 0, "error": "CLIENT_OVERLOAD",
                    "app_node": "", "db_node": "", "site": ""})
            continue
        t = asyncio.create_task(task(seq))
        inflight.add(t)
        t.add_done_callback(inflight.discard)
    if inflight:
        await asyncio.gather(*inflight, return_exceptions=True)


async def run(args):
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError, ValueError):
            pass  # Windows - wtedy przerywamy po prostu Ctrl+C

    max_inflight = args.max_inflight or max(50, int(args.rate * (args.timeout + 1) * 2))
    stats = {"ok": 0, "err": 0}

    with open(args.out, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        writer.writeheader()

        def record(row):
            writer.writerow(row)
            stats["ok" if row["ok"] else "err"] += 1

        reporter = asyncio.create_task(report(stats, fh, args.mode))
        if args.mode == "pg":
            pool = PgPool(args.dsn, args.pool)
            ready = await pool.start()
            print(f"[prober] start: baza (tryb pg, pula {ready}/{args.pool} połączeń) {args.rate}/s "
                  f"przez {args.duration} s, run_id={args.run_id}, plik={args.out}", flush=True)
            try:
                await open_loop(args, lambda seq: pg_write(args, pool, seq), record, stop, max_inflight)
            finally:
                await pool.close()
        else:
            limits = httpx.Limits(
                max_connections=max_inflight,
                max_keepalive_connections=0 if args.no_keepalive else max_inflight,
            )
            async with httpx.AsyncClient(base_url=args.url, limits=limits,
                                         timeout=httpx.Timeout(args.timeout)) as client:
                print(f"[prober] start: {args.url} tryb={args.mode} {args.rate}/s "
                      f"przez {args.duration} s, run_id={args.run_id}, plik={args.out}", flush=True)
                await open_loop(args, lambda seq: one_request(client, args, seq), record, stop, max_inflight)
        reporter.cancel()
        fh.flush()
    print(f"[prober {args.mode}] koniec: ok={stats['ok']} błędy={stats['err']}", flush=True)


def main():
    p = argparse.ArgumentParser(description="Generator ruchu i rejestrator wyników (HA/DR)")
    p.add_argument("--url", help="adres usługi, np. http://<IP_LB> (tryby info/read/write)")
    p.add_argument("--mode", choices=["info", "read", "write", "pg"], default="info")
    p.add_argument("--rate", type=float, default=20.0, help="żądania na sekundę")
    p.add_argument("--duration", type=float, default=120.0, help="czas trwania [s]")
    p.add_argument("--timeout", type=float, default=2.0, help="limit czasu żądania [s]")
    p.add_argument("--out", default="probe.csv")
    p.add_argument("--run-id", default=uuid.uuid4().hex[:8])
    p.add_argument("--max-inflight", type=int, default=0,
                   help="maks. żądań w locie (0 = automatycznie)")
    p.add_argument("--no-keepalive", action="store_true",
                   help="nowe połączenie TCP dla każdego żądania")
    p.add_argument("--dsn", default=os.environ.get("PROBER_PG_DSN"),
                   help="tryb pg: parametry połączenia (domyślnie ze zmiennej PROBER_PG_DSN)")
    p.add_argument("--pool", type=int, default=16, help="tryb pg: liczba stałych połączeń")
    args = p.parse_args()
    if args.mode == "pg" and not args.dsn:
        p.error("tryb pg wymaga --dsn albo zmiennej PROBER_PG_DSN")
    if args.mode != "pg" and not args.url:
        p.error(f"tryb {args.mode} wymaga --url")
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

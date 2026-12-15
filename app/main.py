"""
Aplikacja testowa do badań wysokiej dostępności (HA) i odtwarzania po awarii (DR).

Celowo jest prosta. Ma tylko dwa zadania:
  1) pokazać, który węzeł obsłużył żądanie (widać działanie load balancera),
  2) wykonać odczyt/zapis w bazie, żeby dało się zmierzyć wpływ awarii
     na ciągłość działania i utratę danych (RPO).

Endpointy:
  GET  /health     - liveness: czy proces żyje (bez bazy). Sprawdza go Hetzner LB.
  GET  /ready      - readiness: czy baza odpowiada (etap 2+).
  GET  /api/info   - odpowiedź bez udziału bazy (etap 1).
  GET  /api/read   - odczyt z bazy: adres i rola węzła bazy (etap 2+).
  POST /api/write  - zapis próbki z numerem sekwencyjnym (pomiar RPO, etap 2+).

Konfiguracja (zmienne środowiskowe, plik /etc/app.env):
  NODE_NAME - nazwa węzła (s1, s2, ...),
  SITE      - region (a = produkcja, b = DR),
  DB_DSN    - parametry połączenia z bazą; puste = etap 1 (bez bazy).
"""
import os
import socket
import time

import psycopg
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

NODE = os.getenv("NODE_NAME") or socket.gethostname()
SITE = os.getenv("SITE", "a")
DB_DSN = os.getenv("DB_DSN", "").strip()

app = FastAPI(title="ha-test-app")


def require_db():
    if not DB_DSN:
        raise HTTPException(status_code=501, detail="baza nie jest skonfigurowana (etap 1)")


def db_connect():
    # Nowe połączenie na każde żądanie (zamiast puli połączeń). Pula ma własne
    # mechanizmy ponawiania z narastającym opóźnieniem (backoff), które
    # wydłużałyby i zaszumiały pomiar czasu przełączenia - tu chcemy mierzyć
    # zachowanie samej infrastruktury. Limit czasu połączenia jest w DB_DSN.
    # Koszt: gdy baza jest na innym węźle, ~6 wymian przez sieć na żądanie (TCP, SSLRequest, 3 x SCRAM,
    # zapytanie) - zmierzone w E10.
    return psycopg.connect(DB_DSN, autocommit=True)


def db_error(exc):
    return HTTPException(status_code=503, detail=f"db: {type(exc).__name__}")


@app.get("/health")
async def health():
    return {"status": "ok", "node": NODE, "site": SITE}


@app.get("/ready")
def ready():
    require_db()
    try:
        with db_connect() as conn:
            conn.execute("SELECT 1")
    except psycopg.Error as exc:
        raise db_error(exc)
    return {"status": "ready", "node": NODE, "site": SITE}


@app.get("/api/info")
async def info():
    return {"node": NODE, "site": SITE, "ts": time.time()}


@app.get("/api/read")
def read():
    require_db()
    try:
        with db_connect() as conn:
            db_addr, in_recovery = conn.execute(
                "SELECT host(inet_server_addr()), pg_is_in_recovery()"
            ).fetchone()
    except psycopg.Error as exc:
        raise db_error(exc)
    return {
        "node": NODE,
        "site": SITE,
        "db": db_addr,
        "db_role": "replica" if in_recovery else "primary",
    }


class WriteRequest(BaseModel):
    run_id: str
    seq: int
    client_ts: float


@app.post("/api/write")
def write(req: WriteRequest):
    require_db()
    try:
        with db_connect() as conn:
            row = conn.execute(
                """
                INSERT INTO probe_writes (run_id, seq, client_ts, app_node, db_node)
                VALUES (%s, %s, %s, %s, host(inet_server_addr()))
                ON CONFLICT (run_id, seq) DO NOTHING
                RETURNING db_node
                """,
                (req.run_id, req.seq, req.client_ts, NODE),
            ).fetchone()
    except psycopg.Error as exc:
        raise db_error(exc)
    # Odpowiedź 200 = zapis potwierdzony (COMMIT). Prober liczy takie zapisy
    # jako "potwierdzone"; po awarii sprawdzamy, czy wszystkie przetrwały.
    return {"ok": True, "node": NODE, "site": SITE, "db": row[0] if row else None}

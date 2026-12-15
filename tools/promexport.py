#!/usr/bin/env python3
"""
Eksport danych monitoringu z Prometheusa na OPS - przed `terraform destroy` (dane Prometheusa istnieją
tylko na OPS i znikają razem z nim). Uruchamia go scripts/pull-results.sh, wynik trafia do results/ razem
z przebiegami.

Zapisuje wybrane serie za całe okno sesji (od startu OPS do teraz) z krokiem 5 s (= scrape_interval):
po jednym pliku <nazwa>.json.gz na metrykę + index.json (okno, wyrażenia PromQL, wersja Prometheusa).
Dane służą do kontroli warunków pomiaru (zagrożenia dla trafności), nie do pomiaru RTO/RPO - próbkowanie
5 s jest za rzadkie przy zjawiskach trwających 1-2 s.
Analiza: analysis/analyze.py warunki results/

  /opt/lab/venv/bin/python /opt/lab/promexport.py /root/results/_monitoring/<czas>
"""
import argparse
import gzip
import json
import sys
import time
from pathlib import Path

import httpx

PROM = "http://127.0.0.1:9090"
STEP = 5            # s - jak scrape_interval w prometheus.yml
# Okno eksportu dzielimy na zapytania po 6 h: przy kroku 5 s to 4320 punktów na serię, poniżej limitu
# Prometheusa (11 000 punktów na serię w jednym zapytaniu).
CHUNK = 6 * 3600    # s
QUERIES = {
    # steal: czas, w którym vCPU tej maszyny był gotowy do pracy, ale hiperwizor wykonywał inną maszynę
    # (cx23 = współdzielone vCPU) - miara rywalizacji o fizyczny procesor
    "cpu_steal": 'avg by (instance) (rate(node_cpu_seconds_total{mode="steal"}[30s]))',
    "cpu_busy": 'avg by (instance) (1 - rate(node_cpu_seconds_total{mode="idle"}[30s]))',
    "cpu_busy_max_core": 'max by (instance) (1 - rate(node_cpu_seconds_total{mode="idle"}[30s]))',
    "cpu_iowait": 'avg by (instance) (rate(node_cpu_seconds_total{mode="iowait"}[30s]))',
    "load1": "node_load1",
    "procs_running": "node_procs_running",
    "mem_available_ratio": "node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes",
    # PSI: udział czasu, w którym zadania czekały na CPU / dysk / pamięć (gdy jądro to udostępnia)
    "psi_cpu": "rate(node_pressure_cpu_waiting_seconds_total[30s])",
    "psi_io": "rate(node_pressure_io_waiting_seconds_total[30s])",
    "psi_memory": "rate(node_pressure_memory_waiting_seconds_total[30s])",
    "disk_write_latency_s": ("sum by (instance) (rate(node_disk_write_time_seconds_total[30s])) / "
                             "sum by (instance) (rate(node_disk_writes_completed_total[30s]))"),
    "disk_busy": "max by (instance) (rate(node_disk_io_time_seconds_total[30s]))",
    "tcp_retrans_per_s": "rate(node_netstat_Tcp_RetransSegs[30s])",
    "net_drops_per_s": ("sum by (instance) (rate(node_network_receive_drop_total[30s]) "
                        "+ rate(node_network_transmit_drop_total[30s]))"),
    "ntp_offset_s": "node_timex_offset_seconds",
    "patroni_primary": "patroni_primary",
    "patroni_sync_standby": "patroni_sync_standby",
    "patroni_timeline": "patroni_postgres_timeline",
    "patroni_xlog_location": "patroni_xlog_location",
    "patroni_xlog_received_location": "patroni_xlog_received_location",
    "probe_success": "probe_success",
    "up": "up",
}


def query_range(client, expr, start, end):
    """Seria z całego okna, w kawałkach po CHUNK; serie z kawałków łączone po etykietach."""
    series = {}
    t = start
    while t <= end:
        t_end = min(t + CHUNK, end)
        r = client.get(f"{PROM}/api/v1/query_range",
                       params={"query": expr, "start": t, "end": t_end, "step": STEP})
        r.raise_for_status()
        body = r.json()
        if body.get("status") != "success":
            raise RuntimeError(body.get("error", body))
        for s in body["data"]["result"]:
            key = json.dumps(s["metric"], sort_keys=True)
            series.setdefault(key, {"metric": s["metric"], "values": []})["values"].extend(s["values"])
        t = t_end + STEP  # następny kawałek bez powtórzenia punktu granicznego
    return list(series.values())


def main():
    p = argparse.ArgumentParser(description="Eksport serii Prometheusa (kontrola warunków pomiaru)")
    p.add_argument("out", help="katalog wyjściowy, np. /root/results/_monitoring/<czas>")
    p.add_argument("--start", type=float, help="początek okna (epoch); domyślnie start systemu OPS")
    args = p.parse_args()
    end = time.time()
    if args.start is None:
        uptime = float(Path("/proc/uptime").read_text().split()[0])
        args.start = end - uptime
    start = float(int(args.start // STEP) * STEP)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    index = {"prometheus": PROM, "start": start, "end": end, "step": STEP, "queries": QUERIES,
             "series": {}, "errors": {}}
    with httpx.Client(timeout=60) as client:
        try:
            index["buildinfo"] = client.get(f"{PROM}/api/v1/status/buildinfo").json().get("data")
        except (httpx.HTTPError, ValueError) as exc:
            raise SystemExit(f"promexport: Prometheus nie odpowiada ({exc})")
        for name, expr in QUERIES.items():
            try:
                series = query_range(client, expr, start, end)
            except (httpx.HTTPError, RuntimeError, ValueError) as exc:
                index["errors"][name] = str(exc)[:300]
                continue
            body = {"name": name, "expr": expr, "step": STEP, "start": start, "end": end, "series": series}
            (out / f"{name}.json.gz").write_bytes(gzip.compress(json.dumps(body).encode()))
            index["series"][name] = len(series)
    (out / "index.json").write_text(json.dumps(index, indent=2), encoding="utf-8")
    hours = (end - start) / 3600
    print(f"promexport: {len(index['series'])} metryk, okno {hours:.1f} h -> {out}"
          + (f"; błędy: {sorted(index['errors'])}" if index["errors"] else ""))
    if not index["series"]:
        sys.exit(1)


if __name__ == "__main__":
    main()

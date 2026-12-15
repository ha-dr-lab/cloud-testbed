#!/usr/bin/env bash
# E5: odtworzenie środowiska z kodu, od zera (terraform apply + push-tools + gotowość) -> results/e5/<czas UTC>.json
# (+ surowe dane w results/e5/<czas UTC>/); zestawienie: analyze.py e5 results/. Dwa punkty końcowe:
#  - produkcja (prod_ready_s): przez publiczny adres LB odpowiedziały WSZYSTKIE węzły (etap 1: /api/info,
#    etap 2+: /api/read z db_role = primary); sprawdzane z tego komputera (ten sam zegar co start) od końca apply;
#  - całe stanowisko (total_s): `lab status` = OK, razem z OPS (monitoring, runner); push-tools to stały krok
#    procedury (narzędzia nie mieszczą się w user_data).
# Rozbicie: z wyjścia apply zapisywane są tylko wiersze postępu (adres zasobu i czas, bez wartości z planu);
# wyjścia `lab status` (aplikacje i cele LB według API) z czasem; po STAN OK odczyt przez SSH z każdej maszyny
# (węzły, OPS, na etapie 3 także pitr i dr1): start systemu, etapy i najdłuższe moduły cloud-init, start usług -
# względem startu pomiaru - oraz szybkość CPU hosta (ten sam typ serwera trafia na hosty o różnej wydajności).
# Zegar pomiaru: monotoniczny (/proc/uptime = CLOCK_BOOTTIME, 10 ms), bo zegar systemowy WSL bywa cofany skokiem
# (zaobserwowane ok. 2,5 s co ~30 s). Po uśpieniu laptopa jądro WSL potrafi też źle przeliczać TSC i zegar chodzi
# za szybko (zaobserwowane +8%), dlatego na starcie i na końcu jest pytanie o czas do serwera NTP (jak systemowy
# timesyncd, tylko odczyt): z tych dwóch par wychodzi tempo zegara pomiaru i nim przeliczane są wszystkie
# odcinki (kontrola: zegary węzłów z odpowiedzi /api/info i z odczytu SSH).
# Zmienia stan chmury (apply -auto-approve): uruchamia użytkownik, po ręcznym `terraform plan` (przewidywanie
# liczby zasobów). STAN OK sprawdzany co 5 s (rozdzielczość ~5 s, jak w ręcznych pomiarach).
# Podsumowanie liczy się z samych plików w katalogu surowych danych (czasy pomiaru w meta.json), więc można je
# powtórzyć bez chmury: ./scripts/e5.sh --recompute results/e5/<czas UTC> (nadpisuje <czas UTC>.json, a pierwszą
# wersję raz zachowuje jako <czas UTC>.json.v1).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
tf_out() { terraform -chdir=infra output -json "$1"; }
mono() { local up _; read -r up _ </proc/uptime; echo "$up"; }

# Podsumowanie z katalogu surowych danych ($1) -> $1.json; $2 (opcjonalnie, JSON) - opis ponownego przeliczenia.
summarize() {
  python3 - "$@" <<'PY'
import json
import re
import statistics
import sys
from pathlib import Path

raw = Path(sys.argv[1])
meta = json.loads((raw / "meta.json").read_text(encoding="utf-8"))
t0, t1, t2, t3 = (float(meta[k]) for k in ("t0", "t1", "t2", "t3"))


def rows(name):
    p = raw / name
    return [r for r in p.read_text(encoding="utf-8").split("\n") if r] if p.exists() else []


def load_probe():
    p = raw / "lb.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def clock_rate():
    """Tempo zegara pomiaru: sekundy zegara WSL na sekundę czasu NTP (pierwsza i ostatnia para); kontrola: to samo
    z zegarów węzłów (pierwsza odpowiedź przez LB i odczyt SSH, odstęp kilkadziesiąt sekund)."""
    info = {"rate": 1.0, "source": "brak odniesienia - czasy bez poprawki"}
    ref = [r.split("\t") for r in rows("clock.tsv")]
    if len(ref) >= 2:
        (a0, b0, n0), (a1, b1, n1) = ([float(v) for v in r[:3]] for r in (ref[0], ref[-1]))
        info.update(rate=((a1 + b1) / 2 - (a0 + b0) / 2) / (n1 - n0), source=f"NTP {ref[0][3]}",
                    ntp_rtt_ms=[round((b0 - a0) * 1000, 1), round((b1 - a1) * 1000, 1)])
    probe, nodes = load_probe(), {}
    for row in rows("machines.tsv"):
        f = row.split("\t", 5)
        try:
            d = json.loads(f[5])
            mono_span = (float(f[1]) + float(f[2])) / 2 - (t0 + probe["first_seen_s"][f[0]])
            nodes[f[0]] = round(mono_span / (d["now"] - probe["first_seen_ts"][f[0]]), 4)
        except Exception:   # maszyna bez odpowiedzi przez LB albo bez odczytu SSH - bez kontroli
            continue
    info["rate_nodes"] = nodes
    if info["source"].startswith("brak") and nodes:
        info.update(rate=statistics.median(nodes.values()), source="zegary węzłów")
    if not 0.5 < info["rate"] < 2:
        info.update(rate=1.0, source=f"odrzucone tempo {info['rate']:.4f} - czasy bez poprawki")
    return info


try:
    clock = clock_rate()
except Exception as exc:
    clock = {"rate": 1.0, "source": f"błąd: {exc!r} - czasy bez poprawki"}
k = clock["rate"]


def rel(mono):
    """Chwila zegara pomiaru -> sekundy (po poprawce tempa) od startu."""
    return round((mono - t0) / k, 1)


out = {"t_start": meta["t_start"], "apply_s": rel(t1), "push_tools_s": round((t2 - t1) / k, 1),
       "ready_s": round((t3 - t2) / k, 1), "total_s": rel(t3), "prod_first_s": None, "prod_ready_s": None,
       "prod_first_censored": None, "prod_ready_censored": None, "resources": meta["resources"],
       "stage": meta["stage"], "commit": meta["commit"], "uncommitted_files": meta["uncommitted_files"],
       "terraform": meta["terraform"], "raw": str(raw), "clock": clock, "uncorrected_total_s": round(t3 - t0, 1)}
# Skąd liczby: czasy pomiaru odtworzone później (t_recovered w meta.json) i ponowne przeliczenie (--recompute).
if "t_recovered" in meta:
    out["t_recovered"] = meta["t_recovered"]
if len(sys.argv) > 2:
    out["recomputed"] = json.loads(sys.argv[2])


def machine(row):
    """Odczyt jednej maszyny: chwile z jej zegara przeliczone na zegar pomiaru, względem startu."""
    _, before, after, wall_before, wall_after, remote = (row.split("\t", 5) + [""] * 5)[:6]
    if not remote.strip():
        return {"error": "brak odczytu przez SSH"}
    d = json.loads(remote)
    mid = (float(before) + float(after)) / 2

    def at(t):   # chwila maszyny: tyle sekund (jej zegar) przed chwilą odczytu
        return None if t is None else round((mid - t0) / k - (d["now"] - t), 1)

    def stage_at(v):   # status.json cloud-init: sekundy od startu maszyny (powyżej 1e9 - już czas epoki)
        return at(None if v is None else v if v > 1e9 else d["boot"] + v)

    stages = {name: {"start_s": stage_at(v["start"]), "done_s": stage_at(v["finished"]), "errors": v["errors"]}
              for name, v in d.get("cloud_init", {}).items()}
    offset = d["now"] - (float(wall_before) + float(wall_after)) / 2   # tylko informacja: zegar maszyny - WSL
    # Skok zegara systemowego WSL w trakcie wywołania (przedział ścienny inny niż monotoniczny) psuje tę różnicę.
    step = (float(wall_after) - float(wall_before)) - (float(after) - float(before))
    m = {"clock_offset_s": round(offset, 3) if abs(step) < 0.05 else None,
         "clock_err_s": round((float(after) - float(before)) / 2 / k, 3),
         "boot_s": at(d["boot"]), "cloud_init_done_s": (stages.get("modules-final") or {}).get("done_s"),
         "cloud_init": stages, "units_s": {u: at(t) for u, t in d["units"].items()},
         "modules": [{"name": x["name"], "start_s": at(x["start"]), "s": round(x["finished"] - x["start"], 1),
                      "result": x["result"]} for x in d["modules"]]}
    m.update({key: d[key] for key in ("cloud_init_error", "modules_error") if key in d})
    if abs(step) >= 0.05:
        m["wsl_clock_step_s"] = round(step, 3)
    return m


def decompose():
    # Produkcja przez LB (lb_probe: surowe, bez poprawki tempa). "censored" = węzeł(y) odpowiadały już w pierwszej
    # rundzie, czyli były gotowe wcześniej (wartość to górna granica).
    probe = out["lb_probe"] = load_probe()
    seen = out["lb_first_seen_s"] = {n: round(v / k, 2) for n, v in (probe.get("first_seen_s") or {}).items()}
    if seen:
        out["prod_first_s"] = min(seen.values())
        out["prod_first_censored"] = bool(probe["first_poll_nodes"])
    if probe.get("complete"):
        out["prod_ready_s"] = max(seen.values())
        out["prod_ready_censored"] = set(probe["first_poll_nodes"]) == set(seen)

    # Zasoby z apply: start ("Creating..."/"Reading...") i koniec; tf = czas według Terraforma (zegar WSL, bez
    # poprawki tempa).
    ansi = re.compile(r"\x1b\[[0-9;]*m")
    line_re = re.compile(r"^(\S+): (?:Creating\.\.\.|Reading\.\.\.|(?:Creation|Read) complete after (\S+))")
    resources = {}
    for row in rows("apply.log"):
        ts, line = row.split("\t", 1)
        hit = line_re.match(ansi.sub("", line))
        if hit:
            r = resources.setdefault(hit[1], {"resource": hit[1]})
            if hit[2]:
                r.update(done_s=rel(float(ts)), tf=hit[2])
            else:
                r["start_s"] = rel(float(ts))
    out["apply_resources"] = sorted(resources.values(), key=lambda r: r.get("start_s", r.get("done_s", 0)))

    # `lab status` co ~5 s od końca push-tools; z niego pierwsza chwila "healthy" każdego celu według API LB.
    out["status_log"], out["lb_api_healthy_s"] = [], {}
    for row in rows("status.log"):
        ts, text = row.split("\t", 1)
        t = rel(float(ts))
        lines = [x.strip() for x in text.split("\x1f") if x.strip()]
        out["status_log"].append({"t_s": t, "lines": lines})
        for x in lines:
            hit = re.fullmatch(r"cel LB (\S+): healthy", x)
            if hit:
                out["lb_api_healthy_s"].setdefault(hit[1], t)

    out["machines"] = {}
    for row in rows("machines.tsv"):
        name = row.split("\t", 1)[0]
        try:
            out["machines"][name] = machine(row)
        except Exception as exc:   # zły odczyt jednej maszyny nie przerywa pozostałych
            out["machines"][name] = {"error": f"nieprawidłowy odczyt: {exc!r}"}
    # Szybkość hosta (cpu.tsv; brak w pomiarach sprzed tej wersji): czas liczenia [s], model, BogoMIPS.
    for row in rows("cpu.tsv"):
        name, _, text = row.partition("\t")
        try:
            cpu = json.loads(text) if text.strip() else None
        except ValueError as exc:
            cpu = {"error": repr(exc)}
        out["machines"].setdefault(name, {"error": "brak odczytu przez SSH"})["cpu"] = cpu


# Błąd w rozbiciu nie może zgubić głównych czasów (surowe dane zostają w katalogu pomiaru: --recompute).
try:
    decompose()
except Exception as exc:
    out["decompose_error"] = repr(exc)
path = raw.parent / f"{raw.name}.json"
with open(path, "w", encoding="utf-8") as fh:
    json.dump(out, fh, indent=2)
total = round(out["total_s"])
print(f"\nE5: apply {out['apply_s']} s + push-tools {out['push_tools_s']} s + do STAN OK {out['ready_s']} s"
      f" = {out['total_s']} s ({total // 60} min {total % 60} s), zasobów {out['resources']} -> {path}")
print(f"  zegar pomiaru: tempo {k:.4f} ({clock['source']}; kontrola z węzłów: {clock.get('rate_nodes')}),"
      f" bez poprawki razem {out['uncorrected_total_s']} s")
if "decompose_error" in out:
    print(f"  UWAGA: rozbicie nie powiodło się ({out['decompose_error']}) - surowe dane w {raw}")
probe, healthy = out.get("lb_probe") or {}, out.get("lb_api_healthy_s") or {}
seen = out.get("lb_first_seen_s") or {}
if out["prod_ready_s"] is not None:
    note = " (gotowe już w pierwszej rundzie - górna granica)" if out["prod_ready_censored"] else ""
    print(f"  produkcja przez LB ({probe['endpoint']}): pierwszy węzeł {out['prod_first_s']} s,"
          f" wszystkie {out['prod_ready_s']} s{note}")
else:
    print(f"  UWAGA: produkcja przez LB nie potwierdzona (widziane węzły: {sorted(seen)}; błędy: "
          f"{probe.get('errors')}) - prod_ready_s = null")
for name, m in (out.get("machines") or {}).items():
    if "error" in m:
        print(f"  {name}: {m['error']}")
        continue
    app, compute = m["units_s"].get("app"), (m.get("cpu") or {}).get("compute_s")
    print(f"  {name}: start systemu {m['boot_s']} s, koniec cloud-init {m['cloud_init_done_s']} s"
          + (f", aplikacja {app} s" if app is not None else "")
          + (f", przez LB {seen[name]} s" if name in seen else "")
          + (f", healthy wg API {healthy[name]} s" if name in healthy else "")
          + (f", CPU {min(compute):.2f} s" if compute else "")
          + (f" (zegar {m['clock_offset_s']:+.3f} ± {m['clock_err_s']:.3f} s)" if m["clock_offset_s"] is not None
             else f" (zegar: skok zegara WSL {m['wsl_clock_step_s']:+.3f} s w trakcie odczytu)"))
PY
}

if [ "${1:-}" = "--recompute" ]; then
  raw="${2:-}"
  raw="${raw%/}"
  if [ -z "$raw" ] || [ ! -f "$raw/meta.json" ]; then
    echo "Brak '$raw/meta.json'. Użycie: $0 --recompute results/e5/<czas UTC> (pomiar sprzed zapisu meta.json:" \
      "najpierw odtworzyć czasy t0-t3)." >&2
    exit 1
  fi
  # Pierwsza wersja wyniku zostaje raz, jako .json.v1 (analiza bierze tylko e5/*.json).
  if [ -f "$raw.json" ] && [ ! -f "$raw.json.v1" ]; then
    cp -p "$raw.json" "$raw.json.v1"
  fi
  summarize "$raw" "$(jq -nc --arg commit "$(git rev-parse --short HEAD)" \
    --argjson uncommitted_files "$(git status --porcelain --untracked-files=no | wc -l)" \
    --arg utc "$(date -u +%Y-%m-%dT%H:%M:%SZ)" '$ARGS.named')"
  exit 0
fi

# Brak pliku stanu = brak zasobów (bez `|| true` pipefail kończyłby skrypt po cichu).
left="$( { terraform -chdir=infra state list 2>/dev/null || true; } | wc -l)"
if [ "$left" -ne 0 ]; then
  echo "E5 mierzymy od zera, a w stanie Terraforma jest $left zasobów (najpierw terraform destroy)." >&2
  exit 1
fi
stamp="$(date -u +%Y%m%d-%H%M%S)"
raw="results/e5/$stamp"   # surowe dane: ponowna analiza bez powtarzania pomiaru
mkdir -p "$raw"
probe_pid=""
trap 'if [ -n "$probe_pid" ]; then kill "$probe_pid" 2>/dev/null || true; fi' EXIT

# Para (zegar pomiaru przed/po, czas NTP) z najkrótszej z 3 wymian; bez odpowiedzi serwera - brak wiersza.
clock_ref() {
  python3 - "${E5_NTP:-ntp.ubuntu.com}" >>"$raw/clock.tsv" 2>/dev/null <<'PY' || true
import socket
import struct
import sys
import time

server = sys.argv[1]
addr = socket.getaddrinfo(server, 123, socket.AF_INET, socket.SOCK_DGRAM)[0][4]
best = None
for _ in range(3):
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(2)
            a = time.clock_gettime(time.CLOCK_BOOTTIME)
            s.sendto(b"\x1b" + 47 * b"\0", addr)   # NTP v3, tryb klienta
            data = s.recv(512)
            b = time.clock_gettime(time.CLOCK_BOOTTIME)
    except OSError:
        continue
    sec, frac = struct.unpack("!II", data[40:48])   # chwila wysłania odpowiedzi przez serwer
    if best is None or b - a < best[1] - best[0]:
        best = (a, b, sec - 2208988800 + frac / 2**32)
if best:
    print(f"{best[0]:.6f}\t{best[1]:.6f}\t{best[2]:.6f}\t{server}")
PY
}

# Sprawdzanie produkcji przez LB (w tle): rundy co ~1 s, w każdej do 2 x liczba węzłów zapytań, każde nowym
# połączeniem - round-robin LB trafia wtedy w każdy zdrowy cel. Wynik zapisywany po każdej rundzie.
start_lb_probe() {
  (
    ENDPOINT=/api/info
    if [ "$(tf_out stage | jq -r .db)" = true ]; then ENDPOINT=/api/read; fi
    LB="$(tf_out lb_ip | jq -r .)"
    NODES="$(tf_out node_public_ips | jq -r 'keys | join(",")')"
    export ENDPOINT LB NODES T0="$t0" OUT="$raw/lb.json"
    # exec: proces w tle to sam Python, więc kill z głównego skryptu zatrzymuje właśnie jego.
    exec python3 - <<'PY'
import json
import os
import time
import urllib.error
import urllib.request


def clock():   # ten sam zegar co mono() w skrypcie
    return time.clock_gettime(time.CLOCK_BOOTTIME)


e = os.environ
t0, nodes = float(e["T0"]), set(e["NODES"].split(","))
url = f"http://{e['LB']}{e['ENDPOINT']}"
primary = e["ENDPOINT"] == "/api/read"   # etap 2+: węzeł liczy się dopiero z pełną ścieżką do primary
# Czasy względem startu w zegarze pomiaru BEZ poprawki tempa (przelicza je podsumowanie); first_seen_ts = zegar
# węzła z tej samej odpowiedzi (kontrola tempa).
res = {"endpoint": e["ENDPOINT"], "start_s": round(clock() - t0, 2), "polls": 0, "requests": 0,
       "errors": {}, "first_seen_s": {}, "first_seen_ts": {}, "first_poll_nodes": [], "complete": False}
deadline = clock() + 1800
while not res["complete"] and clock() < deadline:
    begin = clock()
    res["polls"] += 1
    for _ in range(2 * len(nodes)):
        res["requests"] += 1
        err, no_answer = None, False
        try:
            with urllib.request.urlopen(url, timeout=1) as r:
                body = json.load(r)
            if primary and body.get("db_role") != "primary":
                err = f"db_role {body.get('db_role')}"
            elif body["node"] not in res["first_seen_s"]:
                res["first_seen_s"][body["node"]] = round(clock() - t0, 3)
                if "ts" in body:
                    res["first_seen_ts"][body["node"]] = body["ts"]
        except urllib.error.HTTPError as exc:   # odpowiedź z kodem błędu, np. 503 (LB bez zdrowych celów)
            err = f"HTTP {exc.code}"
        except Exception as exc:   # brak połączenia, limit czasu, zerwane połączenie, zła odpowiedź
            reason = getattr(exc, "reason", exc)
            err, no_answer = (reason if isinstance(reason, str) else type(reason).__name__), True
        if err:
            res["errors"][err] = res["errors"].get(err, 0) + 1
        res["complete"] = nodes <= set(res["first_seen_s"])
        # Bez odpowiedzi kolejne zapytania tej rundy też by czekały - następna runda zgodnie z planem.
        if res["complete"] or no_answer:
            break
    if res["polls"] == 1:
        res["first_poll_nodes"] = sorted(res["first_seen_s"])
    with open(e["OUT"] + ".tmp", "w", encoding="utf-8") as fh:
        json.dump(res, fh)
    os.replace(e["OUT"] + ".tmp", e["OUT"])
    time.sleep(max(0.0, 1.0 - (clock() - begin)))
PY
  ) &
  probe_pid=$!
}

# Odczyt z maszyny po STAN OK (same odczyty, zegar maszyny): start jądra, etapy cloud-init (status.json),
# moduły cloud-init dłuższe niż 1 s (apt, runcmd...) i chwile wejścia usług w stan active. Każda część
# osobno: błąd jednej nie gubi pozostałych.
cat >"$raw/remote.py" <<'PY'
import json
import subprocess
import time

now = time.time()
mono = time.clock_gettime(time.CLOCK_MONOTONIC)
out = {"now": now, "boot": now - time.clock_gettime(time.CLOCK_BOOTTIME), "units": {}, "modules": []}
try:
    with open("/var/lib/cloud/data/status.json", encoding="utf-8") as fh:
        v1 = json.load(fh)["v1"]
    out["cloud_init"] = {k: {"start": v.get("start"), "finished": v.get("finished"),
                             "errors": len(v.get("errors") or [])}
                         for k, v in v1.items() if isinstance(v, dict) and "start" in v}
except Exception as exc:
    out["cloud_init_error"] = repr(exc)
for unit in ("app", "etcd", "patroni", "haproxy", "docker"):
    try:
        v = subprocess.run(["systemctl", "show", unit, "-p", "ActiveEnterTimestampMonotonic", "--value"],
                           capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception:
        continue
    if v.isdigit() and int(v) > 0:   # 0 = usługi nie ma albo nie wystartowała
        out["units"][unit] = now - (mono - int(v) / 1e6)
try:
    events = json.loads(subprocess.run(["cloud-init", "analyze", "dump"], capture_output=True, text=True,
                                       timeout=120).stdout)
    starts = {}
    for ev in events:
        if ev.get("event_type") == "start":
            starts[ev["name"]] = ev["timestamp"]
        elif ev.get("event_type") == "finish" and ev.get("name") in starts:
            begin = starts.pop(ev["name"])
            if ev["timestamp"] - begin >= 1.0:
                out["modules"].append({"name": ev["name"], "start": begin, "finished": ev["timestamp"],
                                       "result": ev.get("result")})
except Exception as exc:
    out["modules_error"] = repr(exc)
print(json.dumps(out))
PY

# Szybkość hosta: czas czystego liczenia w Pythonie (2 próby) oraz model i BogoMIPS procesora. Osobne wywołanie po
# odczycie wyżej, żeby go nie wydłużać - od długości tamtego wywołania zależy dopasowanie zegarów.
cat >"$raw/cpu.py" <<'PY'
import json
import time

out = {}
with open("/proc/cpuinfo", encoding="utf-8") as fh:
    for line in fh:
        key, _, value = line.partition(":")
        key = key.strip().replace(" ", "_")
        if key in ("model_name", "bogomips") and key not in out:
            out[key] = value.strip()
out["compute_s"] = []
for _ in range(2):
    t = time.perf_counter()
    sum(i * i for i in range(5_000_000))
    out["compute_s"].append(round(time.perf_counter() - t, 3))
print(json.dumps(out))
PY

clock_ref
t_start="$(date +%s.%N)"
t0="$(mono)"
# Na ekran całe wyjście apply bez zmian; do pliku tylko wiersze postępu zasobów (bez wcięcia, więc nie z planu)
# ze znacznikiem czasu.
progress='^[^ ]+: (Creating\.\.\.|Creation complete after|Reading\.\.\.|Read complete after)'
terraform -chdir=infra apply -auto-approve | while IFS= read -r line || [ -n "$line" ]; do
  printf '%s\n' "$line"
  if [[ "$line" =~ $progress ]]; then
    printf '%s\t%s\n' "$(mono)" "$line" >>"$raw/apply.log"
  fi
done
t1="$(mono)"
start_lb_probe
./scripts/push-tools.sh
t2="$(mono)"
deadline=$(( $(date +%s) + 1800 ))
while :; do
  # Każde wyjście trafia do dziennika: wiersze rozdzielone \x1f, bez \r (ssh -t z terminalem daje \r\n).
  st="$(./scripts/lab.sh status 2>/dev/null || true)"
  st="${st//$'\r'/}"
  printf '%s\t%s\n' "$(mono)" "${st//$'\n'/$'\x1f'}" >>"$raw/status.log"
  if grep -q "STAN: OK" <<<"$st"; then
    break
  fi
  if [ "$(date +%s)" -ge "$deadline" ]; then
    echo "Brak 'STAN: OK' po 30 min od push-tools - pomiar E5 przerwany (sprawdź ./scripts/lab.sh status)." >&2
    exit 1
  fi
  sleep 5
done
t3="$(mono)"
# Produkcja odpowiada zwykle przed STAN OK; jeśli nie - czekamy na nią jeszcze do 5 min.
for _ in $(seq 1 300); do
  kill -0 "$probe_pid" 2>/dev/null || break
  sleep 1
done
kill "$probe_pid" 2>/dev/null || true
wait "$probe_pid" 2>/dev/null || true
probe_pid=""

# Rozbicie: chwila "teraz" maszyny odpowiada środkowi przedziału [przed, po] wywołania SSH (niepewność: połowa
# przedziału); wcześniejsze chwile maszyny - tyle samo sekund wcześniej. Czas systemowy przed i po tylko do
# informacji o różnicy zegarów. Z odpowiedzi ostatni wiersz (JSON): jeden wiersz dziennika = jedna maszyna.
source scripts/common.sh
# Serwery pomocnicze (pitr, dr1) tylko, jeśli istnieją: wyjście Terraforma to wtedy null.
aux() { tf_out "$1" 2>/dev/null || echo null; }
machines="$(tf_out node_public_ips | jq -c --arg ops "$OPS_IP" --argjson pitr "$(aux pitr_ip)" \
  --argjson dr1 "$(aux dr_ip)" '. + {ops: $ops, pitr: $pitr, dr1: $dr1} | with_entries(select(.value != null))')"
for name in $(jq -r 'keys[]' <<<"$machines"); do
  ip="$(jq -r --arg n "$name" '.[$n]' <<<"$machines")"
  wall_before="$(date +%s.%N)"
  before="$(mono)"
  remote="$( { timeout 180 ssh "${SSH_OPTS[@]}" -o ConnectTimeout=10 -o BatchMode=yes "root@$ip" python3 - \
    <"$raw/remote.py" 2>/dev/null || true; } | tail -n 1)"
  after="$(mono)"
  wall_after="$(date +%s.%N)"
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$before" "$after" "$wall_before" "$wall_after" "$remote" \
    >>"$raw/machines.tsv"
  cpu="$( { timeout 60 ssh "${SSH_OPTS[@]}" -o ConnectTimeout=10 -o BatchMode=yes "root@$ip" python3 - \
    <"$raw/cpu.py" 2>/dev/null || true; } | tail -n 1)"
  printf '%s\t%s\n' "$name" "$cpu" >>"$raw/cpu.tsv"
done
clock_ref

# Czasy i opis pomiaru do meta.json: podsumowanie bierze wszystko z plików w $raw.
jq -n --arg stamp "$stamp" --argjson t_start "$t_start" --argjson t0 "$t0" --argjson t1 "$t1" --argjson t2 "$t2" \
  --argjson t3 "$t3" --argjson resources "$(terraform -chdir=infra state list | wc -l)" \
  --argjson stage "$(tf_out stage)" --arg commit "$(git rev-parse --short HEAD)" \
  --argjson uncommitted_files "$(git status --porcelain --untracked-files=no | wc -l)" \
  --arg terraform "$(terraform version | head -n 1)" '$ARGS.named' >"$raw/meta.json"
summarize "$raw"

#!/usr/bin/env python3
"""
Runner eksperymentów HA/DR - uruchamiany na węźle OPS (na OPS dostępny jako polecenie `lab`).

Każdy przebieg ma ten sam schemat, dzięki czemu wyniki są porównywalne:
  1) baseline - ruch bez awarii (punkt odniesienia),
  2) inject   - wstrzyknięcie awarii (znacznik czasu w events.csv),
  3) observe  - obserwacja reakcji systemu (wykrycie, przełączenie),
  4) recover  - naprawa (jeśli scenariusz jej wymaga),
  5) after    - ruch po powrocie systemu do pełnej sprawności.
W tle działa "obserwator": co ~0,5 s sprawdza stan systemu i zapisuje ZMIANY
(zdrowie celów LB, lider Patroni, dostępność aplikacji na każdym węźle).

Wyniki: $LAB_RESULTS_DIR/<scenariusz>/<RRRRMMDD-GGMMSS>/
  probe.csv   - każde żądanie probera,
  events.csv  - zdarzenia (awaria, naprawa, obserwacje),
  meta.json   - parametry przebiegu (w tym konfiguracja LB i Patroni w chwili testu),
  verify.json - tylko tryb write: weryfikacja utraconych potwierdzonych zapisów,
  pitr.json, deleted.csv - tylko E12 (`lab pitr`): przebieg odtworzenia i lista usuniętych wierszy,
  dr.json, probe_dr.csv  - tylko E13 (`lab dr`): fazy przełączenia regionu i ruch do regionu B,
  restore.json, probe_dr.csv - tylko E14 (`lab restore`): fazy tworzenia serwera w regionie B i odtworzenia
                z kopii oraz ruch do regionu B,
  repl.json, probe_db.csv, verify_db.json - tylko E10 (`lab repl`): migawki pg_stat_replication, zapis
                prosto do bazy przez stałe połączenia (prober w trybie pg) i jego weryfikacja.
E4 (`lab lb run`): zwykły przebieg scenariusza w $LAB_RESULTS_DIR/e4-lb/<czas>/, przy health checku LB ustawionym
przez runner (meta.json: part = "e4", lb_setting - żądane, lb_config - odczytane z API).
Na starcie serii: $LAB_RESULTS_DIR/_srodowisko/<czas>.json - odcisk środowiska (RTT, steal CPU, fsync).

Przykłady:
  lab list
  lab status
  lab run app-stop --reps 5
  lab run db-poweroff --reps 10            # scenariusze db-* domyślnie w trybie write
  lab run db-stop db-kill db-poweroff --reps 10 --seed 7   # seria: w każdej rundzie losowa kolejność
  lab inject node-isolate --target s2      # ręcznie, np. do pokazu na żywo
  lab pitr --reps 3                        # E12 (etap 3): DELETE bez WHERE -> PITR na serwerze pitr
  lab dr --reps 5                          # E13 (etap 3): awaria regionu A -> promocja rezerwy dr1
  lab restore --reps 3                     # E14 (etap 3): awaria regionu A -> serwer w regionie B od zera z kopii
  lab restore --cleanup                    # E14: usunięcie serwera pozostałego po przerwanym przebiegu
  lab repl latency --reps 5                # E10: koszt replikacji synchronicznej w czasie zapisu (netem)
  lab repl loss --reps 5                   # E10: twarda awaria lidera - utrata potwierdzonych zapisów
  lab repl stall --settings sync:hard --reps 5   # E10: awaria repliki synchronicznej - przerwa w zapisach
  lab repl clear                           # stan wyjściowy: bez netem, replikacja asynchroniczna
  lab lb run app-freeze --reps 5           # E4: 6 ustawień health checka LB x 5, losowa kolejność w rundzie
  lab lb run app-crash --settings 3/2,5/1,5/2 --reps 3   # E4: koszt agresywnych ustawień (wykluczenia)
  lab lb restore                           # E4: health check sprzed niedokończonej serii
  lab env                                  # odcisk środowiska (RTT między węzłami, steal CPU, fsync)
"""
import argparse
import csv
import hashlib
import json
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta, timezone
from pathlib import Path

import httpx

ENV_FILE = "/etc/lab.env"
PRIVATE_CIDR = "10.0.0.0/16"

# Odcięcie węzła od sieci prywatnej na {sec} s, z samoczynnym powrotem (nie da się
# "zgubić" węzła na zawsze). Polecenie idzie przez publiczny adres węzła, więc nasza
# sesja SSH nie jest blokowana. Blokada obejmuje też health checki LB (idą siecią prywatną).
# Nawiasy klamrowe sprawiają, że w tło idzie TYLKO zadanie przywracające (sesja SSH kończy się od razu).
ISOLATE = (
    "iptables -I INPUT -s {cidr} -j DROP && iptables -I OUTPUT -d {cidr} -j DROP && "
    "{{ nohup sh -c 'sleep {sec}; iptables -D INPUT -s {cidr} -j DROP; "
    "iptables -D OUTPUT -d {cidr} -j DROP' >/dev/null 2>&1 < /dev/null & }}"
)

SCENARIOS = {
    # ---- Etap 1: warstwa aplikacji + load balancer ----
    "app-stop": dict(
        desc="Łagodne zatrzymanie aplikacji na węźle (SIGTERM, bez restartu)",
        target="s1", inject=("ssh", "systemctl stop app"), recover=("ssh", "systemctl start app")),
    "app-crash": dict(
        desc="Awaria procesu aplikacji (SIGKILL) - systemd sam restartuje usługę po ~1 s",
        target="s1", inject=("ssh", "systemctl kill -s KILL app"), recover=None),
    "app-freeze": dict(
        desc="Zawieszenie procesu (SIGSTOP) - 'szara awaria': port otwarty, brak odpowiedzi",
        target="s1", inject=("ssh", "systemctl kill -s STOP app"),
        recover=("ssh", "systemctl kill -s CONT app")),
    "node-poweroff": dict(
        desc="Twarde wyłączenie maszyny przez API Hetznera (symulacja awarii sprzętu)",
        target="s1", inject=("api", "poweroff"), recover=("api", "poweron")),
    "node-isolate": dict(
        desc="Odcięcie węzła od sieci prywatnej (iptables), powrót po czasie obserwacji",
        target="s1", inject=("ssh", ISOLATE), recover=None),
    # ---- Etap 2: warstwa danych (cel wyznaczany dynamicznie) ----
    "db-switchover": dict(
        desc="Planowe przełączenie lidera (Patroni switchover) - punkt odniesienia",
        target="leader", inject=("switchover", None), recover=None),
    "db-stop": dict(
        desc="Łagodne zatrzymanie Patroni na liderze (oddaje blokadę lidera w etcd)",
        target="leader", inject=("ssh", "systemctl stop patroni"),
        recover=("ssh", "systemctl start patroni")),
    "db-kill": dict(
        desc="Awaria procesów Patroni + PostgreSQL na liderze (SIGKILL)",
        # SIGKILL dla WSZYSTKICH procesów usługi naraz przez cgroup.kill (jądro, cgroup v2), a nie
        # `systemctl kill`, który co drugi raz zwracał rc=1 ("Failed to send signal SIGKILL to auxiliary
        # processes: Invalid argument"), choć procesy zginęły - przebieg byłby fałszywie uznany za nieważny.
        target="leader",
        inject=("ssh", 'cg=$(systemctl show -P ControlGroup patroni) && test -n "$cg" '
                       '&& echo 1 > "/sys/fs/cgroup$cg/cgroup.kill"'),
        recover=("ssh", "systemctl start patroni")),
    "db-poweroff": dict(
        desc="Twarde wyłączenie maszyny, na której działa lider bazy",
        target="leader", inject=("api", "poweroff"), recover=("api", "poweron")),
    "db-isolate": dict(
        desc="Partycja sieciowa lidera - test ochrony przed split-brain",
        target="leader", inject=("ssh", ISOLATE), recover=None),
    "dcs-quorum-loss": dict(
        desc="Utrata kworum etcd (2 z 3 członków) - spójność ważniejsza niż dostępność",
        target="replicas", inject=("ssh", "systemctl stop etcd"),
        recover=("ssh", "systemctl start etcd")),
}

# Po czym obserwator rozpoznaje, że awaria naprawdę nastąpiła (patrz effect_seen()):
#   "app" - aplikacja na celu przestała odpowiadać (down/timeout/błąd HTTP),
#   "db"  - Patroni na celu przestał odpowiadać (patroni_api_), zmienił się stan celu w Patroni albo
#           liderem został inny węzeł,
#   "dcs" - członek etcd na celu przestał być zdrowy (etcd_).
# Brak klucza = skutku nie da się jednoznacznie zaobserwować (przebieg oznaczony jako niezweryfikowany).
for _name, _scn in SCENARIOS.items():
    if _name.startswith(("app-", "node-")):
        _scn["effect"] = "app"
    elif _name.startswith("db-"):
        _scn["effect"] = "db"
    elif _name.startswith("dcs-"):
        _scn["effect"] = "dcs"

API_ACTION_TIMEOUT = 60   # maks. czas na wykonanie akcji API (zwykle 5-15 s)
EFFECT_TIMEOUT = 20       # w tym czasie od wstrzyknięcia obserwator musi zobaczyć skutek awarii
PITR_SERVER = "pitr"      # E12: serwer do odtwarzania do punktu w czasie (Terraform: enable_pitr)
PITR_TIMEOUT = 1800       # maks. czas pitr-restore [s]
DR_SERVER = "dr1"         # E13: ciepła rezerwa w regionie B (Terraform: enable_dr)
E14_NAME = "e14-restore"  # E14: katalog wyników (serwer w regionie B od zera, baza z kopii)
# E14: parametry (server.json) i cloud-init (user_data.yaml, z sekretami) serwera regionu B - z Terraforma,
# wgrywa je scripts/push-tools.sh. Serwer jest poza stanem Terraforma: usuwa go runner, a pozostałości (po
# etykiecie) pokazuje `lab status` i usuwa `lab restore --cleanup`.
E14_DIR = Path("/root/e14")
E14_LABEL = "role=e14"
E14_READY_TIMEOUT = 900   # maks. czas od utworzenia serwera do końca jego cloud-init [s]
REPL_NAME = "e10-repl"    # E10: katalog wyników
# E10, zapis prosto do bazy (prober w trybie pg), osobno dla części latency / loss / stall: (zapisy/s, liczba
# stałych połączeń, limit czasu zapisu [s]).
# loss: 200/s, żeby odstęp między zapisami (5 ms) był mniejszy niż okno utraty (≈ opóźnienie, 12-25 ms);
# stall: długi limit - zapisy czekają do końca przerwy, więc jej koniec widać co do zapisu.
REPL_PG_DEFAULTS = {"latency": (20, 16, 2.0), "loss": (200, 64, 2.0), "stall": (5, 10, 120.0)}
REPL_DESC = {
    "latency": "E10: koszt replikacji synchronicznej w czasie zapisu (opóźnienie netem między węzłami, bez awarii)",
    "loss": "E10: utrata potwierdzonych zapisów przy twardej awarii lidera (sync vs async, opóźnienie netem)",
    "stall": "E10: awaria repliki (w trybie sync - synchronicznej) - przerwa w zatwierdzaniu zapisów",
}
E4_NAME = "e4-lb"         # E4: katalog wyników (parametry health checka LB)
# E4: interwał/próby [s] - wpływ interwału (x/2) i liczby prób (5/x); timeout stały: --hc-timeout
E4_SETTINGS = "3/2,5/2,10/2,15/2,5/1,5/3"
LB_LISTEN_PORT = 80       # usługa HTTP load balancera (infra/main.tf) - jej health check zmienia E4
# Health check sprzed serii E4. Plik istnieje = seria trwa albo przerwano ją bez przywrócenia ustawień.
LB_GUARD = Path("/root/.lab-e4-lb.json")


class InjectionFailed(Exception):
    """Awaria nie została wstrzyknięta (albo naprawa nie zadziałała) - przebieg jest nieważny."""


SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "-o", "StrictHostKeyChecking=no",
            "-o", "UserKnownHostsFile=/dev/null", "-o", "LogLevel=ERROR"]


# --------------------------------------------------------------------------- konfiguracja

def load_config():
    cfg = {}
    if os.path.exists(ENV_FILE):
        with open(ENV_FILE, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, val = line.split("=", 1)
                    cfg[key.strip()] = val.strip().strip('"')
    for key, val in os.environ.items():
        if key == "HCLOUD_TOKEN" or key.startswith("LAB_"):
            cfg[key] = val
    return cfg


class Hetzner:
    """Minimalny klient API Hetzner Cloud (limit: 3600 zapytań/h na projekt)."""

    def __init__(self, token, names):
        self.http = httpx.Client(base_url="https://api.hetzner.cloud/v1", timeout=10,
                                 headers={"Authorization": f"Bearer {token}"})
        self.lock = threading.Lock()
        self.servers = {name: self._server(name) for name in names}

    def _get(self, path, **params):
        with self.lock:
            r = self.http.get(path, params=params)
        r.raise_for_status()
        return r.json()

    def _server(self, name):
        found = self._get("/servers", name=name)["servers"]
        if not found:
            raise SystemExit(f"Serwer '{name}' nie istnieje w projekcie Hetzner (czy infra jest postawiona?)")
        return found[0]

    def find_server(self, name):
        """Serwer spoza listy węzłów (np. `pitr`) albo None, gdy nie istnieje."""
        found = self._get("/servers", name=name)["servers"]
        return found[0] if found else None

    def status(self, name):
        """Bieżący stan węzła (running, off, ...) - świeżo z API, nie z pamięci podręcznej."""
        return self._get(f"/servers/{self.servers[name]['id']}")["server"]["status"]

    def public_ip(self, name):
        ipv4 = self.servers[name]["public_net"].get("ipv4") or {}
        return ipv4.get("ip")

    def action(self, name, action):  # poweroff | poweron | reboot | reset | shutdown
        """Zleca akcję i zwraca jej opis z API. UWAGA: status "running" znaczy tylko
        "przyjęte do realizacji" - o wykonaniu mówi dopiero wait_action()."""
        with self.lock:
            r = self.http.post(f"/servers/{self.servers[name]['id']}/actions/{action}")
        r.raise_for_status()
        return r.json()["action"]

    def wait_action(self, action, timeout, resource="servers"):
        """Czeka, aż akcja zakończy się (success/error). Zwraca ostatni stan akcji;
        status "running" po upływie timeout oznacza akcję zawieszoną po stronie dostawcy."""
        deadline = time.time() + timeout
        while action["status"] == "running" and time.time() < deadline:
            time.sleep(1)
            # Ogólny endpoint /actions/{id} jest wycofany - akcje są pod /<zasób>/actions
            # (servers, load_balancers).
            action = self._get(f"/{resource}/actions/{action['id']}")["action"]
        return action

    # Typ zasobu w polu "resources" akcji -> ścieżka jego akcji w API
    ACTION_PATHS = {"server": "servers", "network": "networks", "firewall": "firewalls", "primary_ip": "primary_ips",
                    "load_balancer": "load_balancers"}

    def wait_action_any(self, action, timeout):
        """Jak wait_action, dla akcji, która może należeć do innego zasobu niż serwer - E14: dołączenie nowego serwera
        do sieci prywatnej (attach_to_network) jest tylko pod /networks/actions, pod /servers/actions daje 404
        (sprawdzone 26.10 w pilotażu). Ścieżka z pola resources akcji (serwer na końcu); 404 = następny zasób."""
        kinds = [self.ACTION_PATHS[r["type"]] for r in action.get("resources") or []
                 if r.get("type") in self.ACTION_PATHS]
        # bez pola resources: serwer, potem zasoby, które dołącza utworzenie serwera (sieć, zapora)
        paths = sorted(dict.fromkeys(kinds + ["servers"]), key=lambda k: k == "servers") if kinds \
            else ["servers", "networks", "firewalls"]
        for resource in paths:
            try:
                return self.wait_action(action, timeout, resource)
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 404:
                    raise
        raise RuntimeError(f"akcja {action.get('command')} ({action['id']}): 404 pod {', '.join(paths)}")

    def create_server(self, spec, user_data):
        """E14: nowy serwer z cloud-init (POST /servers). Zwraca (serwer, akcja utworzenia, kolejne akcje -
        np. dołączenie do sieci prywatnej). Błąd API przerywa przebieg z komunikatem dostawcy."""
        body = {"name": spec["name"], "server_type": spec["server_type"], "image": spec["image"],
                "location": spec["location"], "ssh_keys": spec["ssh_keys"], "user_data": user_data,
                "networks": [spec["network_id"]], "firewalls": [{"firewall": spec["firewall_id"]}],
                "labels": spec["labels"], "public_net": {"enable_ipv4": True, "enable_ipv6": False},
                "start_after_create": True}
        with self.lock:
            r = self.http.post("/servers", json=body)
        if r.status_code >= 400:
            raise RuntimeError(f"utworzenie serwera {spec['name']}: HTTP {r.status_code} {r.text[:300]}")
        data = r.json()
        return data["server"], data["action"], data.get("next_actions") or []

    def get_server(self, server_id):
        return self._get(f"/servers/{server_id}")["server"]

    def delete_server(self, server_id):
        with self.lock:
            r = self.http.delete(f"/servers/{server_id}")
        r.raise_for_status()
        return r.json()["action"]

    def servers_by_label(self, selector):
        return self._get("/servers", label_selector=selector)["servers"]

    def load_balancer(self, lb_name):
        lbs = self._get("/load_balancers", name=lb_name)["load_balancers"]
        return lbs[0] if lbs else None

    def lb_update_health(self, lb_id, listen_port, health_check):
        """E4: nowy health check usługi LB bez terraform apply. Odrzucenie (np. 422 - wartość spoza zakresu)
        przerywa serię z komunikatem API, a nie samym kodem błędu."""
        with self.lock:
            r = self.http.post(f"/load_balancers/{lb_id}/actions/update_service",
                               json={"listen_port": listen_port, "health_check": health_check})
        if r.status_code >= 400:
            raise SystemExit(f"API odrzuciło health check {health_check}: HTTP {r.status_code} {r.text[:300]}")
        return r.json()["action"]

    def lb_health(self, lb_name):
        lb = self.load_balancer(lb_name)
        if not lb:
            return {}
        by_id = {srv["id"]: name for name, srv in self.servers.items()}
        health = {}
        for target in lb.get("targets", []):
            if target.get("type") != "server":
                continue
            states = [h.get("status", "unknown") for h in target.get("health_status") or []]
            name = by_id.get(target["server"]["id"], str(target["server"]["id"]))
            healthy = bool(states) and all(s == "healthy" for s in states)
            health[name] = "healthy" if healthy else (",".join(states) or "unknown")
        return health


def patroni_members(cluster):
    return cluster.get("members", []) if cluster else []


def patroni_leader(cluster):
    for m in patroni_members(cluster):
        if m.get("role") in ("leader", "standby_leader"):
            return m["name"]
    return None


class Lab:
    def __init__(self, cfg):
        if "LAB_NODES" not in cfg:
            raise SystemExit(f"Brak konfiguracji - uruchamiaj na węźle OPS (plik {ENV_FILE}).")
        self.nodes = dict(item.split("=", 1) for item in cfg["LAB_NODES"].split(","))
        self.lb_name = cfg.get("LAB_LB_NAME", "lb-site-a")
        self.lb_url = cfg.get("LAB_LB_URL", "")
        self.db_dsn = cfg.get("LAB_DB_DSN", "")
        self.results_dir = Path(cfg.get("LAB_RESULTS_DIR", "/root/results"))
        self.prober = cfg.get("LAB_PROBER", str(Path(__file__).resolve().with_name("prober.py")))
        token = cfg.get("HCLOUD_TOKEN", "")
        self.hz = Hetzner(token, list(self.nodes)) if token else None
        self._last_ok = None
        self.db = self._expect_db()
        # Etap 3: czy węzły MAJĄ archiwizować WAL (etykieta backup) - zapisywane w meta.json; None = brak
        # albo niespójna etykieta (np. infrastruktura sprzed etapu 3).
        backup = {srv.get("labels", {}).get("backup") for srv in self.hz.servers.values()}
        self.backup = backup.pop() if len(backup) == 1 else None

    def _expect_db(self):
        """Czy oczekujemy klastra bazy (etap 2+) - z etykiety `db` węzłów nadanej przez Terraform.
        Celowo NIE z tego, czy Patroni odpowiada: wtedy niedziałająca baza wyglądałaby jak etap 1
        i status/wait_healthy ogłaszałyby "OK" bez sprawdzenia bazy. Niepewność = przerwanie."""
        if not self.hz:
            raise SystemExit("Brak HCLOUD_TOKEN - nie da się ustalić, czy oczekiwać bazy (etykieta db).")
        labels = {name: srv.get("labels", {}).get("db") for name, srv in self.hz.servers.items()}
        values = set(labels.values())
        if len(values) != 1 or values - {"true", "false"}:
            raise SystemExit(f"Etykieta db na węzłach brakująca lub niespójna: {labels} (terraform apply?)")
        return values.pop() == "true"

    def patroni(self, timeout=0.7):
        """Widok klastra Patroni (GET /cluster) z pierwszego węzła, który odpowie."""
        order = list(self.nodes.items())
        if self._last_ok in self.nodes:
            order.sort(key=lambda item: item[0] != self._last_ok)
        for name, ip in order:
            try:
                r = httpx.get(f"http://{ip}:8008/cluster", timeout=timeout)
                if r.status_code == 200:
                    self._last_ok = name
                    return r.json()
            except httpx.HTTPError:
                continue
        return None

    def patroni_config(self):
        for ip in self.nodes.values():
            try:
                r = httpx.get(f"http://{ip}:8008/config", timeout=1.0)
                if r.status_code == 200:
                    return r.json()
            except httpx.HTTPError:
                continue
        return None

    def lb_config(self):
        if not self.hz:
            return None
        try:
            lb = self.hz.load_balancer(self.lb_name)
        except httpx.HTTPError:
            return None
        if not lb:
            return None
        return {"algorithm": lb.get("algorithm"),
                "services": [{"listen_port": s.get("listen_port"),
                              "health_check": s.get("health_check")} for s in lb.get("services", [])]}

    def ssh_ip(self, name):
        # Polecenia "chaosu" idą przez adres publiczny węzła (patrz komentarz przy ISOLATE).
        if self.hz:
            ip = self.hz.public_ip(name)
            if ip:
                return ip
        return self.nodes[name]


# --------------------------------------------------------------------------- zdarzenia i obserwator

class EventLog:
    def __init__(self, path=None):
        self.lock = threading.Lock()
        self.fh = open(path, "w", newline="", encoding="utf-8") if path else None
        if self.fh:
            self.writer = csv.writer(self.fh)
            self.writer.writerow(["t", "source", "event", "detail"])

    def log(self, source, event, detail="", t=None):
        t = time.time() if t is None else t
        with self.lock:
            if self.fh:
                self.writer.writerow([f"{t:.4f}", source, event, detail])
                self.fh.flush()
            print(f"  [{time.strftime('%H:%M:%S')}] {source:8} {event:16} {detail}", flush=True)
        return t

    def close(self):
        if self.fh:
            self.fh.close()


class Observer(threading.Thread):
    """Co ~0,5 s sprawdza stan systemu równolegle i zapisuje ZMIANY stanu."""

    def __init__(self, lab, events, interval=0.5):
        super().__init__(daemon=True)
        self.lab, self.events, self.interval = lab, events, interval
        self.state = {}
        self.t_poll = time.time()
        self.changes = []  # (t, klucz, stara wartość, nowa wartość) - do weryfikacji skutku awarii
        self.stopped = threading.Event()
        # aplikacje + Patroni API + etcd na każdym węźle, do tego widok klastra i LB
        self.pool = ThreadPoolExecutor(max_workers=3 * len(lab.nodes) + 2)

    def note(self, key, value):
        old = self.state.get(key)
        if old != value:
            self.state[key] = value
            # Czas POCZĄTKU rundy sprawdzeń, nie nadejścia wyniku: timeout przychodzi 0,8 s po wysłaniu,
            # więc czas wyniku przesuwałby awarie wykrywane timeoutem (poweroff, isolate) o ~0,8 s.
            t = self.events.log("observer", key, f"{old}->{value}", t=self.t_poll)
            self.changes.append((t, key, old, value))

    def effect_seen(self, kind, targets, since):
        """Czy po chwili `since` zaobserwowano skutek awarii danego rodzaju na którymś z celów."""
        for t, key, _old, new in list(self.changes):
            if t < since:
                continue
            for target in targets:
                if kind == "app" and key == f"app_{target}" and new != "up":
                    return True
                if kind == "db" and (key == f"pg_{target}"
                                     or (key == f"patroni_api_{target}" and new != "ok")
                                     or (key == "patroni_leader" and new != target)):
                    return True
                if kind == "dcs" and key == f"etcd_{target}" and new != "ok":
                    return True
        return False

    @staticmethod
    def etcd_state(ip):
        """Zdrowie członka etcd na węźle (GET :2379/health). "unhealthy" = proces działa, ale klaster
        etcd nie ma lidera (np. brak kworum); "down"/"timeout" = członek nie odpowiada."""
        try:
            r = httpx.get(f"http://{ip}:2379/health", timeout=0.8)
            healthy = str(r.json().get("health")).lower() == "true"  # etcd 3.4: napis "true"
            return "ok" if r.status_code == 200 and healthy else "unhealthy"
        except httpx.TimeoutException:
            return "timeout"
        except (httpx.HTTPError, ValueError):
            return "down"

    @staticmethod
    def patroni_api_state(ip):
        """Czy Patroni NA TYM węźle żyje (GET /liveness). Bezpośredni skutek db-kill/stop/poweroff/isolate,
        widoczny od razu - w przeciwieństwie do widoku /cluster, który pokazuje wpisy z etcd: po SIGKILL
        lider "wisi" tam jako leader/running do wygaśnięcia lease (TTL), więc skutek byłby widoczny
        dopiero po reakcji systemu, a weryfikacja awarii nie może zależeć od tego, czy system zareagował."""
        try:
            r = httpx.get(f"http://{ip}:8008/liveness", timeout=0.8)
            return "ok" if r.status_code == 200 else f"http_{r.status_code}"
        except httpx.TimeoutException:
            return "timeout"
        except httpx.HTTPError:
            return "down"

    @staticmethod
    def app_state(ip):
        try:
            r = httpx.get(f"http://{ip}:8000/health", timeout=0.8)
            return "up" if r.status_code == 200 else f"http_{r.status_code}"
        except httpx.TimeoutException:
            return "timeout"
        except httpx.HTTPError:
            return "down"

    def run(self):
        last_lb = 0.0
        while not self.stopped.is_set():
            self.t_poll = time.time()
            apps = {name: self.pool.submit(self.app_state, ip) for name, ip in self.lab.nodes.items()}
            cluster_f = self.pool.submit(self.lab.patroni) if self.lab.db else None
            patroni_apis = ({name: self.pool.submit(self.patroni_api_state, ip)
                             for name, ip in self.lab.nodes.items()} if self.lab.db else {})
            etcds = ({name: self.pool.submit(self.etcd_state, ip)
                      for name, ip in self.lab.nodes.items()} if self.lab.db else {})
            lb_f = None
            if self.lab.hz and time.time() - last_lb >= 2.0:  # oszczędzamy limit API
                last_lb = time.time()
                lb_f = self.pool.submit(self.lab.hz.lb_health, self.lab.lb_name)
            for name, fut in apps.items():
                self.note(f"app_{name}", fut.result())
            for name, fut in patroni_apis.items():
                self.note(f"patroni_api_{name}", fut.result())
            for name, fut in etcds.items():
                self.note(f"etcd_{name}", fut.result())
            if cluster_f:
                cluster = cluster_f.result()
                if cluster is None:
                    self.note("patroni_leader", "unreachable")
                else:
                    self.note("patroni_leader", patroni_leader(cluster) or "none")
                    ms = patroni_members(cluster)
                    self.note("pg_members", ",".join(sorted(m["name"] for m in ms)))
                    for m in ms:
                        self.note(f"pg_{m['name']}", f"{m.get('role')}/{m.get('state')}")
            if lb_f:
                try:
                    for name, st in lb_f.result().items():
                        self.note(f"lb_{name}", st)
                except Exception as exc:  # błąd API nie może przerwać eksperymentu
                    self.note("lb_api", f"error:{type(exc).__name__}")
            self.stopped.wait(self.interval)

    def stop(self):
        self.stopped.set()
        self.join(timeout=5)
        self.pool.shutdown(wait=False)


# --------------------------------------------------------------------------- akcje

def ssh(ip, command, timeout=30):
    p = subprocess.run(["ssh", *SSH_OPTS, f"root@{ip}", command],
                       capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr).strip()


def resolve_targets(lab, spec, override=None):
    if override:
        return override.split(",")
    if spec in ("leader", "replicas"):
        cluster = lab.patroni()
        if cluster is None:
            raise SystemExit("Ten scenariusz wymaga etapu 2 (Patroni nie odpowiada) - ustaw enable_db = true.")
        leader = patroni_leader(cluster)
        if spec == "leader":
            if not leader:
                raise SystemExit("Klaster nie ma teraz lidera - poczekaj, aż się ustabilizuje (lab status).")
            return [leader]
        return [m["name"] for m in patroni_members(cluster) if m["name"] != leader]
    return [spec]


def do_action(lab, action, targets, events, phase, observe_s):
    kind, arg = action
    for target in targets:
        if kind == "ssh":
            cmd = arg.format(sec=int(observe_s), cidr=PRIVATE_CIDR)
            events.log("chaos", f"{phase}_start", f"{target}: {cmd}")
            rc, out = ssh(lab.ssh_ip(target), "date +%s.%N; " + cmd)
            lines = out.splitlines()
            remote_t = lines[0] if lines else ""
            rest = " ".join(lines[1:])[:200]
            events.log("chaos", f"{phase}_done", f"{target}: rc={rc} remote_t={remote_t} {rest}".strip())
            if rc != 0:  # np. 255 = brak połączenia SSH, polecenie się nie wykonało
                raise InjectionFailed(f"polecenie SSH na {target} zakończone kodem {rc}")
        elif kind == "api":
            if not lab.hz:
                raise SystemExit("Brak HCLOUD_TOKEN - akcje przez API Hetznera niedostępne.")
            events.log("chaos", f"{phase}_start", f"{target}: hetzner {arg}")
            action = lab.hz.action(target, arg)
            events.log("chaos", f"{phase}_accepted", f"{target}: akcja {action['id']} {action['status']}")
            action = lab.hz.wait_action(action, API_ACTION_TIMEOUT)
            detail = (f"{target}: akcja {action['id']} {action['status']} "
                      f"started={action.get('started')} finished={action.get('finished')}")
            if action["status"] != "success":
                events.log("chaos", f"{phase}_failed", f"{detail} error={action.get('error')}")
                raise InjectionFailed(f"akcja API '{arg}' na {target}: {action['status']} "
                                      f"(limit {API_ACTION_TIMEOUT} s)")
            events.log("chaos", f"{phase}_done", detail)
        elif kind == "switchover":
            events.log("chaos", f"{phase}_start", f"{target}: patroni switchover")
            r = httpx.post(f"http://{lab.nodes[target]}:8008/switchover",
                           json={"leader": target}, timeout=60)
            events.log("chaos", f"{phase}_done", f"{target}: HTTP {r.status_code} {r.text.strip()[:200]}")
        else:
            raise ValueError(f"nieznany typ akcji: {kind}")


def health_problems(lab):
    """Lista powodów, dla których system NIE jest w pełni sprawny (pusta = OK)."""
    problems = []
    for name, ip in lab.nodes.items():
        try:
            if not lab.db:
                if httpx.get(f"http://{ip}:8000/health", timeout=1.5).status_code != 200:
                    problems.append(f"aplikacja {name} zwraca błąd")
                continue
            # Etap 2: sprawdzamy CAŁĄ ścieżkę zapisu na każdym węźle (aplikacja -> HAProxy -> baza)
            # i to, że po drugiej stronie jest primary (pg_is_in_recovery = false). Widok /cluster
            # z etcd tego nie gwarantuje - np. w dcs-quorum-loss pokazywał lidera "running", gdy zapisy
            # jeszcze nie działały.
            r = httpx.get(f"http://{ip}:8000/api/read", timeout=3)
            if r.status_code != 200:
                problems.append(f"ścieżka do bazy na {name}: HTTP {r.status_code}")
            elif r.json().get("db_role") != "primary":
                problems.append(f"na {name} HAProxy prowadzi do {r.json().get('db_role')}, nie do primary")
        except (httpx.HTTPError, ValueError):
            problems.append(f"aplikacja {name} nie odpowiada")
    if lab.hz:
        try:
            bad = [n for n, s in lab.hz.lb_health(lab.lb_name).items() if s != "healthy"]
            if bad:
                problems.append(f"LB: niezdrowe cele {bad}")
        except httpx.HTTPError as exc:
            problems.append(f"API Hetznera: {exc}")
    if lab.db:
        cluster = lab.patroni()
        if cluster is None:
            problems.append("Patroni nie odpowiada")
        else:
            ms = patroni_members(cluster)
            leaders = [m for m in ms if m.get("role") == "leader"]
            # Replika w stanie "running" działa, ale NIE odbiera WAL od lidera (np. po zmianie lidera,
            # do kolejnego cyklu Patroni) - pełna redundancja dopiero przy "streaming".
            healthy = [m for m in ms if m.get("state") == ("running" if m.get("role") == "leader"
                                                           else "streaming")]
            if len(leaders) != 1:
                problems.append(f"liczba liderów: {len(leaders)}")
            if len(healthy) < len(lab.nodes):
                problems.append(f"sprawnych członków klastra (lider running, repliki streaming): "
                                f"{len(healthy)}/{len(lab.nodes)}")
        bad_etcd = [n for n, ip in lab.nodes.items() if Observer.etcd_state(ip) != "ok"]
        if bad_etcd:
            problems.append(f"etcd: niezdrowi członkowie {bad_etcd}")
    return problems


def wait_healthy(lab, events, timeout):
    deadline = time.time() + timeout
    problems = health_problems(lab)
    while problems and time.time() < deadline:
        time.sleep(3)
        problems = health_problems(lab)
    if problems:
        events.log("runner", "healthy_timeout", "; ".join(problems))
        return False
    events.log("runner", "healthy")
    return True


def verify_writes(lab, run_id, probe_csv):
    """Porównuje zapisy potwierdzone klientowi (HTTP 200) z zawartością bazy po awarii."""
    try:
        import psycopg
    except ImportError:
        return {"error": "brak modułu psycopg"}
    acked, sent = set(), 0
    with open(probe_csv, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            sent += 1
            if row["ok"] == "1":
                acked.add(int(row["seq"]))
    present = None
    for _ in range(10):
        try:
            with psycopg.connect(lab.db_dsn, autocommit=True) as conn:
                rows = conn.execute("SELECT seq FROM probe_writes WHERE run_id = %s", (run_id,))
                present = {r[0] for r in rows}
            break
        except psycopg.Error:
            time.sleep(3)
    if present is None:
        return {"error": "nie udało się połączyć z bazą"}
    lost = sorted(acked - present)
    return {"sent": sent, "acked": len(acked), "present": len(present),
            "lost_acked": len(lost), "lost_seqs": lost[:500],
            "unacked_but_present": len(present - acked)}


def sleep_until(t):
    delay = t - time.time()
    if delay > 0:
        time.sleep(delay)


def start_prober(lab, args, run_id, outdir, max_duration, url=None, out_name="probe.csv"):
    """Prober w tle (ten sam zegar co runner). Kończy go stop_prober; max_duration to tylko bezpiecznik.
    Domyślnie ruch idzie do LB regionu A; url/out_name - np. drugi prober w regionie B (E13)."""
    return subprocess.Popen([
        sys.executable, lab.prober, "--url", url or lab.lb_url, "--mode", args.mode,
        "--rate", str(args.rate), "--timeout", str(args.timeout),
        "--duration", str(round(max_duration)), "--run-id", run_id, "--out", str(outdir / out_name)])


def start_pg_prober(lab, run_id, outdir, max_duration, rate, timeout, pool, out_name="probe_db.csv"):
    """Prober w trybie pg (E10): INSERT prosto do lidera przez stałe połączenia z ops - bez HTTP, aplikacji
    i zestawiania połączenia przy każdym zapisie. DSN (z hasłem) przez zmienną środowiskową, nie w argv."""
    return subprocess.Popen([
        sys.executable, lab.prober, "--mode", "pg", "--rate", str(rate), "--timeout", str(timeout),
        "--pool", str(pool), "--duration", str(round(max_duration)), "--run-id", run_id,
        "--out", str(outdir / out_name)], env=dict(os.environ, PROBER_PG_DSN=lab.db_dsn))


def stop_prober(prober, args, wait=None):
    prober.send_signal(signal.SIGTERM)
    try:
        prober.wait(timeout=args.timeout + 15 if wait is None else wait)
    except subprocess.TimeoutExpired:
        prober.kill()


# --------------------------------------------------------------------------- E12: błąd logiczny + PITR

def aux_server(lab, name):
    """Serwer pomocniczy spoza węzłów regionu A (pitr, dr1): adres publiczny i prywatny; None = brak."""
    srv = lab.hz.find_server(name)
    if not srv:
        return None
    return {"name": name, "public_ip": srv["public_net"]["ipv4"]["ip"],
            "private_ip": (srv.get("private_net") or [{}])[0].get("ip")}


def pg_conninfo(dsn, host):
    """Ten sam DSN, ale do jednego wskazanego serwera (bez target_session_attrs): replika albo pitr."""
    from psycopg.conninfo import conninfo_to_dict, make_conninfo
    params = conninfo_to_dict(dsn)
    params.pop("target_session_attrs", None)
    params["host"] = host
    return make_conninfo(**params)


def inject_logical_error(lab, events, outdir):
    """Błąd logiczny na liderze: DELETE bez WHERE (RETURNING = dokładna lista usuniętych wierszy) i pomiar,
    po jakim czasie każda replika odtworzyła WAL z tym DELETE - HA kopiuje błąd tak samo jak dane (H5)."""
    import psycopg
    with psycopg.connect(lab.db_dsn, autocommit=True) as conn:
        primary_ip = conn.execute("SELECT host(inet_server_addr())").fetchone()[0]
        # Połączenia z replikami otwarte PRZED błędem: pomiar nie obejmuje nawiązywania połączeń.
        replicas = {name: psycopg.connect(pg_conninfo(lab.db_dsn, ip), autocommit=True)
                    for name, ip in lab.nodes.items() if ip != primary_ip}
        try:
            t_before_db, lsn_before = conn.execute(
                "SELECT clock_timestamp(), pg_current_wal_lsn()::text").fetchone()
            events.log("runner", "inject", "DELETE FROM probe_writes (bez WHERE) na liderze")
            deleted = conn.execute("DELETE FROM probe_writes RETURNING run_id, seq, server_ts").fetchall()
            t_done = events.log("runner", "inject_done", f"usunięto {len(deleted)} wierszy")
            lsn_commit = conn.execute("SELECT pg_current_wal_flush_lsn()::text").fetchone()[0]

            # Replika ma już DELETE, gdy odtworzyła WAL co najmniej do tego LSN. Czas od powrotu DELETE do
            # pierwszej udanej kontroli = GÓRNA granica (jedna kontrola = zapytanie ops -> węzeł, kilka ms).
            # Każda replika we własnym wątku: przy kontroli po kolei druga replika "czekałaby" na zapytanie
            # do pierwszej i wychodziłaby wolniejsza z powodu metody, a nie replikacji.
            def watch(rconn):
                deadline = time.time() + 30
                while time.time() < deadline:
                    if rconn.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn",
                                     (lsn_commit,)).fetchone()[0]:
                        return time.time() - t_done
                return None

            with ThreadPoolExecutor(max_workers=len(replicas)) as pool:
                delays = {name: pool.submit(watch, rconn) for name, rconn in replicas.items()}
                delays = {name: fut.result() for name, fut in delays.items()}
            propagation_ms = {name: round(d * 1000, 1) for name, d in delays.items() if d is not None}
            pending = [name for name, d in delays.items() if d is None]
            for name, ms in sorted(propagation_ms.items()):
                events.log("runner", "propagated", f"{name}: DELETE na replice po <= {ms} ms",
                           t=t_done + ms / 1000)
            # Treść: na replikach nie ma już wierszy sprzed błędu.
            rows_left = {name: rconn.execute("SELECT count(*) FROM probe_writes WHERE server_ts <= %s",
                                             (t_before_db,)).fetchone()[0]
                         for name, rconn in replicas.items()}
            wal_segment = conn.execute("SELECT pg_walfile_name(%s::pg_lsn)", (lsn_commit,)).fetchone()[0]
        finally:
            for rconn in replicas.values():
                rconn.close()
    with open(outdir / "deleted.csv", "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["run_id", "seq", "server_ts"])
        writer.writerows((run_id, seq, ts.isoformat()) for run_id, seq, ts in deleted)
    return {"t_done": t_done, "t_before_db": t_before_db, "lsn_before": lsn_before,
            "lsn_commit": lsn_commit, "wal_segment": wal_segment, "primary_ip": primary_ip,
            "deleted": deleted, "propagation_ms": propagation_ms, "not_propagated": sorted(pending),
            "replica_rows_before_error": rows_left}


def wait_archived(lab, wal_segment, timeout):
    """Czeka, aż segment WAL z chwilą błędu będzie w archiwum - bez niego odtwarzanie nie dojdzie do celu.
    Zwraca nazwę ostatniego zarchiwizowanego pliku albo None po upływie timeout."""
    import psycopg
    deadline = time.time() + timeout
    with psycopg.connect(lab.db_dsn, autocommit=True) as conn:
        while True:
            last = conn.execute("SELECT last_archived_wal FROM pg_stat_archiver").fetchone()[0] or ""
            # Nazwy segmentów (oś czasu + numer, 24 znaki szesnastkowe) porównują się jak napisy;
            # przyrostki .partial/.backup odcinamy.
            if last[:24] >= wal_segment:
                return last
            if time.time() >= deadline:
                return None
            time.sleep(0.5)


def run_pitr_restore(pitr, sysid, target, backup, events):
    """pitr-restore na serwerze pitr; zwraca JSON z czasami faz (pobranie kopii, odtwarzanie WAL)."""
    events.log("runner", "pitr_start", f"{pitr['name']}: cel {target}, kopia {backup}")
    rc, out = ssh(pitr["public_ip"], f"pitr-restore {sysid} '{target}' {backup}", timeout=PITR_TIMEOUT)
    if rc != 0:
        events.log("runner", "pitr_failed", out[-300:])
        raise RuntimeError(f"pitr-restore: kod {rc}: {out[-500:]}")
    res = json.loads(out.splitlines()[-1])
    events.log("runner", "pitr_done", f"pobranie kopii {res['fetch_s']} s + odtwarzanie WAL "
                                      f"{res['recovery_s']} s = {res['total_s']} s")
    return res


def verify_and_merge(lab, pitr, err, target, events):
    """Porównanie odtworzonej bazy z listą usuniętych wierszy, potem scalenie z działającą produkcją.
    Zwraca (podsumowanie, klucze usuniętych i nieodzyskanych wierszy)."""
    import psycopg
    with psycopg.connect(pg_conninfo(lab.db_dsn, pitr["private_ip"]), autocommit=True) as pconn:
        restored = pconn.execute("SELECT run_id, seq, client_ts, server_ts, app_node, db_node "
                                 "FROM probe_writes").fetchall()
    deleted = {(r[0], r[1]): r[2] for r in err["deleted"]}
    restored_keys = {(r[0], r[1]) for r in restored}
    before = {key for key, ts in deleted.items() if ts <= target}
    lost = deleted.keys() - restored_keys
    check = {
        "deleted": len(deleted), "deleted_before_target": len(before), "restored_rows": len(restored),
        "recovered": len(deleted.keys() & restored_keys),
        # wstawione przed celem, a nieodzyskane (np. zatwierdzone już po celu) - oczekiwane ~0
        "missing_before_target": len(before - restored_keys),
        # usunięte i nieodzyskane = okno między celem PITR a błędem (koszt niedokładnego celu)
        "lost_window": len(lost),
        # w kopii, choć nie było ich wśród usuniętych - oczekiwane 0
        "unexpected_in_restore": len(restored_keys - deleted.keys()),
    }
    # Scalenie: odzyskane wiersze wracają do produkcji, która cały czas działa (ON CONFLICT: nie
    # nadpisujemy niczego, co w produkcji już jest).
    rows = [r for r in restored if (r[0], r[1]) in deleted]
    t0 = events.log("runner", "merge_start", f"{len(rows)} wierszy -> produkcja")
    with psycopg.connect(lab.db_dsn) as conn:
        conn.cursor().executemany(
            "INSERT INTO probe_writes (run_id, seq, client_ts, server_ts, app_node, db_node) "
            "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (run_id, seq) DO NOTHING", rows)
    t1 = events.log("runner", "merge_done", f"{len(rows)} wierszy")
    check.update(merged=len(rows), merge_s=round(t1 - t0, 3))
    return check, lost


def run_pitr_once(lab, args, rep, pitr):
    name = "e12-pitr"
    jitter = args.rng.uniform(0, args.jitter) if args.jitter > 0 else 0.0
    baseline = args.baseline + jitter
    stamp = time.strftime("%Y%m%d-%H%M%S")
    run_id = f"{name}-{stamp}"
    outdir = lab.results_dir / name / stamp
    outdir.mkdir(parents=True, exist_ok=True)
    events = EventLog(outdir / "events.csv")
    leader = resolve_targets(lab, "leader")[0]
    meta = {
        "scenario": name, "description": "Błąd logiczny (DELETE bez WHERE) -> PITR na osobnym serwerze",
        "targets": [leader], "rep": rep, "run_id": run_id, "mode": args.mode, "rate": args.rate,
        "timeout": args.timeout, "baseline_s": round(baseline, 3), "baseline_nominal_s": args.baseline,
        "jitter_max_s": args.jitter, "seed": args.seed, "observe_s": args.observe, "after_s": args.after,
        "target_offset_s": args.target_offset, "pitr_server": pitr,
        "lb_url": lab.lb_url, "nodes": lab.nodes, "db": lab.db, "backup": lab.backup,
        "patroni_config": lab.patroni_config(), "code_sha256": code_hashes(lab),
    }
    observer = prober = None
    invalid_reason, healthy, result, lost = None, False, {}, set()
    try:
        # 1. Świeża kopia bazowa PRZED ruchem: od niej zacznie się odtwarzanie (musi być sprzed celu).
        events.log("runner", "backup_start", leader)
        rc, text = ssh(lab.ssh_ip(leader), "pg-backup", timeout=900)
        found = re.search(r"Wrote backup with name (\S+)", text)
        if rc != 0 or not found:
            raise RuntimeError(f"pg-backup na {leader}: kod {rc}: {text[-300:]}")
        rc, prefix = ssh(lab.ssh_ip(leader), "wal-g prefix")
        sysid = prefix.strip().rsplit("/", 1)[-1]
        if rc != 0 or not sysid.isdigit():
            raise RuntimeError(f"identyfikator systemu bazy: kod {rc}: {prefix[-200:]}")
        meta.update(backup_name=found.group(1), sysid=sysid)
        events.log("runner", "backup_done", f"{found.group(1)} (klaster {sysid})")
        observer = Observer(lab, events)
        observer.start()
        prober = start_prober(lab, args, run_id, outdir,
                              baseline + args.observe + PITR_TIMEOUT + args.after + 300)
        events.log("runner", "start", f"{name} lider={leader} powtórzenie={rep} baseline={baseline:.2f}s")
        time.sleep(baseline)
        # 2. Błąd logiczny i jego propagacja do replik.
        err = inject_logical_error(lab, events, outdir)
        # 3. Czas do "wykrycia" błędu (--observe) - produkcja w tym czasie normalnie przyjmuje zapisy.
        sleep_until(err["t_done"] + args.observe)
        # 4. Segment WAL z chwilą błędu musi być w archiwum (najpóźniej po archive_timeout + wysyłce).
        last = wait_archived(lab, err["wal_segment"], timeout=180)
        if last is None:
            raise RuntimeError(f"segment {err['wal_segment']} nie trafił do archiwum w ciągu 180 s")
        events.log("runner", "wal_archived", f"{err['wal_segment']} (ostatni w archiwum: {last})")
        # 5. PITR do chwili tuż przed błędem minus --target-offset (operator zna chwilę błędu z dokładnością
        #    do sekund, nie mikrosekund).
        target = err["t_before_db"].astimezone(timezone.utc) - timedelta(seconds=args.target_offset)
        target_s = target.strftime("%Y-%m-%d %H:%M:%S.%f+00")
        restore = run_pitr_restore(pitr, sysid, target_s, found.group(1), events)
        # 6. Co odzyskano, a co przepadło w oknie; scalenie z produkcją.
        check, lost = verify_and_merge(lab, pitr, err, target, events)
        result = {"target": target_s, "error": {k: v for k, v in err.items() if k != "deleted"},
                  "restore": restore, "check": check}
        result["error"]["t_before_db"] = err["t_before_db"].isoformat()
        healthy = wait_healthy(lab, events, args.heal_timeout)
        time.sleep(args.after)
    except Exception as exc:  # noqa: BLE001 - każdy błąd = przebieg nieważny; powód trafia do meta.json
        invalid_reason = f"{type(exc).__name__}: {exc}"
        events.log("runner", "invalid", invalid_reason[:300])
    finally:
        events.log("runner", "end")
        if prober:
            stop_prober(prober, args)
        if observer:
            observer.stop()
        events.close()
    meta["healthy_after_recovery"] = healthy
    meta["valid"] = invalid_reason is None
    if invalid_reason:
        meta["invalid_reason"] = invalid_reason
        print(f"\n!!! PRZEBIEG E12 NIEWAŻNY: {invalid_reason}")
    else:
        verify = verify_writes(lab, run_id, outdir / "probe.csv")
        # Oczekiwane braki po scaleniu: potwierdzone zapisy TEGO przebiegu z okna (cel PITR, błąd).
        with open(outdir / "probe.csv", newline="", encoding="utf-8") as fh:
            acked = {int(r["seq"]) for r in csv.DictReader(fh) if r["ok"] == "1"}
        expected = sorted(acked & {seq for rid, seq in lost if rid == run_id})
        verify.update(expected_lost_window=len(expected),
                      lost_matches_window=verify.get("lost_seqs") == expected)
        (outdir / "verify.json").write_text(json.dumps(verify, indent=2), encoding="utf-8")
        (outdir / "pitr.json").write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str),
                                          encoding="utf-8")
        meta["verify_summary"] = {k: v for k, v in verify.items() if k != "lost_seqs"}
        e, r, c = result["error"], result["restore"], result["check"]
        print(f"  Błąd: usunięto {c['deleted']} wierszy; DELETE na replikach po: "
              + ", ".join(f"{n} <= {ms} ms" for n, ms in sorted(e["propagation_ms"].items())))
        print(f"  PITR do {result['target']}: pobranie kopii {r['fetch_s']} s + odtwarzanie WAL "
              f"{r['recovery_s']} s = {r['total_s']} s ({r['wal_files_restored']} plików)")
        print(f"  Odzyskano {c['recovered']}/{c['deleted']} (okno cel-błąd: {c['lost_window']}, brak sprzed "
              f"celu: {c['missing_before_target']}); scalenie {c['merge_s']} s")
        print(f"  Weryfikacja zapisów: {meta['verify_summary']}")
    (outdir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Wyniki: {outdir}")
    if invalid_reason:
        raise SystemExit("Przebieg E12 nieważny - przerywam. Sprawdź lab status i serwer pitr.")


# --------------------------------------------------------------------------- E13: awaria regionu A -> region B

def ssh_json(ip, command, events, label, timeout):
    """Polecenie na serwerze pomocniczym, które na wyjściu daje linię JSON (dr-standby, dr-promote)."""
    rc, out = ssh(ip, command, timeout=timeout)
    if rc != 0:
        events.log("runner", f"{label}_failed", out[-300:])
        raise RuntimeError(f"{command.split()[0]}: kod {rc}: {out[-500:]}")
    return json.loads(out.splitlines()[-1])


def region_power(lab, events, action):
    """Akcja API (poweroff / poweron) na WSZYSTKICH węzłach regionu A naraz = awaria albo powrót regionu.
    Load balancer zostaje (traci tylko cele); w prawdziwej awarii regionu znika też on - ograniczenie."""
    # Włączanie ponawiamy (API potrafi zwrócić przejściowy błąd, np. "unknown_error", a ponowienie się udaje);
    # wyłączania nie - jego chwila jest częścią pomiaru.
    attempts = 3 if action == "poweron" else 1

    def one(name):
        if action == "poweron" and lab.hz.status(name) == "running":
            events.log("chaos", f"{action}_skip", f"{name}: już działa")
            return
        for attempt in range(1, attempts + 1):
            events.log("chaos", f"{action}_start", f"{name}: hetzner {action} (próba {attempt})")
            act = lab.hz.wait_action(lab.hz.action(name, action), API_ACTION_TIMEOUT)
            events.log("chaos", f"{action}_done", f"{name}: akcja {act['id']} {act['status']} "
                                                  f"started={act.get('started')} finished={act.get('finished')} "
                                                  f"error={act.get('error')}")
            if act["status"] == "success":
                return
            if attempt < attempts:
                time.sleep(30)
        raise RuntimeError(f"{action} {name}: {act['status']} po {attempts} próbach (limit {API_ACTION_TIMEOUT} s)")
    with ThreadPoolExecutor(max_workers=len(lab.nodes)) as pool:
        for fut in [pool.submit(one, name) for name in lab.nodes]:
            fut.result()


def all_down_since(observer, nodes):
    """Od kiedy (wg obserwatora: początek rundy, w której aplikacja przestała odpowiadać) WSZYSTKIE węzły
    regionu A nie odpowiadają; None = któryś odpowiada."""
    changes = list(observer.changes)
    since = []
    for name in nodes:
        key = f"app_{name}"
        if observer.state.get(key, "up") == "up":
            return None
        since.append(max((t for t, k, old, _new in changes if k == key and old == "up"), default=time.time()))
    return max(since)


def wait_region_down(observer, nodes, confirm_s, timeout):
    """Decyzja o przełączeniu regionu (polityka, nie pomiar): region A nieprzerwanie niedostępny przez
    confirm_s. Zwraca chwilę, od której nie odpowiada żaden węzeł, albo None po upływie timeout."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        since = all_down_since(observer, nodes)
        if since is not None and time.time() - since >= confirm_s:
            return since
        time.sleep(0.2)
    return None


def wait_region_healthy(lab, events, timeout, nudge_s=30):
    """Powrót regionu A (E13): jak wait_healthy, ale gdy klaster nie wraca do pełnej sprawności, co 30 s
    CHECKPOINT na liderze. Powód: po pg_rewind minimalny punkt spójności repliki może wypaść ZA końcem WAL
    zapisanego przez bezczynnego lidera (np. tuż po przełączeniu segmentu) - replika czeka wtedy na WAL, którego
    nikt nie zapisuje (probery są już zatrzymane). Każdy zapis na liderze ją odblokowuje. Nie wpływa na pomiar -
    to faza przywracania PO pomiarze."""
    deadline = time.time() + timeout
    last_nudge = time.time()  # pierwszy CHECKPOINT dopiero po nudge_s - zwykle nie jest potrzebny
    problems = health_problems(lab)
    while problems and time.time() < deadline:
        if time.time() - last_nudge >= nudge_s:
            cluster = lab.patroni()
            leader = patroni_leader(cluster) if cluster else None
            if leader:
                rc, _out = ssh(lab.ssh_ip(leader), "sudo -u postgres psql -XAtc CHECKPOINT")
                events.log("runner", "nudge", f"CHECKPOINT na liderze {leader} (kod {rc}); "
                                              + "; ".join(problems))
            last_nudge = time.time()
        time.sleep(3)
        problems = health_problems(lab)
    if problems:
        events.log("runner", "healthy_timeout", "; ".join(problems))
        return False
    events.log("runner", "healthy")
    return True


def wait_dr_writable(url, timeout):
    """Czeka, aż aplikacja w regionie B prowadzi do bazy przyjmującej zapisy (db_role = primary)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = httpx.get(f"{url}/api/read", timeout=1.0)
            if r.status_code == 200 and r.json().get("db_role") == "primary":
                return time.time()
        except (httpx.HTTPError, ValueError):
            pass
        time.sleep(0.2)
    return None


def dr_data_loss(lab, dr, run_id, probe_csv):
    """RPO po przełączeniu regionu: potwierdzone w regionie A zapisy, których nie ma w rezerwie po promocji.
    lost_window_s = od ostatniego potwierdzonego zapisu, który przetrwał, do ostatniego potwierdzonego
    w ogóle (czasy wysłania, zegar ops)."""
    import psycopg
    acked = {}
    with open(probe_csv, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if row["ok"] == "1":
                acked[int(row["seq"])] = float(row["t_send"])
    with psycopg.connect(pg_conninfo(lab.db_dsn, dr["private_ip"]), autocommit=True) as conn:
        present = {r[0] for r in conn.execute("SELECT seq FROM probe_writes WHERE run_id = %s", (run_id,))}
    lost = sorted(set(acked) - present)
    last_acked = max(acked.values(), default=None)
    last_kept = max((t for seq, t in acked.items() if seq in present), default=None)
    if not lost:
        window = 0.0
    elif last_kept is None:
        window = None  # nie przetrwał żaden potwierdzony zapis
    else:
        window = round(last_acked - last_kept, 3)
    return {"acked": len(acked), "present": len(present), "lost_acked": len(lost),
            "unacked_but_present": len(present - set(acked)), "lost_window_s": window,
            "last_acked_t": last_acked, "last_kept_t": last_kept, "lost_seqs": lost[:500]}


def run_dr_once(lab, args, rep, dr):
    name = "e13-dr"
    jitter = args.rng.uniform(0, args.jitter) if args.jitter > 0 else 0.0
    baseline = args.baseline + jitter
    stamp = time.strftime("%Y%m%d-%H%M%S")
    run_id = f"{name}-{stamp}"
    outdir = lab.results_dir / name / stamp
    outdir.mkdir(parents=True, exist_ok=True)
    events = EventLog(outdir / "events.csv")
    leader = resolve_targets(lab, "leader")[0]
    dr_url = f"http://{dr['public_ip']}:8000"
    meta = {
        "scenario": name, "description": "Awaria całego regionu A -> promocja ciepłej rezerwy w regionie B",
        "targets": list(lab.nodes), "rep": rep, "run_id": run_id, "mode": args.mode, "rate": args.rate,
        "timeout": args.timeout, "baseline_s": round(baseline, 3), "baseline_nominal_s": args.baseline,
        "jitter_max_s": args.jitter, "seed": args.seed, "confirm_s": args.confirm, "observe_s": args.observe,
        "dr_server": dr, "dr_url": dr_url, "lb_url": lab.lb_url, "nodes": lab.nodes, "db": lab.db,
        "backup": lab.backup, "patroni_config": lab.patroni_config(), "code_sha256": code_hashes(lab),
    }
    observer = prober = prober_dr = None
    invalid_reason, healthy, region_down, result = None, False, False, {}
    try:
        # 1. Świeża kopia na liderze i rezerwa przygotowana od zera z bucketu (stan z poprzedniego przebiegu,
        #    np. po promocji, nie przechodzi dalej).
        events.log("runner", "backup_start", leader)
        rc, text = ssh(lab.ssh_ip(leader), "pg-backup", timeout=900)
        found = re.search(r"Wrote backup with name (\S+)", text)
        if rc != 0 or not found:
            raise RuntimeError(f"pg-backup na {leader}: kod {rc}: {text[-300:]}")
        backup = found.group(1)
        rc, prefix = ssh(lab.ssh_ip(leader), "wal-g prefix")
        sysid = prefix.strip().rsplit("/", 1)[-1]
        if rc != 0 or not sysid.isdigit():
            raise RuntimeError(f"identyfikator systemu bazy: kod {rc}: {prefix[-200:]}")
        meta.update(backup_name=backup, sysid=sysid)
        events.log("runner", "standby_start", f"{dr['name']}: kopia {backup} (klaster {sysid})")
        standby = ssh_json(dr["public_ip"], f"dr-standby {sysid} {backup}", events, "standby", 1800)
        events.log("runner", "standby_ready",
                   f"pobranie kopii {standby['fetch_s']} s + start {standby['start_s']} s")
        # 2. Ruch w regionie A. baseline >= archive_timeout + losowe 0..jitter: chwila awarii wypada w losowej
        #    fazie cyklu archiwizacji, a od tej fazy zależy utrata danych.
        observer = Observer(lab, events)
        observer.start()
        prober = start_prober(lab, args, run_id, outdir, baseline + args.confirm + args.observe + 900)
        events.log("runner", "start", f"{name} lider={leader} powtórzenie={rep} baseline={baseline:.2f}s")
        time.sleep(baseline)
        # 3. Awaria regionu A: twarde wyłączenie wszystkich węzłów naraz.
        t_inject = events.log("runner", "inject", "awaria regionu A: poweroff " + ",".join(lab.nodes))
        region_down = True
        region_power(lab, events, "poweroff")
        # 4. Decyzja o przełączeniu: cały region A nieprzerwanie niedostępny przez --confirm s.
        t_all_down = wait_region_down(observer, lab.nodes, args.confirm, timeout=args.confirm + 120)
        if t_all_down is None:
            raise RuntimeError("obserwator nie potwierdził niedostępności całego regionu A")
        t_decision = events.log("runner", "decision",
                                f"region A niedostępny od {time.time() - t_all_down:.1f} s -> {dr['name']}")
        # 5. Przełączenie (wariant bez DNS): klienci od razu kierowani do regionu B, rezerwa dostaje promocję.
        prober_dr = start_prober(lab, args, f"{run_id}-dr", outdir, args.observe + 900,
                                 url=dr_url, out_name="probe_dr.csv")
        events.log("runner", "promote_start", dr["name"])
        promote = ssh_json(dr["public_ip"], "dr-promote", events, "promote", 600)
        events.log("runner", "promote_done", f"{dr['name']}: promocja {promote['promote_s']} s")
        t_ready = wait_dr_writable(dr_url, timeout=120)
        if t_ready is None:
            raise RuntimeError("aplikacja w regionie B nie zapisuje do bazy 120 s po promocji")
        events.log("runner", "dr_ready", f"{dr['name']}: aplikacja zapisuje do bazy (primary)", t=t_ready)
        # 6. Region A nic już nie przyjmuje - zamykamy jego probera (pełny plik do liczenia utraty danych).
        stop_prober(prober, args)
        prober = None
        loss = dr_data_loss(lab, dr, run_id, outdir / "probe.csv")
        events.log("runner", "data_loss", f"utracone potwierdzone zapisy: {loss['lost_acked']} "
                                          f"(okno {loss['lost_window_s']} s)")
        sleep_until(t_decision + args.observe)
        result = {"backup": backup, "sysid": sysid, "standby": standby, "t_inject": t_inject,
                  "t_all_down": t_all_down, "t_decision": t_decision, "promote": promote,
                  "t_dr_ready": t_ready, "loss": loss}
    except Exception as exc:  # noqa: BLE001 - każdy błąd = przebieg nieważny; powód trafia do meta.json
        invalid_reason = f"{type(exc).__name__}: {exc}"
        events.log("runner", "invalid", invalid_reason[:300])
    finally:
        for p in (prober, prober_dr):
            if p:
                stop_prober(p, args)
        # Powrót regionu A także po błędzie: kolejne przebiegi potrzebują działającego klastra.
        if region_down:
            try:
                events.log("runner", "recover", "powrót regionu A: poweron " + ",".join(lab.nodes))
                region_power(lab, events, "poweron")
                healthy = wait_region_healthy(lab, events, args.heal_timeout)
            except Exception as exc:  # noqa: BLE001 - naprawa "best effort", nie maskuje przyczyny
                events.log("runner", "recover_failed", str(exc)[:300])
        events.log("runner", "end")
        if observer:
            observer.stop()
        events.close()
    meta["healthy_after_recovery"] = healthy
    meta["valid"] = invalid_reason is None
    if invalid_reason:
        meta["invalid_reason"] = invalid_reason
        print(f"\n!!! PRZEBIEG E13 NIEWAŻNY: {invalid_reason}")
    else:
        (outdir / "dr.json").write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str),
                                        encoding="utf-8")
        meta["loss_summary"] = {k: v for k, v in result["loss"].items() if k != "lost_seqs"}
        prom, loss = result["promote"], result["loss"]
        print(f"  Rezerwa: przygotowanie {result['standby']['total_s']} s; decyzja po "
              f"{result['t_decision'] - result['t_all_down']:.1f} s potwierdzenia; promocja {prom['promote_s']} s; "
              f"zapisy w regionie B {result['t_dr_ready'] - result['t_decision']:.2f} s po decyzji")
        print(f"  Utracone potwierdzone zapisy: {loss['lost_acked']} z {loss['acked']} "
              f"(okno {loss['lost_window_s']} s)")
    (outdir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Wyniki: {outdir}")
    if invalid_reason or not healthy:
        raise SystemExit("Przebieg E13 nieważny albo region A nie wrócił - przerywam. Sprawdź lab status.")


# --------------------------------------------------------------------------- E14: region B od zera z kopii

def e14_config():
    """Parametry i cloud-init serwera E14 (z Terraforma przez push-tools.sh); None = brak (enable_dr = false)."""
    spec_path, user_data_path = E14_DIR / "server.json", E14_DIR / "user_data.yaml"
    if not spec_path.exists() or not user_data_path.exists():
        return None
    return json.loads(spec_path.read_text(encoding="utf-8")), user_data_path.read_text(encoding="utf-8")


def e14_leftovers(lab):
    """Serwery E14 pozostałe po przerwanym przebiegu (po etykiecie). Są poza stanem Terraforma, więc
    `terraform destroy` ich nie usunie (a sieć i zapora z dołączonym serwerem też nie dadzą się usunąć)."""
    return lab.hz.servers_by_label(E14_LABEL)


def e14_create(lab, spec, user_data, server, events):
    """Serwer w regionie B od zera. `server` wypełniane od razu po zleceniu (id), żeby sprzątanie po błędzie
    usunęło serwer także wtedy, gdy kolejna akcja się nie powiedzie. Czeka na koniec wszystkich akcji (utworzenie,
    sieć prywatna, zapora). Zwraca chwile: zlecenie, koniec akcji."""
    t_create = events.log("runner", "create_start", f"{spec['name']} ({spec['server_type']}, {spec['location']})")
    created, action, next_actions = lab.hz.create_server(spec, user_data)
    server.update(id=created["id"], name=spec["name"], public_ip=created["public_net"]["ipv4"]["ip"])
    for act in [action, *next_actions]:
        done = lab.hz.wait_action_any(act, API_ACTION_TIMEOUT * 3)
        if done["status"] != "success":
            raise RuntimeError(f"akcja {done.get('command')} serwera {spec['name']}: {done['status']} "
                               f"{done.get('error')}")
    srv = lab.hz.get_server(created["id"])
    server["private_ip"] = (srv.get("private_net") or [{}])[0].get("ip")
    t_created = events.log("runner", "create_done", f"{spec['name']}: {srv['status']}, publiczny "
                                                    f"{server['public_ip']}, prywatny {server['private_ip']}")
    return t_create, t_created


def e14_wait_ready(ip, events, timeout):
    """Najpierw SSH, potem koniec cloud-init (`cloud-init status --wait`). Zwraca chwile obu."""
    deadline = time.time() + timeout
    while True:
        try:
            rc, _out = ssh(ip, "true", timeout=15)
        except subprocess.TimeoutExpired:
            rc = -1
        if rc == 0:
            break
        if time.time() >= deadline:
            raise RuntimeError(f"brak SSH do {ip} po {timeout} s od utworzenia")
        time.sleep(2)
    t_ssh = events.log("runner", "ssh_ready", ip)
    rc, out = ssh(ip, "cloud-init status --wait", timeout=max(60, deadline - time.time()))
    # Kod 0 = gotowe, 2 = gotowe z błędami do zignorowania (np. ostrzeżenia modułów), 1 = błąd.
    t_cloudinit = events.log("runner", "cloudinit_done", f"kod {rc}: {out.strip()[-120:]}")
    if rc not in (0, 2):
        raise RuntimeError(f"cloud-init na {ip}: kod {rc}: {out[-300:]}")
    return t_ssh, t_cloudinit


def e14_delete(lab, server_id, events):
    """Usunięcie serwera E14 - zawsze, także po błędzie przebiegu. True = API potwierdziło."""
    events.log("runner", "delete_start", f"serwer {server_id}")
    act = lab.hz.wait_action(lab.hz.delete_server(server_id), API_ACTION_TIMEOUT)
    events.log("runner", "delete_done", f"serwer {server_id}: akcja {act['id']} {act['status']}")
    return act["status"] == "success"


def run_restore_once(lab, args, rep, spec, user_data):
    """Jak run_dr_once (E13), ale w regionie B nic nie czeka: po decyzji serwer powstaje od zera (cloud-init jak
    dr1), baza z ostatniej kopii bazowej + WAL do końca archiwum (dr-standby), promocja (dr-promote)."""
    name = E14_NAME
    jitter = args.rng.uniform(0, args.jitter) if args.jitter > 0 else 0.0
    baseline = args.baseline + jitter
    stamp = time.strftime("%Y%m%d-%H%M%S")
    run_id = f"{name}-{stamp}"
    outdir = lab.results_dir / name / stamp
    outdir.mkdir(parents=True, exist_ok=True)
    events = EventLog(outdir / "events.csv")
    leader = resolve_targets(lab, "leader")[0]
    meta = {
        "scenario": name,
        "description": "Awaria całego regionu A -> serwer w regionie B od zera, baza odtworzona z kopii w buckecie",
        "targets": list(lab.nodes), "rep": rep, "run_id": run_id, "mode": args.mode, "rate": args.rate,
        "timeout": args.timeout, "baseline_s": round(baseline, 3), "baseline_nominal_s": args.baseline,
        "jitter_max_s": args.jitter, "seed": args.seed, "confirm_s": args.confirm, "observe_s": args.observe,
        "e14_server": {k: spec[k] for k in ("name", "server_type", "image", "location")},
        "lb_url": lab.lb_url, "nodes": lab.nodes, "db": lab.db, "backup": lab.backup,
        "patroni_config": lab.patroni_config(), "code_sha256": code_hashes(lab),
    }
    observer = prober = prober_dr = None
    server, deleted = {}, None
    invalid_reason, healthy, region_down, result = None, False, False, {}
    try:
        # 1. Świeża kopia bazowa na liderze: odtworzenie zaczyna się od niej (jak przygotowanie rezerwy w E13).
        events.log("runner", "backup_start", leader)
        rc, text = ssh(lab.ssh_ip(leader), "pg-backup", timeout=900)
        found = re.search(r"Wrote backup with name (\S+)", text)
        if rc != 0 or not found:
            raise RuntimeError(f"pg-backup na {leader}: kod {rc}: {text[-300:]}")
        backup = found.group(1)
        rc, prefix = ssh(lab.ssh_ip(leader), "wal-g prefix")
        sysid = prefix.strip().rsplit("/", 1)[-1]
        if rc != 0 or not sysid.isdigit():
            raise RuntimeError(f"identyfikator systemu bazy: kod {rc}: {prefix[-200:]}")
        meta.update(backup_name=backup, sysid=sysid)
        # 2. Ruch w regionie A, awaria w losowej fazie cyklu archiwizacji (jak E13).
        observer = Observer(lab, events)
        observer.start()
        prober = start_prober(lab, args, run_id, outdir, baseline + args.confirm + args.ready_timeout + 900)
        events.log("runner", "start", f"{name} lider={leader} powtórzenie={rep} baseline={baseline:.2f}s")
        time.sleep(baseline)
        # 3. Awaria regionu A: twarde wyłączenie wszystkich węzłów naraz.
        t_inject = events.log("runner", "inject", "awaria regionu A: poweroff " + ",".join(lab.nodes))
        region_down = True
        region_power(lab, events, "poweroff")
        # 4. Decyzja: ta sama polityka co w E13 (w prawdziwym systemie człowiek albo reguła ze świadkiem).
        t_all_down = wait_region_down(observer, lab.nodes, args.confirm, timeout=args.confirm + 120)
        if t_all_down is None:
            raise RuntimeError("obserwator nie potwierdził niedostępności całego regionu A")
        t_decision = events.log("runner", "decision",
                                f"region A niedostępny od {time.time() - t_all_down:.1f} s -> {spec['name']} od zera")
        # 5. Region B od zera. Klienci (prober B) kierowani tam, gdy tylko serwer ma adres - pierwszy udany zapis
        #    wyznacza koniec RTO.
        t_create, t_created = e14_create(lab, spec, user_data, server, events)
        dr_url = f"http://{server['public_ip']}:8000"
        prober_dr = start_prober(lab, args, f"{run_id}-dr", outdir, args.ready_timeout + args.observe + 900,
                                 url=dr_url, out_name="probe_dr.csv")
        t_ssh, t_cloudinit = e14_wait_ready(server["public_ip"], events, args.ready_timeout)
        events.log("runner", "standby_start", f"{server['name']}: kopia {backup} (klaster {sysid})")
        standby = ssh_json(server["public_ip"], f"dr-standby {sysid} {backup}", events, "standby", 1800)
        events.log("runner", "standby_ready",
                   f"pobranie kopii {standby['fetch_s']} s + start {standby['start_s']} s")
        events.log("runner", "promote_start", server["name"])
        promote = ssh_json(server["public_ip"], "dr-promote", events, "promote", 600)
        events.log("runner", "promote_done", f"{server['name']}: promocja {promote['promote_s']} s")
        t_ready = wait_dr_writable(dr_url, timeout=120)
        if t_ready is None:
            raise RuntimeError("aplikacja w regionie B nie zapisuje do bazy 120 s po promocji")
        events.log("runner", "dr_ready", f"{server['name']}: aplikacja zapisuje do bazy (primary)", t=t_ready)
        # 6. Utrata danych (jak E13), potem jeszcze --observe s ruchu w regionie B.
        stop_prober(prober, args)
        prober = None
        loss = dr_data_loss(lab, server, run_id, outdir / "probe.csv")
        events.log("runner", "data_loss", f"utracone potwierdzone zapisy: {loss['lost_acked']} "
                                          f"(okno {loss['lost_window_s']} s)")
        sleep_until(t_ready + args.observe)
        result = {"backup": backup, "sysid": sysid, "server": server, "standby": standby, "t_inject": t_inject,
                  "t_all_down": t_all_down, "t_decision": t_decision, "t_create": t_create,
                  "t_created": t_created, "t_ssh": t_ssh, "t_cloudinit": t_cloudinit, "promote": promote,
                  "t_dr_ready": t_ready, "loss": loss}
    except Exception as exc:  # noqa: BLE001 - każdy błąd = przebieg nieważny; powód trafia do meta.json
        invalid_reason = f"{type(exc).__name__}: {exc}"
        events.log("runner", "invalid", invalid_reason[:300])
    finally:
        for p in (prober, prober_dr):
            if p:
                stop_prober(p, args)
        # Serwer E14 jest poza stanem Terraforma - usuwamy go zawsze, przed powrotem regionu A.
        if server.get("id"):
            try:
                deleted = e14_delete(lab, server["id"], events)
            except Exception as exc:  # noqa: BLE001 - zostaje pozostałość: zatrzymanie serii niżej
                deleted = False
                events.log("runner", "delete_failed", str(exc)[:300])
        if region_down:
            try:
                events.log("runner", "recover", "powrót regionu A: poweron " + ",".join(lab.nodes))
                region_power(lab, events, "poweron")
                healthy = wait_region_healthy(lab, events, args.heal_timeout)
            except Exception as exc:  # noqa: BLE001 - naprawa "best effort", nie maskuje przyczyny
                events.log("runner", "recover_failed", str(exc)[:300])
        events.log("runner", "end")
        if observer:
            observer.stop()
        events.close()
    meta["e14_server_deleted"] = deleted
    meta["healthy_after_recovery"] = healthy
    meta["valid"] = invalid_reason is None
    if invalid_reason:
        meta["invalid_reason"] = invalid_reason
        print(f"\n!!! PRZEBIEG E14 NIEWAŻNY: {invalid_reason}")
    else:
        (outdir / "restore.json").write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str),
                                             encoding="utf-8")
        meta["loss_summary"] = {k: v for k, v in result["loss"].items() if k != "lost_seqs"}
        loss = result["loss"]
        since = {k: result[f"t_{k}"] - result["t_decision"] for k in ("created", "ssh", "cloudinit", "dr_ready")}
        print(f"  Region B od zera, od decyzji: serwer {since['created']:.1f} s, SSH {since['ssh']:.1f} s, cloud-init "
              f"{since['cloudinit']:.1f} s, zapisy {since['dr_ready']:.1f} s; odtworzenie "
              f"{result['standby']['total_s']} s, promocja {result['promote']['promote_s']} s")
        print(f"  Utracone potwierdzone zapisy: {loss['lost_acked']} z {loss['acked']} "
              f"(okno {loss['lost_window_s']} s)")
    (outdir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Wyniki: {outdir}")
    if invalid_reason or not healthy or deleted is False:
        raise SystemExit("Przebieg E14 nieważny, region A nie wrócił albo serwer E14 nie został usunięty - przerywam. "
                         "Sprawdź lab status (pozostały serwer: lab restore --cleanup).")


# --------------------------------------------------------------------------- E10: replikacja sync vs async

# Interfejs sieci prywatnej (ten z adresem 10.0.x.x; na cx23 enp7s0) - wykrywany na węźle, nie zakładany.
PRIV_IF = r"""IF=$(ip -o -4 addr show | awk '/ 10\.0\./ {print $2; exit}')"""
NETEM_PIDFILE = "/run/e10-netem.pid"
# Zdjęcie opóźnienia (i bezpiecznika); wypisuje, ile qdisc netem zostało (0 = czysto).
NETEM_CLEAR = (f'{PRIV_IF}; kill $(cat {NETEM_PIDFILE} 2>/dev/null) 2>/dev/null; rm -f {NETEM_PIDFILE}; '
               'tc qdisc del dev "$IF" root 2>/dev/null; tc qdisc show dev "$IF" | grep -c netem; true')
NETEM_SHOW = f'{PRIV_IF}; tc qdisc show dev "$IF" | grep -c netem; true'
PING_RE = re.compile(r"= ([\d.]+)/([\d.]+)/([\d.]+)/([\d.]+) ms")
# Kolumny z opóźnieniami w pg_stat_replication widzi tylko superużytkownik (albo rola z pg_read_all_stats),
# nie rola app - dlatego zapytanie idzie jako postgres (uwierzytelnianie peer).
REPL_SQL = ("SELECT coalesce(json_agg(r), '[]'::json) FROM (SELECT application_name, state, sync_state, "
            "round(extract(epoch FROM write_lag) * 1000, 3) AS write_lag_ms, "
            "round(extract(epoch FROM flush_lag) * 1000, 3) AS flush_lag_ms, "
            "round(extract(epoch FROM replay_lag) * 1000, 3) AS replay_lag_ms "
            "FROM pg_stat_replication ORDER BY application_name) r")
STEAL_CMD = "head -n 1 /proc/stat; sleep 5; head -n 1 /proc/stat"
FSYNC_CMD = ("B=/usr/lib/postgresql/16/bin/pg_test_fsync; test -x $B || { echo brak; exit 0; }; "
             "cd /tmp && $B -s 2 -f /tmp/pg_test_fsync.tmp; rm -f /tmp/pg_test_fsync.tmp")


def netem_apply_cmd(delay_ms, peers, expire_s):
    """Polecenie dla jednego węzła: opóźnienie delay_ms na wyjściu interfejsu sieci prywatnej TYLKO dla ruchu
    do pozostałych węzłów klastra (prio + netem + filtr u32 po adresie docelowym). Ruch do ops i LB oraz ruch
    do własnego adresu (idzie przez lo) - bez opóźnienia. Bezpiecznik: zadanie w tle samo zdejmuje opóźnienie
    po expire_s, a jego PID jest w pliku, żeby kolejne ustawienie albo zdjęcie mogło je zatrzymać."""
    filters = " && ".join(f'tc filter add dev "$IF" parent 1: protocol ip prio 1 u32 match ip dst {ip}/32 '
                          f'flowid 1:3' for ip in peers)
    return (f'{PRIV_IF}; test -n "$IF" || exit 3; '
            f'kill $(cat {NETEM_PIDFILE} 2>/dev/null) 2>/dev/null; tc qdisc del dev "$IF" root 2>/dev/null; '
            f'tc qdisc add dev "$IF" root handle 1: prio bands 3 priomap {" ".join("1" * 16)} && '
            f'tc qdisc add dev "$IF" parent 1:3 handle 30: netem delay {delay_ms:g}ms limit 100000 && '
            f'{filters} && '
            f'{{ nohup sh -c "sleep {int(expire_s)}; tc qdisc del dev $IF root" >/dev/null 2>&1 </dev/null & }} && '
            f'echo $! > {NETEM_PIDFILE}')


def netem_query(lab, command, nodes=None):
    """NETEM_CLEAR albo NETEM_SHOW na węzłach (równolegle). Wynik: węzeł -> liczba qdisc netem ("0" = brak)
    albo opis błędu (np. wyłączony węzeł - po starcie i tak nie ma opóźnienia, tc nie przeżywa restartu)."""
    names = list(nodes or lab.nodes)

    def one(name):
        try:
            rc, out = ssh(lab.ssh_ip(name), command, timeout=20)
        except subprocess.TimeoutExpired:
            return name, "ssh:timeout"
        lines = out.strip().splitlines()
        return name, ((lines[-1].strip() if lines else "?") if rc == 0 else f"ssh:{rc}")

    with ThreadPoolExecutor(max_workers=len(names)) as pool:
        return dict(pool.map(one, names))


def netem_clear(lab, events=None, nodes=None):
    """Zdejmuje opóźnienie i bezpiecznik; zwraca węzły, na których netem nadal jest albo stanu nie znamy."""
    left = {name: res for name, res in netem_query(lab, NETEM_CLEAR, nodes).items() if res != "0"}
    if events:
        events.log("runner", "netem_cleared", "bez opóźnienia" + (f" (niepotwierdzone: {left})" if left else ""))
    return left


def netem_active(lab):
    """Węzły z potwierdzonym opóźnieniem netem (lab status, kontrola przed seriami innych eksperymentów)."""
    return {name: res for name, res in netem_query(lab, NETEM_SHOW).items() if res.isdigit() and int(res) > 0}


def netem_set(lab, events, delay_ms, expire_s):
    """Opóźnienie delay_ms (w jedną stronę) na ruchu węzeł <-> węzeł, na WSZYSTKICH węzłach: RTT między węzłami
    rośnie o 2 x delay_ms (model: klaster rozciągnięty na odległe ośrodki). 0 = bez opóźnienia."""
    if delay_ms <= 0:
        left = netem_clear(lab)
        if left:
            raise RuntimeError(f"nie udało się zdjąć opóźnienia: {left}")
        events.log("runner", "netem_set", "bez opóźnienia (d = 0)")
        return

    def one(name):
        peers = [ip for other, ip in lab.nodes.items() if other != name]
        rc, out = ssh(lab.ssh_ip(name), netem_apply_cmd(delay_ms, peers, expire_s))
        if rc != 0:
            raise RuntimeError(f"netem na {name}: kod {rc}: {out[-200:]}")

    with ThreadPoolExecutor(max_workers=len(lab.nodes)) as pool:
        for fut in [pool.submit(one, name) for name in lab.nodes]:
            fut.result()
    events.log("runner", "netem_set", f"opóźnienie {delay_ms:g} ms w każdą stronę na ruchu węzeł <-> węzeł "
                                      f"(bezpiecznik: samo zniknie po {int(expire_s)} s)")


def parse_ping(text):
    m = PING_RE.search(text)
    return dict(zip(("min", "avg", "max", "mdev"), map(float, m.groups()))) if m else None


def measure_rtt(lab, src, count=10):
    """RTT z węzła src do pozostałych węzłów (ping po sieci prywatnej): kontrola, czy opóźnienie naprawdę
    działa - analiza używa zmierzonego RTT, nie nominalnego. Wynik: węzeł -> {min, avg, max, mdev} [ms]."""
    targets = {name: ip for name, ip in lab.nodes.items() if name != src}
    cmd = "; ".join(f"echo {ip} $(ping -c {count} -i 0.2 -q {ip} | tail -n 1)" for ip in targets.values())
    _rc, out = ssh(lab.ssh_ip(src), cmd, timeout=10 + count * len(targets))
    by_ip = {ip: name for name, ip in targets.items()}
    res = {name: None for name in targets}
    for line in out.splitlines():
        ip, _, rest = line.partition(" ")
        if ip in by_ip:
            res[by_ip[ip]] = parse_ping(rest)
    return res


def set_sync_mode(lab, events, sync, timeout=90):
    """Tryb replikacji w DCS (Patroni): synchronous_mode true/false; synchronous_mode_strict zostaje domyślne
    (false). Czeka, aż widok klastra pokaże dokładnie jedną replikę synchroniczną (sync) albo żadnej (async),
    a wszystkie repliki odbierają WAL. Zwraca nazwę repliki synchronicznej albo None."""
    leader = resolve_targets(lab, "leader")[0]
    value = "true" if sync else "false"
    rc, out = ssh(lab.ssh_ip(leader), "patronictl -c /etc/patroni/config.yml edit-config "
                                      f"-s synchronous_mode={value} --force")
    if rc != 0:
        raise RuntimeError(f"edit-config synchronous_mode={value}: kod {rc}: {out[-200:]}")
    deadline = time.time() + timeout
    while time.time() < deadline:
        members = patroni_members(lab.patroni())
        syncs = [m["name"] for m in members if m.get("role") == "sync_standby"]
        streaming = [m for m in members if m.get("role") != "leader" and m.get("state") == "streaming"]
        if (len(syncs) == 1 if sync else not syncs) and len(streaming) == len(lab.nodes) - 1:
            events.log("runner", "sync_mode", f"synchronous_mode={value}; replika synchroniczna: "
                                              f"{syncs[0] if syncs else '-'}")
            return syncs[0] if syncs else None
        time.sleep(1)
    raise RuntimeError(f"Patroni nie pokazał trybu synchronous_mode={value} w ciągu {timeout} s")


def replication_snapshot(lab, leader):
    """pg_stat_replication na liderze + synchronous_standby_names. Uwaga do interpretacji: write/flush_lag liczy
    lider od zapisu lokalnego do POTWIERDZENIA repliki, więc przy opóźnieniu w obie strony ≈ RTT, choć okno
    utraty danych ≈ opóźnienie w jedną stronę."""
    rc, out = ssh(lab.ssh_ip(leader), f"cd /tmp && sudo -u postgres psql -XAtc \"{REPL_SQL}\" && echo '--' && "
                                      "sudo -u postgres psql -XAtc 'SHOW synchronous_standby_names'")
    # ssh() obcina końcowe białe znaki: przy pustym synchronous_standby_names (async) wyjście kończy się na "\n--"
    # bez końca linii - stąd dopisany "\n" (inaczej separator nie pasuje).
    head, sep, tail = (out + "\n").partition("\n--\n")
    try:
        rows = json.loads(head.strip()) if rc == 0 and sep else None
    except ValueError:
        rows = None
    if rows is None:
        return {"error": f"kod {rc}: {out[-200:]}"}
    return {"t": time.time(), "replicas": rows, "synchronous_standby_names": tail.strip()}


def quick_quantiles(path, t0, t1):
    """Podsumowanie na konsolę (na OPS nie ma pandas): liczba udanych żądań z oknem [t0, t1), p50, p95 [ms]."""
    vals = []
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if row["ok"] == "1" and t0 <= float(row["t_send"]) < t1:
                vals.append(float(row["latency_ms"]))
    vals.sort()
    if not vals:
        return 0, None, None
    return len(vals), vals[len(vals) // 2], vals[min(len(vals) - 1, int(0.95 * len(vals)))]


def run_repl_once(lab, args, setting, rep, series):
    """Jeden przebieg E10. setting = (tryb, parametr): latency/loss - (async|sync, opóźnienie d [ms] w jedną
    stronę); stall - (async|sync, hard|graceful) przy d = 0."""
    part, (mode, param) = args.part, setting
    sync = mode == "sync"
    delay = 0.0 if part == "stall" else float(param)
    variant = param if part == "stall" else None
    jitter = args.rng.uniform(0, args.jitter) if part != "latency" and args.jitter > 0 else 0.0
    baseline = args.baseline + jitter
    planned = args.settle + args.measure if part == "latency" else baseline + args.observe
    stamp = time.strftime("%Y%m%d-%H%M%S")
    run_id = f"{REPL_NAME}-{stamp}"
    outdir = lab.results_dir / REPL_NAME / stamp
    outdir.mkdir(parents=True, exist_ok=True)
    events = EventLog(outdir / "events.csv")
    meta = {
        "scenario": REPL_NAME, "part": part, "sync": sync, "delay_ms": delay, "variant": variant,
        "description": REPL_DESC[part], "targets": [], "rep": rep, "run_id": run_id, "run_id_db": f"{run_id}-db",
        "mode": "write", "rate": args.rate, "timeout": args.timeout,
        "pg_rate": args.pg_rate, "pg_pool": args.pg_pool, "pg_timeout": args.pg_timeout,
        "settle_s": args.settle, "measure_s": args.measure, "baseline_s": round(baseline, 3),
        "baseline_nominal_s": args.baseline, "jitter_max_s": args.jitter, "observe_s": args.observe,
        "after_s": args.after, "seed": args.seed, "series": series,
        "lb_url": lab.lb_url, "nodes": lab.nodes, "db": lab.db, "backup": lab.backup,
        "lb_config": lab.lb_config(), "code_sha256": code_hashes(lab),
    }
    observer = prober = prober_db = None
    invalid_reason, healthy, result, left = None, False, {}, {}
    targets, recover, pending_recover = [], None, False
    try:
        # 1. Manipulacja: tryb replikacji i opóźnienie; kontrola: zmierzone RTT lider -> repliki.
        sync_standby = set_sync_mode(lab, events, sync)
        leader = resolve_targets(lab, "leader")[0]
        netem_set(lab, events, delay, expire_s=planned + 300)
        rtt = measure_rtt(lab, leader)
        events.log("runner", "rtt", "; ".join(f"{n}: {r['avg']:.2f} ms" if r else f"{n}: brak"
                                              for n, r in rtt.items()))
        if any(r is None for r in rtt.values()):
            raise RuntimeError(f"ping lider -> repliki nie powiódł się: {rtt}")
        meta.update(leader=leader, sync_standby=sync_standby, rtt_ms=rtt, patroni_config=lab.patroni_config())
        # 2. Ruch: prober przez LB (widok klienta) + zapis prosto do bazy (główna miara, osobny run_id).
        observer = Observer(lab, events)
        observer.start()
        guard = planned + args.heal_timeout + args.after + 120
        prober = start_prober(lab, args, run_id, outdir, guard)
        prober_db = start_pg_prober(lab, f"{run_id}-db", outdir, guard, args.pg_rate, args.pg_timeout, args.pg_pool)
        events.log("runner", "start", f"{REPL_NAME} {part} {mode} d={delay:g} ms{' ' + variant if variant else ''} "
                                      f"lider={leader} powtórzenie={rep}")
        if part == "latency":
            # 3A. Pomiar bez awarii. Ten sam lider przez cały przebieg - inaczej pomiar jest nieważny.
            time.sleep(args.settle)
            t0 = events.log("runner", "measure_start", f"{args.measure} s pomiaru")
            time.sleep(args.measure / 2)
            result["replication"] = replication_snapshot(lab, leader)  # przy ruchu (bez ruchu lag = NULL)
            sleep_until(t0 + args.measure)
            events.log("runner", "measure_end")
            changed = [(round(t, 3), new) for t, key, _old, new in list(observer.changes)
                       if key == "patroni_leader" and t >= t0 and new != leader]
            if changed:
                raise RuntimeError(f"zmiana lidera w trakcie pomiaru: {changed[:3]}")
            result["window"] = {"t0": t0, "t1": t0 + args.measure}
            healthy = wait_healthy(lab, events, args.heal_timeout)
        else:
            # 3B/3C. Awaria: twarde wyłączenie lidera (loss) albo repliki (stall: hard = przez API, bez FIN/RST;
            #        graceful = stop Patroni, połączenie replikacji zamyka się od razu).
            time.sleep(baseline)
            result["replication"] = replication_snapshot(lab, leader)  # tuż przed awarią
            if part == "loss":
                targets = [leader]
                inject, recover = SCENARIOS["db-poweroff"]["inject"], SCENARIOS["db-poweroff"]["recover"]
            else:
                replicas = sorted(n for n in lab.nodes if n != leader)
                targets = [sync_standby] if sync else [args.rng.choice(replicas)]
                if variant == "hard":
                    inject, recover = ("api", "poweroff"), ("api", "poweron")
                else:
                    inject, recover = ("ssh", "systemctl stop patroni"), ("ssh", "systemctl start patroni")
            meta["targets"] = targets
            t_inject = events.log("runner", "inject", ",".join(targets))
            pending_recover = True
            do_action(lab, inject, targets, events, "inject", args.observe)
            # Weryfikacja skutku jak w run_once: "0 utraconych" znaczy coś tylko po prawdziwej awarii.
            deadline = min(time.time() + EFFECT_TIMEOUT, t_inject + args.observe)
            while not observer.effect_seen("db", targets, t_inject) and time.time() < deadline:
                time.sleep(0.5)
            if not observer.effect_seen("db", targets, t_inject):
                raise InjectionFailed(f"obserwator nie zobaczył skutku awarii (db) w ciągu {EFFECT_TIMEOUT} s")
            events.log("runner", "effect_seen", "db")
            sleep_until(t_inject + args.observe)
            # Opóźnienie zdjęte przed naprawą: wyłączony węzeł i tak wraca bez niego (tc nie przeżywa restartu).
            alive = [n for n in lab.nodes if inject[0] == "ssh" or n not in targets]
            netem_clear(lab, events, alive)
            events.log("runner", "recover", ",".join(targets))
            do_action(lab, recover, targets, events, "recover", args.observe)
            pending_recover = False
            healthy = wait_region_healthy(lab, events, args.heal_timeout)
            time.sleep(args.after)
    except Exception as exc:  # noqa: BLE001 - każdy błąd = przebieg nieważny; powód trafia do meta.json
        invalid_reason = f"{type(exc).__name__}: {exc}"
        events.log("runner", "invalid", invalid_reason[:300])
    finally:
        for p, wait in ((prober, None), (prober_db, args.pg_timeout + 30)):
            if p:
                stop_prober(p, args, wait)
        if pending_recover:  # awaria mogła zajść, choć przebieg się nie udał - naprawa "best effort"
            try:
                do_action(lab, recover, targets, events, "recover", args.observe)
                healthy = wait_region_healthy(lab, events, args.heal_timeout)
            except Exception as exc:  # noqa: BLE001 - nie maskuje przyczyny nieważności
                events.log("runner", "recover_failed", str(exc)[:300])
        left = netem_clear(lab, events)
        events.log("runner", "end")
        if observer:
            observer.stop()
        events.close()
    meta["healthy_after_recovery"] = healthy
    meta["valid"] = invalid_reason is None
    if left:
        meta["netem_not_cleared"] = left
    if invalid_reason:
        meta["invalid_reason"] = invalid_reason
        print(f"\n!!! PRZEBIEG E10 NIEWAŻNY: {invalid_reason}")
    else:
        verify = verify_writes(lab, run_id, outdir / "probe.csv")
        verify_db = verify_writes(lab, f"{run_id}-db", outdir / "probe_db.csv")
        (outdir / "verify.json").write_text(json.dumps(verify, indent=2), encoding="utf-8")
        (outdir / "verify_db.json").write_text(json.dumps(verify_db, indent=2), encoding="utf-8")
        meta["verify_summary"] = {k: v for k, v in verify.items() if k != "lost_seqs"}
        meta["verify_db_summary"] = {k: v for k, v in verify_db.items() if k != "lost_seqs"}
        rtt_avg = [r["avg"] for r in meta["rtt_ms"].values() if r]
        print(f"  RTT lider -> repliki: {', '.join(f'{v:.2f}' for v in rtt_avg)} ms")
        if part == "latency":
            w = result["window"]
            for label, name in (("zapis prosto do bazy", "probe_db.csv"), ("przez LB", "probe.csv")):
                n, p50, p95 = quick_quantiles(outdir / name, w["t0"], w["t1"])
                print(f"  {label}: n={n} p50={p50} ms p95={p95} ms")
        for label, v in (("prosto do bazy", verify_db), ("przez LB", verify)):
            print(f"  Weryfikacja ({label}): utracone potwierdzone {v.get('lost_acked')}, "
                  f"niepotwierdzone a zapisane {v.get('unacked_but_present')} (potwierdzonych {v.get('acked')})")
    (outdir / "repl.json").write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    (outdir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Wyniki: {outdir}")
    if invalid_reason or not healthy:
        raise SystemExit("Przebieg E10 nieważny albo klaster nie wrócił do pełnej sprawności - przerywam serię. "
                         "Sprawdź lab status (stan wyjściowy: lab repl clear).")


def parse_repl_settings(args):
    """Ustawienia serii E10: latency - iloczyn --modes x --delays; loss/stall - lista --settings tryb:parametr."""
    if args.part == "latency":
        modes = [m.strip() for m in args.modes.split(",") if m.strip()]
        settings = [(m, float(d)) for m in modes for d in args.delays.split(",") if d.strip()]
    else:
        default = {"loss": "async:11.6,async:25,sync:25", "stall": "sync:hard,sync:graceful,async:hard"}
        settings = []
        for item in (args.settings or default[args.part]).split(","):
            mode, _, param = item.strip().partition(":")
            if args.part == "loss":
                settings.append((mode, float(param)))
            elif param in ("hard", "graceful"):
                settings.append((mode, param))
            else:
                raise SystemExit(f"stall: wariant awarii hard albo graceful, nie '{param}'")
    bad = [m for m, _ in settings if m not in ("async", "sync")]
    if bad or not settings:
        raise SystemExit(f"Ustawienia E10: tryb async albo sync (błędne: {bad or 'brak ustawień'})")
    return settings


def cpu_steal(text):
    """Udział steal [%] między dwoma odczytami linii "cpu" z /proc/stat: czas, w którym vCPU był gotowy do pracy,
    ale hiperwizor wykonywał inną maszynę (rywalizacja o fizyczny procesor na współdzielonym hoście)."""
    rows = [list(map(int, line.split()[1:9])) for line in text.splitlines() if line.startswith("cpu ")]
    if len(rows) < 2:
        return None
    delta = [b - a for a, b in zip(rows[0], rows[1])]  # user nice system idle iowait irq softirq steal
    return round(100 * delta[7] / sum(delta), 3) if sum(delta) else None


def parse_fsync(text):
    """pg_test_fsync: pierwszy wynik fdatasync (sekcja "one 8kB write") - metoda domyślna PostgreSQL na Linuksie."""
    m = re.search(r"fdatasync\s+([\d.]+) ops/sec\s+(\d+) usecs/op", text)
    return {"fdatasync_ops_s": float(m.group(1)), "fdatasync_us": int(m.group(2))} if m else None


def save_environment(lab):
    """Odcisk środowiska na starcie serii: każde odtworzenie infrastruktury to inne hosty, a latencja potrafi się
    różnić między sesjami o ~15 ms, więc zapisujemy, na czym dana seria szła - RTT między węzłami i z ops,
    steal CPU w oknie 5 s i czas fdatasync (pg_test_fsync, tylko węzły z PostgreSQL)."""
    snap = {"t": time.time(), "nodes": lab.nodes, "db": lab.db, "backup": lab.backup}
    try:
        with ThreadPoolExecutor(max_workers=2 * len(lab.nodes) + 1) as pool:
            rtt = {n: pool.submit(measure_rtt, lab, n, 20) for n in lab.nodes}
            steal = {n: pool.submit(ssh, lab.ssh_ip(n), STEAL_CMD) for n in lab.nodes}
            ops = pool.submit(subprocess.run, ["sh", "-c", STEAL_CMD], capture_output=True, text=True)
            snap["rtt_ms"] = {n: f.result() for n, f in rtt.items()}
            snap["steal_pct"] = {n: cpu_steal(f.result()[1]) for n, f in steal.items()}
            snap["steal_pct"]["ops"] = cpu_steal(ops.result().stdout)
        ping = {n: subprocess.run(["ping", "-c", "20", "-i", "0.2", "-q", ip], capture_output=True, text=True)
                for n, ip in lab.nodes.items()}
        snap["rtt_ops_ms"] = {n: parse_ping(p.stdout) for n, p in ping.items()}
        if lab.db:  # osobno, po pomiarze steal: test zapisu na dysk obciąża maszynę (~30 s)
            with ThreadPoolExecutor(max_workers=len(lab.nodes)) as pool:
                fsync = {n: pool.submit(ssh, lab.ssh_ip(n), FSYNC_CMD, 180) for n in lab.nodes}
                snap["fsync"] = {n: parse_fsync(f.result()[1]) for n, f in fsync.items()}
    except Exception as exc:  # noqa: BLE001 - odcisk jest pomocniczy, nie może zatrzymać serii
        snap["error"] = f"{type(exc).__name__}: {exc}"
    outdir = lab.results_dir / "_srodowisko"
    outdir.mkdir(parents=True, exist_ok=True)
    path = outdir / f"{time.strftime('%Y%m%d-%H%M%S')}.json"
    path.write_text(json.dumps(snap, indent=2, ensure_ascii=False), encoding="utf-8")
    rtt_pairs = [f"{a}->{b} {r['avg']:.2f}" for a, rs in (snap.get("rtt_ms") or {}).items()
                 for b, r in rs.items() if r]
    print(f"Odcisk środowiska: {path}\n  RTT [ms]: {', '.join(rtt_pairs) or '-'}\n"
          f"  steal [%]: {snap.get('steal_pct')}\n  fsync: {snap.get('fsync', '-')}"
          + (f"\n  BŁĄD: {snap['error']}" if "error" in snap else ""))
    return snap


# --------------------------------------------------------------------------- E4: parametry health checka LB

def lb_service(lab):
    """Usługa HTTP load balancera (listen_port 80) świeżo z API: (id LB, health check)."""
    lb = lab.hz.load_balancer(lab.lb_name)
    for svc in (lb or {}).get("services", []):
        if svc.get("listen_port") == LB_LISTEN_PORT:
            return lb["id"], svc["health_check"]
    raise SystemExit(f"Brak usługi :{LB_LISTEN_PORT} na load balancerze {lab.lb_name} (czy infra jest postawiona?)")


def fmt_hc(hc):
    return f"interwał {hc['interval']} s / timeout {hc['timeout']} s / próby {hc['retries']}"


def lb_set_health(lab, setting):
    """Ustawia interwał, timeout i liczbę prób health checka (reszta bez zmian) i sprawdza, że zadziałało: akcja
    API zakończona, a konfiguracja ODCZYTANA z API równa żądanej (kontrola manipulacji, jak ping w E10)."""
    t0 = time.time()
    lb_id, hc = lb_service(lab)
    action = lab.hz.lb_update_health(lb_id, LB_LISTEN_PORT, {**hc, **setting})
    action = lab.hz.wait_action(action, API_ACTION_TIMEOUT, "load_balancers")
    if action["status"] != "success":
        raise SystemExit(f"Zmiana health checka LB nie powiodła się: {action['status']} {action.get('error')}")
    applied = {k: lb_service(lab)[1].get(k) for k in setting}
    if applied != dict(setting):
        raise SystemExit(f"Health check po zmianie: {applied}, a żądano {setting}")
    return {"requested": dict(setting), "applied": applied, "action_id": action["id"],
            "action_s": round(time.time() - t0, 2)}


def lb_guard_check():
    if LB_GUARD.exists():
        raise SystemExit(f"Health check LB zmieniony przez serię E4, która się nie zakończyła ({LB_GUARD}) - "
                         "najpierw: lab lb restore")


def lb_restore(lab):
    """Przywraca health check sprzed serii E4 (zapisany w pliku-strażniku) i dopiero wtedy usuwa strażnika."""
    saved = json.loads(LB_GUARD.read_text(encoding="utf-8"))["health_check"]
    info = lb_set_health(lab, saved)
    LB_GUARD.unlink()
    return info


def refuse_leftovers(lab):
    """Pozostałości po E10 (opóźnienie netem, replikacja synchroniczna) i E4 (zmieniony health check LB) po cichu
    zmieniłyby wyniki innych eksperymentów - seria startuje tylko ze stanu wyjściowego."""
    active = netem_active(lab)
    if active:
        raise SystemExit(f"Na węzłach jest opóźnienie netem (E10): {sorted(active)} - najpierw: lab repl clear")
    if lab.db and (lab.patroni_config() or {}).get("synchronous_mode"):
        raise SystemExit("Replikacja synchroniczna włączona (E10), a etap 2 mierzymy w asynchronicznej - "
                         "najpierw: lab repl clear")
    lb_guard_check()


def parse_lb_settings(text, hc_timeout):
    """'3/2,5/2' -> [{interval: 3, timeout: 2, retries: 2}, ...]: interwał/próby[/timeout] w s. Timeout domyślnie
    stały (--hc-timeout): musi być mniejszy niż interwał, więc przy interwale 3 s timeout nie może wynosić 3 s."""
    out = []
    for item in text.split(","):
        try:
            parts = [int(x) for x in item.strip().split("/")]
        except ValueError:
            raise SystemExit(f"Ustawienie '{item}': oczekiwano interwał/próby[/timeout], np. 5/2") from None
        if len(parts) == 2:
            parts.append(hc_timeout)
        if len(parts) != 3 or min(parts) < 1:
            raise SystemExit(f"Ustawienie '{item}': oczekiwano interwał/próby[/timeout] (liczby całkowite >= 1)")
        interval, retries, timeout = parts
        if timeout >= interval:
            raise SystemExit(f"Ustawienie '{item}': timeout {timeout} s musi być mniejszy niż interwał {interval} s")
        out.append({"interval": interval, "timeout": timeout, "retries": retries})
    if len({tuple(s.values()) for s in out}) != len(out):
        raise SystemExit(f"Powtórzone ustawienie w '{text}'")
    return out


# --------------------------------------------------------------------------- polecenia

def code_hashes(lab):
    """sha256 narzędzi, którymi zrobiono przebieg (do meta.json). Bez 1. linii: push-tools.sh podmienia na OPS
    shebang (na Pythona z venv), a hash ma się zgadzać z plikiem w repozytorium."""
    out = {}
    for path in (Path(__file__).resolve(), Path(lab.prober)):
        try:
            body = path.read_bytes().split(b"\n", 1)[-1]
            out[path.name] = hashlib.sha256(body).hexdigest()
        except OSError:
            out[path.name] = None
    return out


def run_once(lab, args, name, rep, results_name=None, extra_meta=None):
    """Jeden przebieg scenariusza. results_name/extra_meta - dla serii z własnym katalogiem wyników
    i dodatkowymi polami meta.json (E4: e4-lb, ustawienie health checka)."""
    scn = SCENARIOS[name]
    # Losowe przesunięcie chwili awarii: Patroni odnawia blokadę co loop_wait, a LB sprawdza cele
    # co interwał - bez losowania kolejne przebiegi mogłyby trafiać w podobną fazę tych cykli.
    jitter = args.rng.uniform(0, args.jitter) if args.jitter > 0 else 0.0
    baseline = args.baseline + jitter
    targets = resolve_targets(lab, scn["target"], args.target)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    run_id = f"{name}-{stamp}"
    outdir = lab.results_dir / (results_name or name) / stamp
    outdir.mkdir(parents=True, exist_ok=True)
    events = EventLog(outdir / "events.csv")
    meta = {
        "scenario": name, "description": scn["desc"], "targets": targets, "rep": rep,
        "run_id": run_id, "mode": args.mode, "rate": args.rate, "timeout": args.timeout,
        "baseline_s": round(baseline, 3), "baseline_nominal_s": args.baseline,
        "jitter_max_s": args.jitter, "seed": args.seed, "series": getattr(args, "series", None),
        "observe_s": args.observe, "after_s": args.after,
        "lb_url": lab.lb_url, "nodes": lab.nodes, "db": lab.db, "backup": lab.backup,
        "lb_config": lab.lb_config(), "patroni_config": lab.patroni_config(),
        "code_sha256": code_hashes(lab), **(extra_meta or {}),
    }
    observer = Observer(lab, events)
    observer.start()
    prober = start_prober(lab, args, run_id, outdir,
                          baseline + args.observe + args.heal_timeout + args.after + 30)
    healthy = False
    invalid_reason = None
    try:
        events.log("runner", "start", f"{name} cel={','.join(targets)} powtórzenie={rep} "
                                      f"baseline={baseline:.2f}s")
        time.sleep(baseline)
        t_inject = events.log("runner", "inject", ",".join(targets))
        try:
            do_action(lab, scn["inject"], targets, events, "inject", args.observe)
            # Weryfikacja skutku: "0 błędów" znaczy coś tylko wtedy, gdy awaria NAPRAWDĘ nastąpiła.
            effect = scn.get("effect")
            if effect:
                deadline = min(time.time() + EFFECT_TIMEOUT, t_inject + args.observe)
                while not observer.effect_seen(effect, targets, t_inject) and time.time() < deadline:
                    time.sleep(0.5)
                if not observer.effect_seen(effect, targets, t_inject):
                    raise InjectionFailed(f"obserwator nie zobaczył skutku awarii ({effect}) "
                                          f"w ciągu {EFFECT_TIMEOUT} s")
                events.log("runner", "effect_seen", effect)
            else:
                events.log("runner", "effect_unverified", "brak automatycznej weryfikacji skutku")
            sleep_until(t_inject + args.observe)
            if scn["recover"]:
                events.log("runner", "recover", ",".join(targets))
                do_action(lab, scn["recover"], targets, events, "recover", args.observe)
        except InjectionFailed as exc:
            invalid_reason = str(exc)
            events.log("runner", "invalid", invalid_reason)
            # Na wszelki wypadek próbujemy naprawy - awaria mogła zajść, choć jej nie potwierdziliśmy.
            if scn["recover"]:
                try:
                    do_action(lab, scn["recover"], targets, events, "recover", args.observe)
                except Exception as rexc:  # noqa: BLE001 - naprawa "best effort", nie maskuje przyczyny
                    events.log("runner", "recover_failed", str(rexc))
        if invalid_reason is None:
            healthy = wait_healthy(lab, events, args.heal_timeout)
            time.sleep(args.after)
    finally:
        events.log("runner", "end")
        stop_prober(prober, args)
        observer.stop()
        events.close()
    meta["healthy_after_recovery"] = healthy
    meta["valid"] = invalid_reason is None
    meta["effect_verified"] = invalid_reason is None and bool(scn.get("effect"))
    if invalid_reason:
        meta["invalid_reason"] = invalid_reason
        print(f"\n!!! PRZEBIEG NIEWAŻNY: {invalid_reason}\n"
              f"!!! Wyniki zostają zapisane (do diagnozy), ale analyze.py je pomija.")
    if args.mode == "write" and invalid_reason is None:
        verify = verify_writes(lab, run_id, outdir / "probe.csv")
        (outdir / "verify.json").write_text(json.dumps(verify, indent=2), encoding="utf-8")
        meta["verify_summary"] = {k: v for k, v in verify.items() if k != "lost_seqs"}
        print(f"  Weryfikacja zapisów: {meta['verify_summary']}")
    (outdir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Wyniki: {outdir}")
    if invalid_reason:
        raise SystemExit("Przebieg nieważny - przerywam serię. Sprawdź stan systemu (lab status) "
                         "i akcje w panelu Hetznera, zanim uruchomisz kolejne przebiegi.")
    return healthy


def cmd_run(lab, args):
    """Seria: --reps rund, w każdej rundzie każdy scenariusz raz, w losowej kolejności (bloki).
    Dzięki temu dryf w czasie (obciążenie chmury, sąsiednie maszyny) rozkłada się na wszystkie
    scenariusze, zamiast udawać różnicę między nimi. Ziarno w meta.json = kolejność do odtworzenia."""
    scenarios = list(dict.fromkeys(args.scenario))  # bez powtórzeń, kolejność z wiersza poleceń
    modes = {}
    for name in scenarios:
        modes[name] = args.mode or ("write" if name.startswith(("db-", "dcs-")) else "info")
        if modes[name] != "info" and not lab.db:
            raise SystemExit(f"{name}: tryb read/write wymaga etapu 2 (baza). Użyj --mode info.")
    refuse_leftovers(lab)
    if args.seed is None:
        args.seed = random.SystemRandom().randrange(2**31)
    args.rng = random.Random(args.seed)
    total, done = args.reps * len(scenarios), 0
    print(f"Seria: {', '.join(scenarios)} x {args.reps} = {total} przebiegów, ziarno {args.seed}, "
          f"losowe przesunięcie awarii 0-{args.jitter} s")
    if total > 1:
        save_environment(lab)
    for rep in range(1, args.reps + 1):
        order = args.rng.sample(scenarios, len(scenarios))
        for pos, name in enumerate(order, start=1):
            done += 1
            print(f"\n=== {name}: runda {rep}/{args.reps}, przebieg {done}/{total} ===")
            problems = health_problems(lab)
            if problems:
                print("System nie jest w pełni sprawny:", "; ".join(problems), "- czekam...")
                if not wait_healthy(lab, EventLog(), args.heal_timeout):
                    raise SystemExit("System nie wrócił do pełnej sprawności - przerywam serię.")
            run_args = argparse.Namespace(**vars(args))
            run_args.mode = modes[name]
            run_args.series = {"scenarios": scenarios, "round": rep, "position": pos,
                               "order": order, "index": done, "total": total}
            if not run_once(lab, run_args, name, rep):
                raise SystemExit("Po przebiegu system nie wrócił do pełnej sprawności - przerywam serię.")
            if done < total:
                time.sleep(args.cooldown)


def cmd_status(lab, _args):
    print(f"LB {lab.lb_name}: {lab.lb_url}")
    for name, ip in lab.nodes.items():
        print(f"  aplikacja {name} ({ip}): {Observer.app_state(ip)}")
    if lab.hz:
        try:
            for name, st in lab.hz.lb_health(lab.lb_name).items():
                print(f"  cel LB {name}: {st}")
            print(f"  health check LB: {fmt_hc(lb_service(lab)[1])}")
        except httpx.HTTPError as exc:
            print(f"  API Hetznera: błąd {exc}")
    cluster = lab.patroni()
    if cluster is None:
        print("Patroni: brak (etap 1) albo klaster nie odpowiada")
    else:
        print("Patroni:")
        for m in patroni_members(cluster):
            print(f"  {m['name']:4} {m.get('role', ''):13} {m.get('state', ''):10} "
                  f"timeline={m.get('timeline', '-')} lag={m.get('lag', '-')}")
    problems = health_problems(lab)
    # Stan wyjściowy dla wszystkich eksperymentów poza E10: bez opóźnienia netem, replikacja asynchroniczna.
    sync = bool(lab.db and cluster is not None and (lab.patroni_config() or {}).get("synchronous_mode"))
    print(f"Replikacja (DCS): {'SYNCHRONICZNA' if sync else 'asynchroniczna'}")
    netem = netem_query(lab, NETEM_SHOW)
    unknown = {n: r for n, r in netem.items() if not r.isdigit()}
    if unknown:
        print(f"  netem: nie udało się sprawdzić {unknown}")
    active = sorted(n for n, r in netem.items() if r.isdigit() and int(r) > 0)
    if active:
        problems.append(f"opóźnienie netem na {active} (lab repl clear)")
    if sync:
        problems.append("replikacja synchroniczna (lab repl clear)")
    if LB_GUARD.exists():
        problems.append("health check LB zmieniony przez niedokończoną serię E4 (lab lb restore)")
    if lab.hz:
        try:
            left = [s["name"] for s in e14_leftovers(lab)]
        except httpx.HTTPError as exc:
            left = []
            print(f"  serwery E14: błąd API {exc}")
        if left:
            problems.append(f"serwer E14 po przerwanym przebiegu {left} - poza stanem Terraforma "
                            "(lab restore --cleanup)")
    print("\nSTAN: OK - gotowe do eksperymentu" if not problems else "\nSTAN: " + "; ".join(problems))


def cmd_pitr(lab, args):
    """E12 (etap 3): HA nie chroni przed błędem logicznym - replikacja kopiuje DELETE w milisekundy, ratuje
    dopiero odtworzenie do punktu w czasie (PITR) z kopii i archiwum WAL na osobnym serwerze."""
    if not lab.db or lab.backup != "true":
        raise SystemExit("E12 wymaga bazy i archiwizacji WAL (enable_db i enable_backup - etykiety db/backup).")
    lb_guard_check()
    pitr = aux_server(lab, PITR_SERVER)
    if not pitr:
        raise SystemExit("Brak serwera pitr - ustaw enable_pitr = true i zrób terraform apply.")
    args.mode = "write"
    if args.seed is None:
        args.seed = random.SystemRandom().randrange(2**31)
    args.rng = random.Random(args.seed)
    print(f"E12: {args.reps} przebieg(i), ziarno {args.seed}, cel PITR = chwila błędu - {args.target_offset} s")
    for rep in range(1, args.reps + 1):
        print(f"\n=== e12-pitr: przebieg {rep}/{args.reps} ===")
        problems = health_problems(lab)
        if problems:
            print("System nie jest w pełni sprawny:", "; ".join(problems), "- czekam...")
            if not wait_healthy(lab, EventLog(), args.heal_timeout):
                raise SystemExit("System nie wrócił do pełnej sprawności - przerywam serię.")
        run_pitr_once(lab, args, rep, pitr)
        if rep < args.reps:
            time.sleep(args.cooldown)


def cmd_dr(lab, args):
    """E13 (etap 3): awaria całego regionu A -> promocja ciepłej rezerwy dr1 w regionie B. Wariant bez DNS:
    klienci przechodzą do regionu B w chwili decyzji. Mierzy rozbicie RTO i utratę danych (RPO)."""
    if not lab.db or lab.backup != "true":
        raise SystemExit("E13 wymaga bazy i archiwizacji WAL (enable_db i enable_backup - etykiety db/backup).")
    lb_guard_check()
    dr = aux_server(lab, DR_SERVER)
    if not dr:
        raise SystemExit("Brak serwera dr1 - ustaw enable_dr = true i zrób terraform apply.")
    args.mode = "write"
    if args.seed is None:
        args.seed = random.SystemRandom().randrange(2**31)
    args.rng = random.Random(args.seed)
    print(f"E13: {args.reps} przebieg(i), ziarno {args.seed}, potwierdzenie awarii {args.confirm} s, "
          f"baseline {args.baseline} s + 0..{args.jitter} s")
    for rep in range(1, args.reps + 1):
        print(f"\n=== e13-dr: przebieg {rep}/{args.reps} ===")
        problems = health_problems(lab)
        if problems:
            print("System nie jest w pełni sprawny:", "; ".join(problems), "- czekam...")
            if not wait_healthy(lab, EventLog(), args.heal_timeout):
                raise SystemExit("System nie wrócił do pełnej sprawności - przerywam serię.")
        run_dr_once(lab, args, rep, dr)
        if rep < args.reps:
            time.sleep(args.cooldown)


def cmd_restore(lab, args):
    """E14 (etap 3): awaria całego regionu A -> serwer w regionie B tworzony od zera po decyzji, baza odtworzona
    z kopii w buckecie (strategia „kopia i odtworzenie”, bez stałej rezerwy). Metryki jak w E13 (`lab dr`) plus
    fazy tworzenia serwera; decyzja to ta sama polityka (--confirm)."""
    if args.cleanup:
        left = e14_leftovers(lab)
        for srv in left:
            act = lab.hz.wait_action(lab.hz.delete_server(srv["id"]), API_ACTION_TIMEOUT)
            print(f"Usunięty serwer E14 {srv['name']} ({srv['id']}): {act['status']}")
        if not left:
            print("Brak pozostałych serwerów E14.")
        return
    if not lab.db or lab.backup != "true":
        raise SystemExit("E14 wymaga bazy i archiwizacji WAL (enable_db i enable_backup - etykiety db/backup).")
    lb_guard_check()
    cfg = e14_config()
    if not cfg:
        raise SystemExit(f"Brak {E14_DIR}/server.json albo user_data.yaml - ustaw enable_dr = true, zrób terraform "
                         "apply i ./scripts/push-tools.sh.")
    spec, user_data = cfg
    args.mode = "write"
    if args.seed is None:
        args.seed = random.SystemRandom().randrange(2**31)
    args.rng = random.Random(args.seed)
    print(f"E14: {args.reps} przebieg(i), ziarno {args.seed}, potwierdzenie awarii {args.confirm} s, "
          f"baseline {args.baseline} s + 0..{args.jitter} s, serwer {spec['name']} ({spec['location']})")
    for rep in range(1, args.reps + 1):
        print(f"\n=== {E14_NAME}: przebieg {rep}/{args.reps} ===")
        left = e14_leftovers(lab)
        if left:
            raise SystemExit(f"Serwer E14 z poprzedniego przebiegu: {[s['name'] for s in left]} - najpierw "
                             "lab restore --cleanup.")
        problems = health_problems(lab)
        if problems:
            print("System nie jest w pełni sprawny:", "; ".join(problems), "- czekam...")
            if not wait_healthy(lab, EventLog(), args.heal_timeout):
                raise SystemExit("System nie wrócił do pełnej sprawności - przerywam serię.")
        run_restore_once(lab, args, rep, spec, user_data)
        if rep < args.reps:
            time.sleep(args.cooldown)


def cmd_repl(lab, args):
    """E10 (P2/H3): replikacja synchroniczna vs asynchroniczna. Odległość emulowana opóźnieniem netem na ruchu
    węzeł <-> węzeł; główna miara = zapis prosto do bazy przez stałe połączenia (prober pg), obok prober przez
    LB (widok klienta). Części: latency (koszt w czasie zapisu), loss (twarda awaria lidera - utrata
    potwierdzonych zapisów), stall (awaria repliki - przerwa w zatwierdzaniu)."""
    if args.part == "clear":
        left = netem_clear(lab)
        if lab.db:
            set_sync_mode(lab, EventLog(), False)
        print("Stan wyjściowy: bez opóźnienia netem" + (", replikacja asynchroniczna." if lab.db else ".")
              + (f" UWAGA, niepotwierdzone na: {left}" if left else ""))
        return
    if not lab.db:
        raise SystemExit("E10 wymaga bazy (enable_db = true).")
    lb_guard_check()
    if lab.backup == "true" and not args.allow_backup:
        raise SystemExit("Projekt E10: sesja BEZ archiwizacji WAL (enable_backup = false, jak E7) - inaczej nowa "
                         "zmienna przy porównaniu z E7. Świadome odstępstwo: --allow-backup.")
    rate, pool, timeout = REPL_PG_DEFAULTS[args.part]
    args.pg_rate = args.pg_rate or rate
    args.pg_pool = args.pg_pool or pool
    args.pg_timeout = args.pg_timeout or timeout
    args.mode = "write"
    settings = parse_repl_settings(args)
    if args.seed is None:
        args.seed = random.SystemRandom().randrange(2**31)
    args.rng = random.Random(args.seed)
    total, done = args.reps * len(settings), 0
    print(f"E10 {args.part}: {len(settings)} ustawień x {args.reps} = {total} przebiegów, ziarno {args.seed}; "
          f"zapis prosto do bazy {args.pg_rate}/s (pula {args.pg_pool}, limit {args.pg_timeout} s), "
          f"prober LB {args.rate}/s")
    save_environment(lab)
    try:
        for rep in range(1, args.reps + 1):
            # W każdej rundzie każde ustawienie raz, w losowej kolejności: dryf środowiska rozkłada się na
            # wszystkie ustawienia, zamiast udawać różnicę między nimi.
            order = args.rng.sample(settings, len(settings))
            for pos, setting in enumerate(order, start=1):
                done += 1
                print(f"\n=== e10 {args.part} {setting[0]} {setting[1]}: runda {rep}/{args.reps}, "
                      f"przebieg {done}/{total} ===")
                problems = health_problems(lab)
                if problems:
                    print("System nie jest w pełni sprawny:", "; ".join(problems), "- czekam...")
                    if not wait_healthy(lab, EventLog(), args.heal_timeout):
                        raise SystemExit("System nie wrócił do pełnej sprawności - przerywam serię.")
                series = {"part": args.part, "settings": settings, "round": rep, "position": pos,
                          "order": order, "index": done, "total": total}
                run_repl_once(lab, args, setting, rep, series)
                if done < total:
                    time.sleep(args.cooldown)
    finally:
        # Stan wyjściowy jak w E7-E9: bez opóźnienia, replikacja asynchroniczna (także po przerwaniu serii).
        left = netem_clear(lab)
        try:
            set_sync_mode(lab, EventLog(), False)
        except Exception as exc:  # noqa: BLE001 - komunikat zamiast maskowania przyczyny przerwania serii
            print(f"UWAGA: nie udało się przywrócić replikacji asynchronicznej ({exc}) - lab repl clear")
        if left:
            print(f"UWAGA: netem niepotwierdzony jako zdjęty na: {left} - lab repl clear")


def cmd_lb(lab, args):
    """E4 (P1/H1): czas wykrycia awarii przez LB w funkcji parametrów health checka. Przed każdym przebiegiem
    runner ustawia health check przez API (w każdej rundzie losowa kolejność par ustawienie x scenariusz),
    odczytuje go z powrotem (meta.json), a po serii przywraca ustawienia wyjściowe."""
    if not lab.hz:
        raise SystemExit("E4 wymaga API Hetznera (HCLOUD_TOKEN).")
    if args.lb_cmd == "restore":
        if not LB_GUARD.exists():
            print(f"Nic do przywrócenia (brak {LB_GUARD}). Health check: {fmt_hc(lb_service(lab)[1])}")
            return
        print(f"Przywrócono health check sprzed serii E4: {fmt_hc(lb_restore(lab)['applied'])}")
        return
    refuse_leftovers(lab)
    settings = parse_lb_settings(args.settings, args.hc_timeout)
    scenarios = list(dict.fromkeys(args.scenario))
    pairs = [(setting, name) for setting in settings for name in scenarios]
    if args.seed is None:
        args.seed = random.SystemRandom().randrange(2**31)
    args.rng = random.Random(args.seed)
    args.mode = "info"
    original = {k: lb_service(lab)[1][k] for k in ("interval", "timeout", "retries")}
    LB_GUARD.write_text(json.dumps({"lb": lab.lb_name, "listen_port": LB_LISTEN_PORT, "health_check": original,
                                    "t": time.time()}), encoding="utf-8")
    total, done = args.reps * len(pairs), 0
    print(f"E4: {len(settings)} ustawień x {len(scenarios)} scenariusz(e) x {args.reps} = {total} przebiegów, "
          f"ziarno {args.seed}, cel {args.target or 'domyślny scenariusza'}; health check przed serią: "
          f"{fmt_hc(original)}")
    try:
        save_environment(lab)
        for rep in range(1, args.reps + 1):
            # W każdej rundzie każda para raz, w losowej kolejności (jak lab run): dryf środowiska rozkłada się
            # na wszystkie ustawienia, zamiast udawać różnicę między nimi.
            order = args.rng.sample(pairs, len(pairs))
            for pos, (setting, name) in enumerate(order, start=1):
                done += 1
                print(f"\n=== e4 {name}, {fmt_hc(setting)}: runda {rep}/{args.reps}, przebieg {done}/{total} ===")
                change = lb_set_health(lab, setting)
                # Nowe ustawienie ma się ustalić przed baseline: wszystkie cele zdrowe + 2 interwały sprawdzeń.
                if not wait_healthy(lab, EventLog(), args.heal_timeout):
                    raise SystemExit("Po zmianie health checka system nie jest w pełni sprawny - przerywam serię.")
                time.sleep(2 * setting["interval"])
                run_args = argparse.Namespace(**vars(args))
                run_args.series = {"settings": settings, "scenarios": scenarios, "round": rep, "position": pos,
                                   "order": [list(p) for p in order], "index": done, "total": total}
                extra = {"part": "e4", "lb_setting": setting, "lb_change": change}
                if not run_once(lab, run_args, name, rep, results_name=E4_NAME, extra_meta=extra):
                    raise SystemExit("Po przebiegu system nie wrócił do pełnej sprawności - przerywam serię.")
                if done < total:
                    time.sleep(args.cooldown)
    finally:
        try:
            print(f"\nHealth check przywrócony: {fmt_hc(lb_restore(lab)['applied'])}")
        except (Exception, SystemExit) as exc:  # noqa: BLE001 - komunikat zamiast maskowania przyczyny przerwania
            print(f"\nUWAGA: nie udało się przywrócić health checka ({exc}) - lab lb restore")


def cmd_manual(lab, args, phase):
    scn = SCENARIOS[args.scenario]
    action = scn["inject"] if phase == "inject" else scn["recover"]
    if action is None:
        print("Ten scenariusz nie ma kroku naprawy (system wraca sam).")
        return
    targets = resolve_targets(lab, scn["target"], args.target)
    try:
        do_action(lab, action, targets, EventLog(), phase, args.observe)
    except InjectionFailed as exc:
        raise SystemExit(f"Nie udało się: {exc}")


def main():
    p = argparse.ArgumentParser(description="Eksperymenty HA/DR (uruchamiaj na węźle OPS)")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list", help="lista scenariuszy")
    sub.add_parser("status", help="stan systemu")
    r = sub.add_parser("run", help="przebieg eksperymentu")
    r.add_argument("scenario", nargs="+", choices=SCENARIOS,
                   help="jeden albo kilka scenariuszy (kilka = seria z losową kolejnością w rundzie)")
    r.add_argument("--reps", type=int, default=1, help="liczba powtórzeń (rund)")
    r.add_argument("--jitter", type=float, default=10.0,
                   help="losowe wydłużenie baseline 0..J s = losowa chwila awarii (0 = wyłączone)")
    r.add_argument("--seed", type=int, default=None, help="ziarno losowania (domyślnie losowe)")
    r.add_argument("--mode", choices=["info", "read", "write"], default=None,
                   help="rodzaj ruchu (domyślnie: write dla db-*/dcs-*, info dla pozostałych)")
    r.add_argument("--rate", type=float, default=20, help="żądania na sekundę")
    r.add_argument("--timeout", type=float, default=2.0, help="limit czasu żądania [s]")
    r.add_argument("--baseline", type=int, default=30, help="czas przed awarią [s]")
    r.add_argument("--observe", type=int, default=60, help="czas od awarii do naprawy [s]")
    r.add_argument("--after", type=int, default=30, help="czas po powrocie do sprawności [s]")
    r.add_argument("--heal-timeout", type=int, default=300, help="maks. czas na powrót [s]")
    r.add_argument("--cooldown", type=int, default=20, help="przerwa między powtórzeniami [s]")
    r.add_argument("--target", help="nadpisanie celu, np. s2 (albo s2,s3)")
    for phase in ("inject", "recover"):
        q = sub.add_parser(phase, help=f"ręczne {phase} wybranego scenariusza")
        q.add_argument("scenario", choices=SCENARIOS)
        q.add_argument("--target")
        q.add_argument("--observe", type=int, default=60, help="czas odcięcia dla *-isolate [s]")
    e = sub.add_parser("pitr", help="E12: błąd logiczny (DELETE bez WHERE) -> PITR na serwerze pitr")
    e.add_argument("--reps", type=int, default=1, help="liczba przebiegów")
    e.add_argument("--seed", type=int, default=None, help="ziarno losowania (domyślnie losowe)")
    e.add_argument("--jitter", type=float, default=10.0, help="losowe wydłużenie baseline 0..J s")
    e.add_argument("--baseline", type=int, default=30, help="czas przed błędem [s]")
    e.add_argument("--observe", type=int, default=60, help="czas od błędu do rozpoczęcia odtwarzania [s]")
    e.add_argument("--after", type=int, default=30, help="czas po scaleniu [s]")
    e.add_argument("--target-offset", type=float, default=1.0,
                   help="cel PITR = chwila tuż przed DELETE minus tyle sekund")
    e.add_argument("--rate", type=float, default=20, help="żądania na sekundę")
    e.add_argument("--timeout", type=float, default=2.0, help="limit czasu żądania [s]")
    e.add_argument("--heal-timeout", type=int, default=300, help="maks. czas na powrót [s]")
    e.add_argument("--cooldown", type=int, default=20, help="przerwa między przebiegami [s]")
    d = sub.add_parser("dr", help="E13: awaria całego regionu A -> promocja rezerwy dr1 w regionie B")
    d.add_argument("--reps", type=int, default=1, help="liczba przebiegów")
    d.add_argument("--seed", type=int, default=None, help="ziarno losowania (domyślnie losowe)")
    d.add_argument("--baseline", type=int, default=90,
                   help="ruch przed awarią [s] - co najmniej archive_timeout, żeby objąć pełny cykl archiwizacji")
    d.add_argument("--jitter", type=float, default=60.0,
                   help="losowe wydłużenie baseline 0..J s - losowa faza awarii w cyklu archiwizacji")
    d.add_argument("--confirm", type=int, default=30,
                   help="ile sekund region A musi być niedostępny przed decyzją o przełączeniu (polityka)")
    d.add_argument("--observe", type=int, default=30, help="ruch w regionie B od decyzji [s]")
    d.add_argument("--rate", type=float, default=20, help="żądania na sekundę")
    d.add_argument("--timeout", type=float, default=2.0, help="limit czasu żądania [s]")
    d.add_argument("--heal-timeout", type=int, default=600, help="maks. czas na powrót regionu A [s]")
    d.add_argument("--cooldown", type=int, default=20, help="przerwa między przebiegami [s]")
    r = sub.add_parser("restore", help="E14: awaria regionu A -> serwer w regionie B od zera, baza z kopii")
    r.add_argument("--reps", type=int, default=1, help="liczba przebiegów")
    r.add_argument("--seed", type=int, default=None, help="ziarno losowania (domyślnie losowe)")
    r.add_argument("--baseline", type=int, default=90,
                   help="ruch przed awarią [s] - co najmniej archive_timeout, żeby objąć pełny cykl archiwizacji")
    r.add_argument("--jitter", type=float, default=60.0,
                   help="losowe wydłużenie baseline 0..J s - losowa faza awarii w cyklu archiwizacji")
    r.add_argument("--confirm", type=int, default=30,
                   help="ile sekund region A musi być niedostępny przed decyzją o przełączeniu (polityka)")
    r.add_argument("--observe", type=int, default=30, help="ruch w regionie B od pierwszego zapisu [s]")
    r.add_argument("--rate", type=float, default=20, help="żądania na sekundę")
    r.add_argument("--timeout", type=float, default=2.0, help="limit czasu żądania [s]")
    r.add_argument("--ready-timeout", type=int, default=E14_READY_TIMEOUT,
                   help="maks. czas od utworzenia serwera do końca jego cloud-init [s]")
    r.add_argument("--heal-timeout", type=int, default=600, help="maks. czas na powrót regionu A [s]")
    r.add_argument("--cooldown", type=int, default=20, help="przerwa między przebiegami [s]")
    r.add_argument("--cleanup", action="store_true",
                   help="tylko usuń serwery E14 pozostałe po przerwanym przebiegu (etykieta role=e14)")
    q = sub.add_parser("repl", help="E10: replikacja synchroniczna vs asynchroniczna (opóźnienie netem)")
    q.add_argument("part", choices=["latency", "loss", "stall", "clear"],
                   help="latency = koszt w czasie zapisu (bez awarii); loss = twarda awaria lidera; "
                        "stall = awaria repliki; clear = stan wyjściowy (bez netem, async)")
    q.add_argument("--modes", default="async,sync", help="latency: tryby replikacji")
    q.add_argument("--delays", default="0,1.2,5,11.6,25",
                   help="latency: opóźnienia d [ms] w jedną stronę (RTT między węzłami rośnie o 2d)")
    q.add_argument("--settings", help="loss: tryb:d, domyślnie async:11.6,async:25,sync:25; "
                                      "stall: tryb:hard|graceful, domyślnie sync:hard,sync:graceful,async:hard")
    q.add_argument("--reps", type=int, default=1, help="liczba rund (w każdej każde ustawienie raz, losowo)")
    q.add_argument("--seed", type=int, default=None, help="ziarno losowania (domyślnie losowe)")
    q.add_argument("--rate", type=float, default=20, help="prober przez LB: żądania na sekundę")
    q.add_argument("--timeout", type=float, default=2.0, help="prober przez LB: limit czasu żądania [s]")
    q.add_argument("--pg-rate", type=float, help="zapis prosto do bazy: zapisy/s (latency 20, loss 200, stall 5)")
    q.add_argument("--pg-pool", type=int, help="zapis prosto do bazy: stałe połączenia (16 / 64 / 10)")
    q.add_argument("--pg-timeout", type=float, help="zapis prosto do bazy: limit czasu [s] (2 / 2 / 120)")
    q.add_argument("--settle", type=int, default=10, help="latency: ruch przed pomiarem [s]")
    q.add_argument("--measure", type=int, default=60, help="latency: czas pomiaru [s]")
    q.add_argument("--baseline", type=int, default=30, help="loss/stall: ruch przed awarią [s]")
    q.add_argument("--jitter", type=float, default=10.0, help="loss/stall: losowe wydłużenie baseline 0..J s")
    q.add_argument("--observe", type=int, default=60, help="loss/stall: od awarii do naprawy [s]")
    q.add_argument("--after", type=int, default=20, help="loss/stall: ruch po powrocie do sprawności [s]")
    q.add_argument("--heal-timeout", type=int, default=300, help="maks. czas na powrót [s]")
    q.add_argument("--cooldown", type=int, default=15, help="przerwa między przebiegami [s]")
    q.add_argument("--allow-backup", action="store_true",
                   help="dopuść archiwizację WAL (odstępstwo od projektu E10)")
    b = sub.add_parser("lb", help="E4: parametry health checka LB - seria albo przywrócenie ustawień sprzed serii")
    lb_sub = b.add_subparsers(dest="lb_cmd", required=True)
    br = lb_sub.add_parser("run", help="seria: przed każdym przebiegiem runner ustawia health check przez API")
    br.add_argument("scenario", nargs="+", choices=[n for n in SCENARIOS if n.startswith(("app-", "node-"))],
                    help="scenariusz(e) etapu 1, np. app-freeze (kilka = pary ustawienie x scenariusz)")
    br.add_argument("--settings", default=E4_SETTINGS,
                    help=f"interwał/próby[/timeout] [s], po przecinku (domyślnie {E4_SETTINGS})")
    br.add_argument("--hc-timeout", type=int, default=2,
                    help="timeout health checka [s] - stały w całej serii, mniejszy niż każdy interwał")
    br.add_argument("--reps", type=int, default=1, help="liczba rund (w każdej każda para raz, losowo)")
    br.add_argument("--seed", type=int, default=None, help="ziarno losowania (domyślnie losowe)")
    br.add_argument("--jitter", type=float, default=10.0, help="losowe wydłużenie baseline 0..J s")
    br.add_argument("--rate", type=float, default=20, help="żądania na sekundę")
    br.add_argument("--timeout", type=float, default=2.0, help="limit czasu żądania probera [s]")
    br.add_argument("--baseline", type=int, default=30, help="czas przed awarią [s]")
    br.add_argument("--observe", type=int, default=60, help="czas od awarii do naprawy [s]")
    br.add_argument("--after", type=int, default=30, help="czas po powrocie do sprawności [s]")
    br.add_argument("--heal-timeout", type=int, default=300, help="maks. czas na powrót [s]")
    br.add_argument("--cooldown", type=int, default=20, help="przerwa między przebiegami [s]")
    br.add_argument("--target", help="nadpisanie celu, np. s2 (domyślnie cel scenariusza)")
    lb_sub.add_parser("restore", help="przywróć health check sprzed niedokończonej serii E4")
    sub.add_parser("env", help="odcisk środowiska (RTT, steal CPU, fsync) do $LAB_RESULTS_DIR/_srodowisko/")
    args = p.parse_args()

    if args.cmd == "list":
        for name, scn in SCENARIOS.items():
            print(f"{name:16} cel={scn['target']:8} {scn['desc']}")
        return
    lab = Lab(load_config())
    if args.cmd == "status":
        cmd_status(lab, args)
    elif args.cmd == "run":
        cmd_run(lab, args)
    elif args.cmd == "pitr":
        cmd_pitr(lab, args)
    elif args.cmd == "dr":
        cmd_dr(lab, args)
    elif args.cmd == "restore":
        cmd_restore(lab, args)
    elif args.cmd == "repl":
        cmd_repl(lab, args)
    elif args.cmd == "lb":
        cmd_lb(lab, args)
    elif args.cmd == "env":
        save_environment(lab)
    else:
        cmd_manual(lab, args, args.cmd)


if __name__ == "__main__":
    main()

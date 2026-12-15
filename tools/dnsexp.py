#!/usr/bin/env python3
"""
Wariant A E13 (DNS): po jakim czasie klienci trafiają do regionu B po przełączeniu rekordu DNS. Uruchamiany na OPS
(scripts/push-tools.sh wgrywa go jako polecenie `dnsexp`); osobne narzędzie - runner kampanii (`lab`) bez zmian.

Rekordy narzędzia w strefie Cloudflare (DNS_ZONE, domyślnie example.com), oznaczone komentarzem COMMENT:
  app.<strefa> - przez proxy Cloudflare: klient łączy się zawsze z brzegiem Cloudflare, zmienia się tylko źródło,
  dns.<strefa> - zwykły rekord (DNS-only), TTL 60 s (minimum Cloudflare w planie Free).
Region A = publiczny adres LB, region B = publiczny adres dr1 (port 80 -> aplikacja :8000; Terraform: enable_dns).
Region A w czasie pomiaru działa - mierzymy samo przekierowanie, nie awarię (RTO od strony klienta = RTO z E13
+ czas przekierowania); wyjątek: proxied --outage (niżej).

proxied (--reps N; kierunek: z regionu, na który wskazuje rekord, do drugiego - kolejne przebiegi na zmianę):
  żądania HTTPS przez Cloudflare co 1/--rate s, każde nowym połączeniem (open-loop, jak prober) -> faza bazowa
  --baseline + U(0, --jitter) s -> zmiana rekordu przez API -> żądania do chwili, gdy przez --stable s odpowiada
  tylko nowy region (pole site z odpowiedzi aplikacji); najdłużej --max s. Stan ustalony trwa co najmniej limit
  klienta + 10 s (zawieszone żądanie wraca najpóźniej po limicie).
proxied --outage a (sesja uzupełniająca 27.10): w przebiegach a -> b awaria regionu A przed zmianą rekordu -
  wyłączenie publicznego interfejsu LB przez API Hetznera (token z /etc/lab.env, LB po adresie DNS_ORIGIN_A; z
  internetu region nie odpowiada, węzły i sprawdzenia LB przez sieć prywatną działają). Skutek = pierwsze nieudane
  bezpośrednie żądanie z OPS na adres LB (direct.csv), zmiana rekordu --outage-lead s po skutku (polityka jak
  w E13/E14), po stanie ustalonym (bez błędów) włączenie interfejsu i czekanie na powrót regionu A - także po
  błędzie i przerwaniu. Przebiegi b -> a bez awarii. Limit klienta domyślnie 30 s (brzeg zgłasza niedostępne źródło
  dopiero po własnym limicie połączenia), przed 1. przebiegiem cisza --quiet s (domyślnie 125: wpisy brzegu
  z wcześniejszego ruchu wygasają, więc odniesienie cyklu pamięci brzegu = 1. żądanie fazy bazowej).
dnsonly (--reps N):
  cisza --quiet s (domyślnie TTL + 10: pamięci podręczne resolwerów wygasają) -> po jednym zapytaniu do każdego
  resolwera i jedno żądanie HTTP (pamięci wypełnione tuż przed zmianą = najgorszy przypadek) -> zmiana rekordu ->
  co --interval s zapytanie do każdego resolwera i serwera autorytatywnego (własny klient DNS po UDP: chwile wysłania
  i odpowiedzi, TTL z odpowiedzi) i żądanie HTTP przez resolwer systemowy OPS (getaddrinfo: systemd-resolved ->
  resolwer Hetznera, czyli ścieżka zwykłego klienta) - do chwili, gdy wszędzie przez --stable s widać tylko nowy
  adres; najdłużej --max s.

Wyniki: $LAB_RESULTS_DIR/e13-dns/<RRRRMMDD-GGMMSS>/ (katalog na przebieg)
  meta.json  - parametry i podsumowanie (rekord, kierunek, adresy, chwile wywołania API, źródła, hash kodu),
  events.csv - zdarzenia (format jak w runnerze),
  http.csv   - żądania HTTP: site i węzeł z odpowiedzi, adres z resolwera (dnsonly), kolokacja Cloudflare (cf-ray),
  dns.csv    - tylko dnsonly: odpowiedzi serwerów DNS (faza check / prime / poll; adresy, TTL, rcode),
  direct.csv - tylko przebiegi z awarią: bezpośrednie żądania z OPS do źródła regionu A (skutek i powrót).
$LAB_RESULTS_DIR/e13-dns/_setup/<czas>.json - wynik `dnsexp setup` (serwery nazw, kolokacje, resolwer systemowy).
Konfiguracja: /root/dns/dns.env (push-tools.sh z wyjścia Terraforma dns_env: token API Cloudflare, strefa, adresy
regionów; plik 0600, token nie jest nigdzie wypisywany) i /etc/lab.env (LAB_RESULTS_DIR, jak runner).

Przykłady (na OPS; serie w tmux):
  dnsexp setup                  # rekordy na region A, kontrola źródeł, proxy, serwerów DNS i resolwerów
  dnsexp status                 # rekordy i odpowiedzi serwerów autorytatywnych teraz
  dnsexp proxied --reps 10      # ok. 7 min
  dnsexp proxied --reps 20 --outage a --seed 271002 --max 300 --jitter 120   # 10 z awarią + 10 bez, ok. 65 min
  dnsexp dnsonly --reps 5       # ok. 15 min
  dnsexp cleanup                # włączenie interfejsu LB, jeśli wyłączony; usunięcie rekordów narzędzia
"""
import argparse
import asyncio
import csv
import hashlib
import json
import os
import random
import socket
import struct
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace

import httpx

DNS_ENV = "/root/dns/dns.env"   # wgrywa scripts/push-tools.sh (wyjście Terraforma dns_env)
LAB_ENV = "/etc/lab.env"        # LAB_RESULTS_DIR, HCLOUD_TOKEN (jak runner)
CF_API = "https://api.cloudflare.com/client/v4"
HZ_API = "https://api.hetzner.cloud/v1"
RESULTS_NAME = "e13-dns"
# Narzędzie zmienia i usuwa tylko rekordy z tym komentarzem (limit komentarza w planie Free: 100 znaków).
COMMENT = "inz-dnsexp: wariant A E13 (tools/dnsexp.py)"
RECORDS = {"app": True, "dns": False}   # nazwa w strefie -> czy przez proxy Cloudflare
DNS_TTL = 60
# Resolwery publiczne, resolwery Hetznera (domyślne dla serwerów Hetznera, z DHCP) i resolwer systemowy OPS
# (systemd-resolved, 127.0.0.53: jego pamięć podręczna stoi przed resolwerem Hetznera).
RESOLVERS = ("cloudflare=1.1.1.1,google=8.8.8.8,quad9=9.9.9.9,hetzner1=185.12.64.1,hetzner2=185.12.64.2,"
             "system=127.0.0.53")
# Zwykły User-Agent: ochrona Cloudflare przed botami bywa uczulona na nagłówki bibliotek HTTP.
USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) inz-lab-dnsexp/1.0"
HTTP_TIMEOUT = 2.0
# Przebiegi z awarią: brzeg zgłasza niedostępne źródło (521/522) dopiero po własnym limicie połączenia; klient
# z limitem 2 s zrywałby żądania wcześniej, więc brzeg mógłby nigdy nie dojść do błędu połączenia.
OUTAGE_HTTP_TIMEOUT = 30.0
OUTAGE_QUIET = 125.0            # cisza przed serią z awarią [s]: dłużej niż pamięć brzegu (ok. 120 s, seria 26.10)
DIRECT_INTERVAL, DIRECT_TIMEOUT = 0.5, 1.0   # bezpośrednie żądania z OPS do źródła A: skutek awarii i powrót
HZ_STATE_TIMEOUT = 120.0        # maks. czekanie na stan interfejsu LB w API i na skutek / powrót źródła [s]
DNS_TIMEOUT = 1.0
DNS_A = 1
HTTP_FIELDS = ["seq", "t_send", "t_recv", "latency_ms", "ok", "status", "error", "site", "node", "ip", "colo",
               "cache"]
DNS_FIELDS = ["phase", "server", "kind", "ip", "t_send", "t_recv", "rcode", "answer", "ttl", "error"]

# Zegar pomiaru: czas epoki ze startu narzędzia + upływ zegara monotonicznego. Odstępy nie zależą od skoków zegara
# ściennego (krok NTP; w teście w WSL zegar ścienny cofał się o ~1,7 s w trakcie przebiegu), a chwile pozostają
# porównywalne z innymi danymi z OPS (monitoring, analyze.py warunki).
_EPOCH0, _MONO0 = time.time(), time.monotonic()


def now():
    return _EPOCH0 + (time.monotonic() - _MONO0)


# --------------------------------------------------------------------------- konfiguracja

def read_env(path):
    out = {}
    try:
        text = Path(path).read_text(encoding="utf-8")
    except FileNotFoundError:
        return out
    for line in text.splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, val = line.split("=", 1)
            out[key.strip()] = val.strip().strip('"')
    return out


def parse_servers(text):
    """'nazwa=adres[:port],...' -> [(nazwa, adres, port)] (port domyślnie 53)."""
    out = []
    for item in filter(None, (s.strip() for s in text.split(","))):
        name, addr = item.split("=", 1)
        host, _, port = addr.partition(":")
        out.append((name, host, int(port or 53)))
    return out


class Config:
    def __init__(self):
        path = os.environ.get("DNSEXP_ENV", DNS_ENV)
        env, lab = read_env(path), read_env(LAB_ENV)
        missing = [k for k in ("CLOUDFLARE_API_TOKEN", "DNS_ORIGIN_A", "DNS_ORIGIN_B") if not env.get(k)]
        if missing:
            raise SystemExit(f"Brak {', '.join(missing)} w {path}: w tfvars enable_dns = true i cloudflare_api_token, "
                             f"potem terraform apply i ./scripts/push-tools.sh")
        self.token = env["CLOUDFLARE_API_TOKEN"]
        self.zone = env.get("DNS_ZONE") or "example.com"
        self.origins = {"a": env["DNS_ORIGIN_A"], "b": env["DNS_ORIGIN_B"]}
        self.results = Path(os.environ.get("LAB_RESULTS_DIR") or lab.get("LAB_RESULTS_DIR") or "/root/results")
        # Token Hetznera (tylko --outage, status i cleanup: interfejs LB regionu A) - jak w runnerze.
        self.hz_token = os.environ.get("HCLOUD_TOKEN") or lab.get("HCLOUD_TOKEN", "")
        # DNSEXP_* - tylko test na atrapach (inne adresy i porty); na OPS nieustawione.
        self.api = os.environ.get("DNSEXP_API", CF_API)
        self.hz_api = os.environ.get("DNSEXP_HZ_API", HZ_API)
        self.resolvers = parse_servers(os.environ.get("DNSEXP_RESOLVERS", RESOLVERS))
        self.auth = parse_servers(os.environ["DNSEXP_AUTH"]) if os.environ.get("DNSEXP_AUTH") else None
        self.proxied_url = os.environ.get("DNSEXP_PROXIED_URL") or f"https://app.{self.zone}/api/info"
        self.http_port = int(os.environ.get("DNSEXP_HTTP_PORT", "80"))
        system = os.environ.get("DNSEXP_SYSTEM_RESOLVER")
        self.system_resolver = parse_servers(f"system={system}")[0] if system else None

    def fqdn(self, label):
        return f"{label}.{self.zone}"

    def site_of(self, ip):
        return next((site for site, addr in self.origins.items() if addr == ip), None)


def code_sha256():
    """sha256 narzędzia bez 1. linii (push-tools.sh podmienia na OPS shebang) - jak code_hashes() w runnerze."""
    body = Path(__file__).resolve().read_bytes().split(b"\n", 1)[-1]
    return {"dnsexp.py": hashlib.sha256(body).hexdigest()}


# --------------------------------------------------------------------------- API Cloudflare

class CloudflareError(Exception):
    pass


class Cloudflare:
    """Minimalny klient API Cloudflare (v4). Token jest tylko w nagłówku - komunikaty błędów go nie zawierają."""

    def __init__(self, cfg):
        self.http = httpx.Client(base_url=cfg.api, timeout=15, headers={"Authorization": f"Bearer {cfg.token}"})
        self.zone_name = cfg.zone
        self._zone = None

    def call(self, method, path, **kwargs):
        r = self.http.request(method, path, **kwargs)
        try:
            body = r.json()
        except ValueError:
            body = {}
        if r.status_code >= 400 or not body.get("success"):
            errors = "; ".join(f"{e.get('code')}: {e.get('message')}" for e in body.get("errors") or [])
            raise CloudflareError(f"{method} {path}: HTTP {r.status_code} {errors or r.text[:200]}")
        return body.get("result")

    def verify(self):
        return self.call("GET", "/user/tokens/verify")

    def zone(self):
        if self._zone is None:
            found = self.call("GET", "/zones", params={"name": self.zone_name})
            if not found:
                raise CloudflareError(f"strefa {self.zone_name} niewidoczna dla tokenu (uprawnienie Zone:Read?)")
            self._zone = found[0]
        return self._zone

    def records(self, fqdn):
        return self.call("GET", f"/zones/{self.zone()['id']}/dns_records", params={"type": "A", "name": fqdn})

    def create(self, fqdn, ip, proxied, ttl):
        return self.call("POST", f"/zones/{self.zone()['id']}/dns_records",
                         json={"type": "A", "name": fqdn, "content": ip, "proxied": proxied,
                               "ttl": 1 if proxied else ttl, "comment": COMMENT})

    def update(self, record_id, **fields):
        return self.call("PATCH", f"/zones/{self.zone()['id']}/dns_records/{record_id}", json=fields)

    def delete(self, record_id):
        return self.call("DELETE", f"/zones/{self.zone()['id']}/dns_records/{record_id}")


def tool_record(cf, cfg, label):
    """Rekord A narzędzia albo None. Cudzy rekord o tej nazwie przerywa: narzędzie nie zmienia rekordów, których
    nie utworzyło."""
    found = cf.records(cfg.fqdn(label))
    if any(r.get("comment") != COMMENT for r in found):
        raise SystemExit(f"Rekord {cfg.fqdn(label)} istnieje, ale nie utworzył go dnsexp - nie ruszam go (usuń go "
                         f"w panelu Cloudflare albo wybierz inną strefę: dns_zone).")
    if len(found) > 1:
        raise SystemExit(f"Kilka rekordów A {cfg.fqdn(label)} - zostaw jeden (dnsexp cleanup, potem dnsexp setup).")
    return found[0] if found else None


def record_site(cfg, rec):
    site = cfg.site_of(rec["content"])
    if site is None:
        raise SystemExit(f"Rekord {rec['name']} wskazuje {rec['content']} - to nie adres regionu A ani B "
                         f"({cfg.origins}); najpierw dnsexp setup.")
    return site


def authoritative_servers(cf, cfg):
    """Serwery autorytatywne strefy (name_servers z API) -> [(nazwa, adres IPv4, 53)]."""
    if cfg.auth:
        return cfg.auth
    out = []
    for ns in cf.zone().get("name_servers") or []:
        ip = socket.getaddrinfo(ns, 53, socket.AF_INET, socket.SOCK_DGRAM)[0][4][0]
        out.append((f"auth-{ns.split('.')[0]}", ip, 53))
    if not out:
        raise SystemExit(f"API nie podało serwerów nazw strefy {cfg.zone} (name_servers)")
    return out


# --------------------------------------------------------------------------- API Hetznera (awaria regionu A)

class HetznerError(Exception):
    pass


class Hetzner:
    """Minimalny klient API Hetznera: publiczny interfejs LB regionu A (POST /load_balancers/{id}/actions/
    disable_public_interface | enable_public_interface, stan w public_net.enabled - jak w bibliotece hcloud-python).
    Token jest tylko w nagłówku - komunikaty błędów go nie zawierają."""

    def __init__(self, cfg):
        if not cfg.hz_token:
            raise SystemExit(f"Brak HCLOUD_TOKEN w {LAB_ENV} - interfejs LB regionu A wymaga API Hetznera.")
        self.http = httpx.Client(base_url=cfg.hz_api, timeout=15, headers={"Authorization": f"Bearer {cfg.hz_token}"})

    def call(self, method, path, **kwargs):
        r = self.http.request(method, path, **kwargs)
        try:
            body = r.json()
        except ValueError:
            body = {}
        if r.status_code >= 400:
            err = body.get("error") or {}
            raise HetznerError(f"{method} {path}: HTTP {r.status_code} {err.get('code', '')}: "
                               f"{err.get('message') or r.text[:200]}")
        return body

    def load_balancer_by_ip(self, ip):
        """LB z publicznym adresem IPv4 = ip (adres regionu A z dns.env) - bez osobnej konfiguracji."""
        page = 1
        while page:
            body = self.call("GET", "/load_balancers", params={"page": page, "per_page": 50})
            for lb in body.get("load_balancers") or []:
                if ((lb.get("public_net") or {}).get("ipv4") or {}).get("ip") == ip:
                    return lb
            page = ((body.get("meta") or {}).get("pagination") or {}).get("next_page")
        raise HetznerError(f"w projekcie nie ma LB z adresem publicznym {ip} (DNS_ORIGIN_A)")

    def load_balancer(self, lb_id):
        return self.call("GET", f"/load_balancers/{lb_id}")["load_balancer"]

    def public_interface(self, lb_id, enable):
        command = "enable_public_interface" if enable else "disable_public_interface"
        return self.call("POST", f"/load_balancers/{lb_id}/actions/{command}")["action"]

    def wait_public(self, lb_id, enabled, timeout=HZ_STATE_TIMEOUT):
        """Czeka, aż API pokaże stan interfejsu (public_net.enabled); chwila albo None po timeout."""
        deadline = now() + timeout
        while True:
            if bool(self.load_balancer(lb_id)["public_net"]["enabled"]) == enabled:
                return now()
            if now() > deadline:
                return None
            time.sleep(0.5)


def lb_public(hz, lb_id, enable):
    """Włączenie / wyłączenie interfejsu LB i czekanie na stan w API -> (akcja, chwila odpowiedzi API, chwila stanu
    albo None)."""
    action = hz.public_interface(lb_id, enable)
    t_api = now()
    return {k: action.get(k) for k in ("id", "command", "status")}, t_api, hz.wait_public(lb_id, enable)


# --------------------------------------------------------------------------- klient DNS (UDP, RFC 1035)

def dns_build(name, qtype, rd):
    qid = random.randrange(1 << 16)
    header = struct.pack("!HHHHHH", qid, 0x0100 if rd else 0, 1, 0, 0, 0)
    qname = b"".join(bytes([len(p)]) + p.encode("ascii") for p in name.rstrip(".").split(".")) + b"\0"
    return qid, header + qname + struct.pack("!HH", qtype, 1)


def dns_name(data, off):
    """Nazwa z wiadomości DNS (także skompresowana wskaźnikami, RFC 1035 4.1.4) -> (nazwa, przesunięcie za nią)."""
    labels, end = [], None
    for _ in range(128):  # zabezpieczenie przed pętlą wskaźników
        n = data[off]
        if n & 0xC0 == 0xC0:
            if end is None:
                end = off + 2
            off = ((n & 0x3F) << 8) | data[off + 1]
        elif n == 0:
            return ".".join(labels), off + 1 if end is None else end
        else:
            labels.append(data[off + 1:off + 1 + n].decode("ascii", "replace"))
            off += 1 + n
    raise ValueError("pętla wskaźników w nazwie DNS")


def dns_parse(data, qid):
    """Odpowiedź DNS -> {"rcode", "aa", "tc", "answers": [(typ, wartość, ttl)]}; ValueError przy złej odpowiedzi."""
    try:
        rid, flags, qdcount, ancount, _, _ = struct.unpack("!HHHHHH", data[:12])
        if rid != qid or not flags & 0x8000:
            raise ValueError("odpowiedź DNS nie pasuje do zapytania")
        off = 12
        for _ in range(qdcount):
            off = dns_name(data, off)[1] + 4
        answers = []
        for _ in range(ancount):
            off = dns_name(data, off)[1]
            rtype, _, ttl, rdlen = struct.unpack("!HHIH", data[off:off + 10])
            off += 10
            if rtype == DNS_A and rdlen == 4:
                answers.append((rtype, socket.inet_ntoa(data[off:off + 4]), ttl))
            elif rtype in (2, 5):  # NS, CNAME
                answers.append((rtype, dns_name(data, off)[0], ttl))
            off += rdlen
    except (struct.error, IndexError) as exc:
        raise ValueError(f"uszkodzona odpowiedź DNS: {exc}") from exc
    return {"rcode": flags & 0xF, "aa": bool(flags & 0x0400), "tc": bool(flags & 0x0200), "answers": answers}


async def dns_query(server, name, qtype=DNS_A, rd=True, timeout=DNS_TIMEOUT):
    """Jedno zapytanie po UDP do server = (nazwa, adres, port): bez pamięci podręcznej po stronie klienta, z TTL
    z odpowiedzi. rd=False - pytanie do serwera autorytatywnego. Zwraca wiersz do dns.csv."""
    loop = asyncio.get_running_loop()
    qid, msg = dns_build(name, qtype, rd)
    row = {"server": server[0], "ip": server[1], "t_send": now(), "rcode": "", "answer": "", "ttl": "",
           "error": ""}
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    try:
        sock.connect((server[1], server[2]))
        await loop.sock_sendall(sock, msg)
        res = dns_parse(await asyncio.wait_for(loop.sock_recv(sock, 4096), timeout), qid)
        found = [(value, ttl) for rtype, value, ttl in res["answers"] if rtype == qtype]
        row.update(rcode=res["rcode"], answer=" ".join(sorted(v for v, _ in found)),
                   ttl=min((t for _, t in found), default=""), error="Truncated" if res["tc"] else "")
    except asyncio.TimeoutError:
        row["error"] = "Timeout"
    except OSError as exc:  # np. ICMP "port unreachable" -> ConnectionRefusedError
        row["error"] = type(exc).__name__
    except ValueError:
        row["error"] = "BadResponse"
    finally:
        sock.close()
    row["t_recv"] = now()
    return row


def dns_value(row):
    """Wartość odpowiedzi DNS do porównań: adres(y), 'rcode=N', 'pusta' albo None (brak odpowiedzi)."""
    if row["error"]:
        return None
    if row["rcode"] != 0:
        return f"rcode={row['rcode']}"
    return row["answer"] or "pusta"


# --------------------------------------------------------------------------- klient HTTP

def http_client(timeout=HTTP_TIMEOUT, max_connections=200):
    """Klient pomiaru: każde żądanie nowym połączeniem (bez keep-alive), więc za każdym razem od nowa przechodzi
    przez resolwer i trafia na dowolną maszynę brzegu Cloudflare; tylko IPv4 (OPS nie ma adresu IPv6). Pula musi
    pomieścić wszystkie żądania zawieszone naraz (żądań na sekundę x limit czasu), inaczej kolejne czekałyby na
    wolne połączenie i harmonogram open-loop by się rozjechał."""
    transport = httpx.AsyncHTTPTransport(local_address="0.0.0.0", retries=0,
                                         limits=httpx.Limits(max_connections=max_connections,
                                                             max_keepalive_connections=0))
    return httpx.AsyncClient(transport=transport, timeout=httpx.Timeout(timeout), follow_redirects=False,
                             headers={"User-Agent": USER_AGENT, "Cache-Control": "no-cache"})


def finish(row):
    row["t_recv"] = now()
    row["latency_ms"] = round((row["t_recv"] - row["t_send"]) * 1000, 1)
    row["ok"] = int(row["status"] == 200 and not row["error"])
    return row


async def http_get(client, url, seq, host=None, ip=""):
    """GET /api/info (parametr n - unikalny adres, żaden pośrednik nie poda odpowiedzi z pamięci) -> wiersz http.csv."""
    row = {"seq": seq, "t_send": now(), "status": 0, "error": "", "site": "", "node": "", "ip": ip,
           "colo": "", "cache": ""}
    try:
        r = await client.get(url, params={"n": seq}, headers={"Host": host} if host else None)
        ray = r.headers.get("cf-ray", "")
        row.update(status=r.status_code, colo=ray.rsplit("-", 1)[-1] if "-" in ray else "",
                   cache=r.headers.get("cf-cache-status", ""))
        if r.status_code == 200:
            data = r.json()
            row.update(site=data.get("site", ""), node=data.get("node", ""))
        else:
            # cf-mitigated: Cloudflare zatrzymał żądanie (wyzwanie dla bota), a nie błąd źródła
            row["error"] = "challenge" if r.headers.get("cf-mitigated") else f"HTTP_{r.status_code}"
    except httpx.HTTPError as exc:
        row["error"] = type(exc).__name__
    except ValueError:  # 200, ale nie JSON
        row["error"] = "BadResponse"
    return finish(row)


async def resolve_system(cfg, host):
    """Adres z resolwera systemowego OPS (getaddrinfo: glibc -> systemd-resolved -> resolwer Hetznera), jak u zwykłego
    klienta. W teście na atrapach - zapytanie do atrapy resolwera (DNSEXP_SYSTEM_RESOLVER)."""
    if cfg.system_resolver:
        row = await dns_query(cfg.system_resolver, host)
        if row["error"] or not row["answer"]:
            raise OSError(row["error"] or f"rcode={row['rcode']}")
        return row["answer"].split()[0]
    infos = await asyncio.get_running_loop().getaddrinfo(host, cfg.http_port, family=socket.AF_INET,
                                                         type=socket.SOCK_STREAM)
    return infos[0][4][0]


async def http_via_resolver(cfg, client, host, seq):
    """Żądanie jak zwykły klient zwykłego rekordu: rozwiązanie nazwy przez resolwer systemowy, potem HTTP pod ten adres
    (nagłówek Host). t_send = początek rozwiązywania nazwy - to ono decyduje, do którego regionu trafi żądanie."""
    t_send = now()
    try:
        ip = await resolve_system(cfg, host)
    except OSError as exc:  # socket.gaierror też jest OSError
        return finish({"seq": seq, "t_send": t_send, "status": 0, "error": f"resolve:{type(exc).__name__}",
                       "site": "", "node": "", "ip": "", "colo": "", "cache": ""})
    row = await http_get(client, f"http://{ip}:{cfg.http_port}/api/info", seq, host=host, ip=ip)
    row.update(t_send=t_send, latency_ms=round((row["t_recv"] - t_send) * 1000, 1))
    return row


async def http_burst(url, rate, duration, host=None):
    """Krótka próba (setup): żądania co 1/rate s przez duration s; lista wierszy http.csv."""
    rows = []
    stop = asyncio.Event()
    async with http_client() as client:
        async def sample(seq):
            rows.append(await http_get(client, url, seq, host=host))
        task = asyncio.create_task(ticker(rate, sample, stop))
        await asyncio.sleep(duration)
        stop.set()
        await task
    return rows


# --------------------------------------------------------------------------- przebieg: wspólne

async def ticker(rate, fn, stop):
    """Harmonogram open-loop (jak prober): wywołanie nr k startuje o start + k/rate, niezależnie od poprzednich."""
    tasks = set()

    async def run(k):
        try:
            await fn(k)
        except Exception as exc:  # noqa: BLE001 - błąd jednej próbki nie może zatrzymać pomiaru
            print(f"  błąd próbki {k}: {type(exc).__name__}: {exc}", flush=True)

    start = time.monotonic()
    k = 0
    while not stop.is_set():
        delay = start + k / rate - time.monotonic()
        if delay > 0:
            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
                break
            except asyncio.TimeoutError:
                pass
        task = asyncio.create_task(run(k))
        tasks.add(task)
        task.add_done_callback(tasks.discard)
        k += 1
    if tasks:
        await asyncio.gather(*tasks)


class Csv:
    """CSV zapisywany na bieżąco (przerwany przebieg zostawia dane)."""

    def __init__(self, path, fields):
        self.fh = open(path, "w", newline="", encoding="utf-8")
        self.writer = csv.DictWriter(self.fh, fieldnames=fields, extrasaction="ignore")
        self.writer.writeheader()

    def write(self, row):
        self.writer.writerow({k: f"{v:.4f}" if k.startswith("t_") and isinstance(v, float) else v
                              for k, v in row.items()})
        self.fh.flush()

    def close(self):
        self.fh.close()


class Events:
    """events.csv w formacie runnera (t, source, event, detail) + wydruk na konsolę."""

    def __init__(self, path):
        self.fh = open(path, "w", newline="", encoding="utf-8")
        self.writer = csv.writer(self.fh)
        self.writer.writerow(["t", "source", "event", "detail"])

    def log(self, event, detail=""):
        t = now()
        self.writer.writerow([f"{t:.4f}", "dnsexp", event, detail])
        self.fh.flush()
        print(f"  [{time.strftime('%H:%M:%S')}] {event:16} {detail}", flush=True)
        return t

    def close(self):
        self.fh.close()


class Track:
    """Jedno źródło obserwacji (serwer DNS albo klient HTTP): odpowiedzi stare / nowe / inne / błędy przed zmianą
    rekordu i po niej - według chwili wysłania zapytania. errors_bad (przebieg z awarią): błąd po zmianie znaczy, że
    klient jeszcze nie przeszedł do nowego regionu - stan ustalony liczy się od ostatniego złego żądania (stara
    odpowiedź albo błąd)."""

    def __init__(self, old, new, errors_bad=False):
        self.old, self.new, self.errors_bad = old, new, errors_bad
        self.t_change = None   # początek wywołania API; wcześniej - faza bazowa
        self.base = dict.fromkeys(("old", "new", "other", "err"), 0)
        self.after = dict.fromkeys(("old", "new", "other", "err"), 0)
        self.first_new = self.last_old = self.last_err = None
        self.news = []

    def add(self, t_send, value):
        kind = "err" if value is None else "old" if value == self.old else "new" if value == self.new else "other"
        if self.t_change is None or t_send < self.t_change:
            self.base[kind] += 1
            return
        self.after[kind] += 1
        if kind == "new":
            self.news.append(t_send)
            self.first_new = t_send if self.first_new is None else min(self.first_new, t_send)
        elif kind == "old":
            self.last_old = t_send if self.last_old is None else max(self.last_old, t_send)
        elif kind == "err":
            self.last_err = t_send if self.last_err is None else max(self.last_err, t_send)

    def last_bad(self):
        bad = [t for t in (self.last_old, self.last_err if self.errors_bad else None) if t is not None]
        return max(bad) if bad else None

    def converged(self, now, stable_s, min_new):
        """Stan ustalony: od ostatniej starej odpowiedzi (przy errors_bad - starej albo błędu; bez nich - od pierwszej
        nowej) minęło stable_s s, a w tym czasie przyszło co najmniej min_new nowych."""
        if self.first_new is None:
            return False
        bad = self.last_bad()
        since = max(bad or self.t_change, self.first_new)
        recent = sum(1 for t in self.news if t > (bad or self.t_change))
        return now - since >= stable_s and recent >= min_new

    def summary(self):
        def rel(t):
            return None if t is None or self.t_change is None else round(t - self.t_change, 3)
        out = {"first_new_s": rel(self.first_new), "last_old_s": rel(self.last_old), "last_err_s": rel(self.last_err),
               "base": self.base, "after": self.after}
        if self.errors_bad:
            out["last_bad_s"] = rel(self.last_bad())
        return out


async def wait_converged(tracks, t_change, stable_s, max_s, min_new):
    """Czeka, aż każde śledzone źródło jest w stanie ustalonym; (True | False po max_s, chwila)."""
    while True:
        t = now()
        if all(tr.converged(t, stable_s, min_new) for tr in tracks):
            return True, t
        if t - t_change >= max_s:
            return False, t
        await asyncio.sleep(0.2)


async def change_record(cf, rec, ip, events, tracks):
    """Zmiana adresu w rekordzie przez API - w wątku, bo pomiar trwa w tym czasie dalej. Zwraca (powód nieważności
    albo None, chwila początku wywołania, chwila odpowiedzi API)."""
    t_api = events.log("api_change", f"{rec['name']}: {rec['content']} -> {ip}")
    for tr in tracks:
        tr.t_change = t_api
    try:
        await asyncio.to_thread(cf.update, rec["id"], content=ip)
    except (CloudflareError, httpx.HTTPError) as exc:
        # Rekord mógł się zmienić mimo błędu (np. limit czasu po stronie klienta) - stan sprawdza `dnsexp status`.
        events.log("api_failed", str(exc))
        return f"zmiana rekordu przez API: {exc}", t_api, now()
    t_done = now()
    events.log("api_done", f"{(t_done - t_api) * 1000:.0f} ms")
    return None, t_api, t_done


def run_dir(cfg):
    out = cfg.results / RESULTS_NAME / time.strftime("%Y%m%d-%H%M%S")
    out.mkdir(parents=True, exist_ok=True)
    return out


def save_meta(outdir, meta):
    (outdir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Wyniki: {outdir}")


def fmt_s(v):
    return "-" if v is None else f"{v:.2f} s"


# --------------------------------------------------------------------------- awaria regionu A (proxied --outage)

class Outage:
    """Awaria regionu A w przebiegu proxied: wyłączenie publicznego interfejsu LB przez API Hetznera, po pomiarze
    włączenie. Skutek i powrót - z bezpośrednich żądań z OPS na adres LB (direct.csv, co DIRECT_INTERVAL s, limit
    DIRECT_TIMEOUT s), stan interfejsu - z API. Chwile w self.t (czas pomiaru, jak reszta przebiegu)."""

    def __init__(self, ctx, outdir, events, lead):
        self.hz, self.lb, self.events, self.lead = ctx.hz, ctx.lb, events, lead
        self.url = f"http://{ctx.cfg.origins['a']}:{ctx.cfg.http_port}/api/info"
        self.csv = Csv(outdir / "direct.csv", HTTP_FIELDS)
        self.rows, self.errors, self.t, self.actions = [], {}, {}, {}
        self.stop, self.task = asyncio.Event(), None

    async def _probe(self):
        async with http_client(DIRECT_TIMEOUT) as client:
            async def sample(seq):
                row = await http_get(client, self.url, seq)
                self.csv.write(row)
                self.rows.append(row)
            await ticker(1 / DIRECT_INTERVAL, sample, self.stop)

    def first(self, after, ok, before=float("inf")):
        """Najwcześniej WYSŁANE bezpośrednie żądanie z przedziału [after, before) z wynikiem ok - chwila albo None."""
        hits = [r["t_send"] for r in self.rows if after <= r["t_send"] < before and bool(r["ok"]) == ok]
        return min(hits) if hits else None

    async def wait_first(self, after, ok, timeout=HZ_STATE_TIMEOUT):
        """Jak first(), ale czeka. Po pierwszym trafieniu jeszcze limit żądania: wcześniej wysłane może skończyć się
        później (limit czasu), a liczy się chwila wysłania."""
        deadline = now() + timeout
        while now() < deadline:
            if self.first(after, ok) is not None:
                await asyncio.sleep(DIRECT_TIMEOUT + 0.2)
                return self.first(after, ok)
            await asyncio.sleep(0.1)
        return None

    async def start(self):
        """Wyłączenie wejścia regionu A i czekanie do decyzji (skutek + lead) -> powód nieważności albo None."""
        self.task = asyncio.create_task(self._probe())
        t0 = now()
        if await self.wait_first(t0, True, 5.0) is None:
            return f"przed awarią źródło regionu A nie odpowiada bezpośrednio ({self.url})"
        self.t["disable_call"] = self.events.log("outage_start", f"LB {self.lb['name']}: disable_public_interface")
        try:
            self.actions["disable"], self.t["disable_api"], state = await asyncio.to_thread(
                lb_public, self.hz, self.lb["id"], False)
        except (HetznerError, httpx.HTTPError) as exc:
            self.events.log("outage_failed", str(exc))
            return f"wyłączenie interfejsu LB: {exc}"
        if state is None:
            return f"API nie pokazuje wyłączonego interfejsu LB po {HZ_STATE_TIMEOUT:.0f} s"
        self.t["disabled_state"] = state
        effect = await self.wait_first(self.t["disable_call"], False)
        if effect is None:
            return f"źródło regionu A odpowiada mimo wyłączonego interfejsu ({HZ_STATE_TIMEOUT:.0f} s)"
        self.t["effect"] = effect
        self.events.log("outage_effect", f"pierwsze nieudane bezpośrednie żądanie {effect - self.t['disable_call']:.2f}"
                                         f" s po wywołaniu API; zmiana rekordu za {self.lead:g} s od skutku")
        await asyncio.sleep(max(0.0, effect + self.lead - now()))
        return None

    async def end(self):
        """Włączenie wejścia regionu A (zawsze, gdy wyłączenie mogło zadziałać) i czekanie na bezpośrednią odpowiedź
        -> powód nieważności albo None. Region A odpowiadający w czasie awarii unieważnia przebieg."""
        problem = None
        try:
            if "disable_call" not in self.t:
                return None
            try:
                if "disabled_state" not in self.t:
                    # Wyłączenie zlecone (albo przerwane w trakcie wywołania - wątek API działa dalej), a stanu jeszcze
                    # nie widać: najpierw poczekać, inaczej włączenie przed wyłączeniem zostawiłoby region A wyłączony.
                    await asyncio.to_thread(self.hz.wait_public, self.lb["id"], False,
                                            HZ_STATE_TIMEOUT if "disable_api" in self.t else 15.0)
                lb = await asyncio.to_thread(self.hz.load_balancer, self.lb["id"])
                if not lb["public_net"]["enabled"]:
                    self.t["enable_call"] = self.events.log("outage_end",
                                                            f"LB {self.lb['name']}: enable_public_interface")
                    self.actions["enable"], self.t["enable_api"], state = await asyncio.to_thread(
                        lb_public, self.hz, self.lb["id"], True)
                    if state is not None:
                        self.t["enabled_state"] = state
            except (HetznerError, httpx.HTTPError) as exc:
                self.events.log("outage_end_failed", str(exc))
                return f"włączenie interfejsu LB: {exc} - sprawdź dnsexp status, dnsexp cleanup"
            if "effect" in self.t and "enable_call" in self.t:
                ok_during = self.first(self.t["effect"], True, self.t["enable_call"])
                if ok_during is not None:
                    problem = (f"źródło regionu A odpowiadało w czasie awarii ({ok_during - self.t['effect']:.2f} s "
                               f"po skutku)")
            back = await self.wait_first(self.t.get("enable_call", self.t["disable_call"]), True)
            if back is None:
                self.events.log("outage_not_restored", f"region A nie odpowiada {HZ_STATE_TIMEOUT:.0f} s po włączeniu")
            else:
                self.t["restored"] = back
                self.events.log("outage_restored", f"region A odpowiada "
                                                   f"{back - self.t.get('enable_call', back):.2f} s po wywołaniu API")
        finally:
            self.stop.set()
            if self.task is not None:
                await self.task
            self.csv.close()
        return problem

    def summary(self):
        return {"site": "a", "lb": {"id": self.lb["id"], "name": self.lb["name"]}, "url": self.url,
                "lead_s": self.lead, "direct_interval_s": DIRECT_INTERVAL, "direct_timeout_s": DIRECT_TIMEOUT,
                **{f"t_{k}": v for k, v in self.t.items()}, "actions": self.actions,
                "restored": "restored" in self.t or "disable_call" not in self.t, "errors": self.errors}


# --------------------------------------------------------------------------- przebieg proxied

def baseline_problem(track, site, max_err_frac=0.05):
    """Faza bazowa: same odpowiedzi ze starego regionu; pojedyncze błędy sieci dopuszczalne (do 5 %)."""
    b = track.base
    if b["new"] or b["other"] or not b["old"]:
        return f"faza bazowa {b}: oczekiwane same odpowiedzi z regionu {site}"
    if b["err"] > max_err_frac * sum(b.values()):
        return f"faza bazowa: {b['err']} z {sum(b.values())} żądań z błędem"
    return None


async def proxied_rep(ctx, rep, args, series, rng):
    cfg, cf = ctx.cfg, ctx.cf
    rec = tool_record(cf, cfg, "app")
    if rec is None:
        raise SystemExit(f"Brak rekordu {cfg.fqdn('app')} - najpierw dnsexp setup")
    src = record_site(cfg, rec)
    dst = "b" if src == "a" else "a"
    with_outage = args.outage == src   # awaria tylko przy odejściu z regionu --outage (a -> b)
    stable = max(args.stable, args.http_timeout + 10)   # zawieszone żądanie wraca najpóźniej po limicie klienta
    baseline = args.baseline + (rng.uniform(0, args.jitter) if args.jitter > 0 else 0.0)
    outdir = run_dir(cfg)
    events, http_csv = Events(outdir / "events.csv"), Csv(outdir / "http.csv", HTTP_FIELDS)
    meta = {"scenario": RESULTS_NAME, "part": "proxied", "rep": rep, "series": series, "seed": args.seed,
            "record": rec["name"], "proxied": True, "zone": cfg.zone, "url": cfg.proxied_url,
            "direction": f"{src}->{dst}", "from_site": src, "to_site": dst,
            "from_ip": cfg.origins[src], "to_ip": cfg.origins[dst], "rate": args.rate,
            "baseline_s": round(baseline, 3), "baseline_nominal_s": args.baseline, "jitter_max_s": args.jitter,
            "stable_s": stable, "max_s": args.max, "http_timeout_s": args.http_timeout,
            "user_agent": USER_AGENT, "code_sha256": code_sha256()}
    if stable != args.stable:
        meta["stable_nominal_s"] = args.stable
    if rep == 1 and args.quiet:
        meta["quiet_before_s"] = args.quiet
    track, colos = Track(src, dst, errors_bad=with_outage), set()
    outage = Outage(ctx, outdir, events, args.outage_lead) if with_outage else None
    invalid, converged, t_api, t_done, t_end = None, False, None, None, None
    stop = asyncio.Event()
    pool = max(200, int(args.rate * args.http_timeout * 1.5) + 50)
    async with http_client(args.http_timeout, pool) as client:
        async def sample(seq):
            row = await http_get(client, cfg.proxied_url, seq)
            http_csv.write(row)
            if row["colo"]:
                colos.add(row["colo"])
            track.add(row["t_send"], row["site"] if row["ok"] else None)
            if outage and row["error"] and row["t_send"] >= outage.t.get("disable_call", float("inf")):
                outage.errors[row["error"]] = outage.errors.get(row["error"], 0) + 1

        events.log("start", f"proxied {rep}/{args.reps}: {rec['name']} {src} -> {dst}, faza bazowa {baseline:.1f} s"
                            + (f", z awarią regionu {src}" if outage else ""))
        poller = asyncio.create_task(ticker(args.rate, sample, stop))
        try:
            await asyncio.sleep(baseline)
            invalid = baseline_problem(track, src)
            if invalid is None and outage:
                invalid = await outage.start()
            if invalid is None:
                invalid, t_api, t_done = await change_record(cf, rec, cfg.origins[dst], events, [track])
            if invalid is None:
                converged, t_end = await wait_converged([track], t_api, stable, args.max, stable * args.rate / 2)
                events.log("converged" if converged else "not_converged", f"{track.summary()['after']}")
            else:
                events.log("invalid", invalid)
        finally:
            if outage:
                problem = await outage.end()   # także po błędzie i przerwaniu: region A nie może zostać wyłączony
                if problem and invalid is None:
                    invalid = problem
                    events.log("invalid", problem)
            stop.set()
            await poller
            events.log("end")
            http_csv.close()
            events.close()
    meta.update(t_api_start=t_api, t_api_end=t_done, api_s=round(t_done - t_api, 3) if t_api else None,
                valid=invalid is None, converged=converged, t_converged=t_end, colos=sorted(colos),
                result=track.summary())
    if outage:
        meta["outage"] = outage.summary()
    if invalid:
        meta["invalid_reason"] = invalid
    save_meta(outdir, meta)
    res = meta["result"]
    if invalid is None:
        print(f"  -> pierwsza odpowiedź z regionu {dst}: {fmt_s(res['first_new_s'])} od wywołania API, ostatnia "
              f"z regionu {src}: {fmt_s(res['last_old_s'])}; błędy po zmianie: {res['after']['err']}; "
              f"kolokacje Cloudflare: {', '.join(sorted(colos)) or '-'}")
        if outage and res["first_new_s"] is not None:
            o = meta["outage"]
            print(f"  -> awaria: skutek {o['t_effect'] - o['t_disable_call']:.2f} s po wyłączeniu, RTO klienta przez "
                  f"proxy (od skutku do 1. odpowiedzi z {dst}): {t_api + res['first_new_s'] - o['t_effect']:.2f} s; "
                  f"ostatnie złe żądanie: {fmt_s(res.get('last_bad_s'))}; błędy w czasie awarii: {o['errors']}")
    return meta


# --------------------------------------------------------------------------- przebieg dnsonly

async def dnsonly_rep(ctx, rep, args, series, _rng):
    cfg, cf = ctx.cfg, ctx.cf
    host = cfg.fqdn("dns")
    rec = tool_record(cf, cfg, "dns")
    if rec is None:
        raise SystemExit(f"Brak rekordu {host} - najpierw dnsexp setup")
    src = record_site(cfg, rec)
    dst = "b" if src == "a" else "a"
    src_ip, dst_ip, ttl = cfg.origins[src], cfg.origins[dst], int(rec["ttl"])
    quiet = ttl + 10 if args.quiet is None else args.quiet
    servers = [(s, "auth") for s in ctx.auth] + [(s, "system" if s[0] == "system" else "resolver")
                                                 for s in cfg.resolvers]
    outdir = run_dir(cfg)
    events = Events(outdir / "events.csv")
    http_csv, dns_csv = Csv(outdir / "http.csv", HTTP_FIELDS), Csv(outdir / "dns.csv", DNS_FIELDS)
    meta = {"scenario": RESULTS_NAME, "part": "dnsonly", "rep": rep, "series": series, "record": host,
            "proxied": False, "zone": cfg.zone, "ttl": ttl, "direction": f"{src}->{dst}", "from_site": src,
            "to_site": dst, "from_ip": src_ip, "to_ip": dst_ip, "quiet_s": quiet, "interval_s": args.interval,
            "stable_s": args.stable, "max_s": args.max, "dns_timeout_s": DNS_TIMEOUT, "http_timeout_s": HTTP_TIMEOUT,
            "http_port": cfg.http_port, "user_agent": USER_AGENT, "code_sha256": code_sha256()}
    sources = {s[0]: {"kind": kind, "ip": s[1], "port": s[2]} for s, kind in servers}
    sources["http"] = {"kind": "http", "via": "resolwer systemowy (getaddrinfo)"}
    tracks = {}
    invalid, converged, t_api, t_done, t_end = None, False, None, None, None
    events.log("start", f"dnsonly {rep}/{args.reps}: {host} {src} -> {dst}, TTL {ttl} s")
    try:
        events.log("quiet", f"{quiet:.0f} s bez zapytań o {host} (pamięci podręczne resolwerów wygasają)")
        await asyncio.sleep(quiet)
        # Serwery autorytatywne przed zmianą: wszędzie stary adres.
        rows = await asyncio.gather(*(dns_query(s, host, rd=False) for s in ctx.auth))
        for row in rows:
            dns_csv.write({**row, "phase": "check", "kind": "auth"})
        if any(dns_value(r) != src_ip for r in rows):
            invalid = f"serwery autorytatywne przed zmianą: {[(r['server'], dns_value(r)) for r in rows]}"
        else:
            async with http_client() as client:
                await dnsonly_prime(cfg, client, host, servers, (src, dst), (src_ip, dst_ip), sources, tracks,
                                    http_csv, dns_csv, events)
                invalid, t_api, t_done, converged, t_end = await dnsonly_observe(
                    cfg, cf, rec, host, dst_ip, servers, tracks, client, args, events, http_csv, dns_csv)
        if invalid:
            events.log("invalid", invalid)
    finally:
        events.log("end")
        http_csv.close()
        dns_csv.close()
        events.close()
    for name, tr in tracks.items():
        sources[name].update(tr.summary())
    meta.update(t_api_start=t_api, t_api_end=t_done, api_s=round(t_done - t_api, 3) if t_api else None,
                valid=invalid is None, converged=converged, t_converged=t_end, sources=sources)
    if invalid:
        meta["invalid_reason"] = invalid
    save_meta(outdir, meta)
    if invalid is None:
        print(f"  {'źródło':12} {'TTL wypełn.':>11} {'pierwszy nowy':>14} {'ostatni stary':>14}")
        for name, info in sources.items():
            if "first_new_s" in info:
                print(f"  {name:12} {str((info.get('prime') or {}).get('ttl', '')):>11} "
                      f"{fmt_s(info['first_new_s']):>14} {fmt_s(info['last_old_s']):>14}")
    return meta


async def dnsonly_prime(cfg, client, host, servers, sites, ips, sources, tracks, http_csv, dns_csv, events):
    """Wypełnienie pamięci podręcznych tuż przed zmianą: po ciszy resolwery pobierają rekord od nowa, więc stary adres
    zostaje u nich na cały TTL - najgorszy przypadek. Śledzone (tracks) są serwery autorytatywne i źródła, które
    podały stary adres; pozostałe są odpytywane dalej, ale nie wstrzymują końca przebiegu."""
    *rows, http_row = await asyncio.gather(*(dns_query(s, host) for s, kind in servers if kind != "auth"),
                                           http_via_resolver(cfg, client, host, 0))
    for row in rows:
        value = dns_value(row)
        dns_csv.write({**row, "phase": "prime", "kind": sources[row["server"]]["kind"]})
        sources[row["server"]]["prime"] = {"t_send": row["t_send"], "t_recv": row["t_recv"], "value": value,
                                           "ttl": row["ttl"]}
        if value == ips[0]:
            tracks[row["server"]] = Track(*ips)
    http_csv.write(http_row)
    sources["http"]["prime"] = {"t_send": http_row["t_send"], "t_recv": http_row["t_recv"],
                                "value": http_row["site"] or http_row["error"], "ip": http_row["ip"]}
    if http_row["ok"] and http_row["site"] == sites[0]:
        tracks["http"] = Track(*sites)
    for s, kind in servers:
        if kind == "auth":
            tracks[s[0]] = Track(*ips)
    for name, info in sources.items():
        if name not in tracks:
            info["excluded"] = "przy wypełnieniu pamięci brak starego adresu"
            events.log("excluded", f"{name}: {(info.get('prime') or {}).get('value')}")


async def dnsonly_observe(cfg, cf, rec, host, dst_ip, servers, tracks, client, args, events, http_csv, dns_csv):
    """Zmiana rekordu i odpytywanie wszystkich źródeł co --interval s do stanu ustalonego (albo --max s). Zwraca
    (powód nieważności albo None, początek i koniec wywołania API, stan ustalony?, chwila końca)."""
    stop = asyncio.Event()

    def dns_sampler(server, kind):
        async def sample(_k):
            row = await dns_query(server, host, rd=kind != "auth")
            dns_csv.write({**row, "phase": "poll", "kind": kind})
            if server[0] in tracks:
                tracks[server[0]].add(row["t_send"], dns_value(row))
        return sample

    async def http_sample(k):
        row = await http_via_resolver(cfg, client, host, k + 1)
        http_csv.write(row)
        if "http" in tracks:
            tracks["http"].add(row["t_send"], row["site"] if row["ok"] else None)

    rate = 1 / args.interval
    # Odpytywanie rusza tuż przed wywołaniem API - widać też stare odpowiedzi tuż po zmianie.
    pollers = [asyncio.create_task(ticker(rate, dns_sampler(s, kind), stop)) for s, kind in servers]
    pollers.append(asyncio.create_task(ticker(rate, http_sample, stop)))
    converged, t_end = False, None
    try:
        invalid, t_api, t_done = await change_record(cf, rec, dst_ip, events, list(tracks.values()))
        if invalid is None:
            converged, t_end = await wait_converged(list(tracks.values()), t_api, args.stable, args.max,
                                                    args.stable / args.interval / 2)
            late = [n for n, tr in tracks.items() if not tr.converged(t_end, args.stable, 0)]
            events.log("converged" if converged else "not_converged", f"bez stanu ustalonego: {late}" if late else "")
    finally:
        stop.set()
        await asyncio.gather(*pollers)
    return invalid, t_api, t_done, converged, t_end


# --------------------------------------------------------------------------- polecenia

async def gather(*aws):
    """asyncio.run() potrzebuje korutyny - asyncio.gather() poza działającą pętlą zdarzeń nie działa."""
    return await asyncio.gather(*aws)


def context(cfg):
    cf = Cloudflare(cfg)
    return SimpleNamespace(cfg=cfg, cf=cf, auth=authoritative_servers(cf, cfg))


def ensure_public(hz, lb):
    """Druga siatka po przerwaniu: interfejs LB regionu A włączony (pierwsza: Outage.end w przebiegu)."""
    if not hz.load_balancer(lb["id"])["public_net"]["enabled"]:
        _, _, state = lb_public(hz, lb["id"], True)
        print(f"Interfejs publiczny LB {lb['name']} włączony" + ("" if state else " (API jeszcze nie potwierdza)"))


def cmd_series(cfg, args, part):
    ctx = context(cfg)
    rep_fn = proxied_rep if part == "proxied" else dnsonly_rep
    series = time.strftime("%Y%m%d-%H%M%S")
    rng = random.Random(getattr(args, "seed", None))
    print(f"Seria {part}: {args.reps} przebiegów, serwery autorytatywne: "
          f"{', '.join(f'{n} {ip}' for n, ip, _ in ctx.auth)}")
    outage = part == "proxied" and args.outage
    if outage:
        ctx.hz = Hetzner(cfg)
        ctx.lb = ctx.hz.load_balancer_by_ip(cfg.origins[args.outage])
        if not ctx.lb["public_net"]["enabled"]:
            raise SystemExit(f"Interfejs publiczny LB {ctx.lb['name']} jest wyłączony - najpierw dnsexp cleanup.")
        print(f"Awaria regionu {args.outage} w przebiegach {args.outage} -> b: LB {ctx.lb['name']} (id {ctx.lb['id']}), "
              f"zmiana rekordu {args.outage_lead:g} s po skutku; limit klienta {args.http_timeout:g} s")
    try:
        if part == "proxied" and args.quiet:
            print(f"Cisza przed 1. przebiegiem: {args.quiet:g} s (wpisy brzegu Cloudflare z wcześniejszego ruchu "
                  f"wygasają)", flush=True)
            time.sleep(args.quiet)
        for rep in range(1, args.reps + 1):
            print(f"\n=== {part}: przebieg {rep}/{args.reps} ===", flush=True)
            meta = asyncio.run(rep_fn(ctx, rep, args, series, rng))
            if meta.get("outage") and not meta["outage"]["restored"]:
                raise SystemExit("Region A nie wrócił po awarii - przerywam serię (dnsexp status, dnsexp cleanup).")
            if not meta["valid"]:
                raise SystemExit(f"Przebieg nieważny ({meta['invalid_reason']}) - przerywam serię "
                                 f"(stan: dnsexp status).")
            if not meta["converged"]:
                raise SystemExit(f"Brak stanu ustalonego w ciągu {args.max:.0f} s - przerywam serię (dnsexp status).")
    except KeyboardInterrupt:
        if outage:
            ensure_public(ctx.hz, ctx.lb)
        raise SystemExit("Przerwane - przebieg bez wyniku; stan rekordów i interfejsu LB: dnsexp status.")
    print(f"\nSeria {part} zakończona: {args.reps} przebiegów w {cfg.results / RESULTS_NAME}/")


async def wait_authoritative(cfg, auth, timeout):
    """Czeka, aż każdy serwer autorytatywny poda oba rekordy: dns -> adres regionu A, app -> adresy Cloudflare
    (nie źródła). Dopiero potem wolno pytać resolwery: wcześniejsza odpowiedź NXDOMAIN zostałaby w ich pamięci
    podręcznej na czas z rekordu SOA strefy (nawet pół godziny) i zepsuła pomiar."""
    pairs = [(s, label) for s in auth for label in RECORDS]
    deadline = now() + timeout
    while True:
        rows = await asyncio.gather(*(dns_query(s, cfg.fqdn(label), rd=False) for s, label in pairs))
        ok = []
        for (s, label), row in zip(pairs, rows):
            value = dns_value(row)
            if RECORDS[label]:
                ok.append(bool(row["answer"]) and value is not None and not value.startswith("rcode")
                          and not set(row["answer"].split()) & set(cfg.origins.values()))
            else:
                ok.append(value == cfg.origins["a"])
        if all(ok) or now() > deadline:
            return all(ok), [(s[0], label, dns_value(row), row["ttl"]) for (s, label), row in zip(pairs, rows)]
        await asyncio.sleep(1)


def proxy_hints(rows):
    """Podpowiedzi dla typowych blokad po stronie Cloudflare (ustawienia strefy w panelu)."""
    errors = {r["error"] for r in rows if r["error"]}
    statuses = {r["status"] for r in rows}
    hints = []
    if "challenge" in errors or 403 in statuses:
        hints.append("Cloudflare zatrzymuje ruch z OPS (ochrona przed botami): panel strefy -> Security -> Bots: "
                     "Bot Fight Mode wyłączony; Security -> Settings: niższy Security Level, Browser Integrity Check")
    if statuses & {521, 522, 523}:
        hints.append("Cloudflare nie łączy się ze źródłem: tryb SSL/TLS strefy = Flexible (źródła mają tylko HTTP "
                     "na porcie 80): SSL/TLS -> Overview; sprawdź też port 80 źródeł (wyżej)")
    if statuses & {525, 526}:
        hints.append("tryb SSL/TLS Full/Strict, a źródła nie mają HTTPS: ustaw Flexible (SSL/TLS -> Overview)")
    if statuses & {301, 302, 307, 308}:
        hints.append("przekierowanie (np. Always Use HTTPS przy adresie http://) - adres pomiaru: https://")
    if errors & {"ConnectError", "ConnectTimeout"}:
        hints.append("brak połączenia z brzegiem Cloudflare (certyfikat Universal SSL aktywny? nazwa się rozwiązuje?)")
    return hints


def count(rows, key):
    out = {}
    for r in rows:
        out[str(r[key])] = out.get(str(r[key]), 0) + 1
    return out


def cmd_setup(cfg, args):
    cf = Cloudflare(cfg)
    problems, report = [], {"t": now(), "zone": cfg.zone, "origins": cfg.origins, "code_sha256": code_sha256()}
    try:
        token = cf.verify()
        expires = token.get("expires_on")
        print(f"Token Cloudflare: {token.get('status')}, wygasa: {expires or 'BRAK DATY - ustaw ją w panelu'}")
    except (CloudflareError, httpx.HTTPError) as exc:
        print(f"Token Cloudflare: weryfikacja niedostępna ({exc}) - sprawdzam dostęp do strefy")
    zone = cf.zone()
    report["name_servers"] = zone.get("name_servers")
    print(f"Strefa {zone['name']}: {zone.get('status')}, serwery nazw: {', '.join(zone.get('name_servers') or [])}")
    if zone.get("status") != "active":
        problems.append(f"strefa {zone['name']} nieaktywna ({zone.get('status')})")

    print(f"Rekordy narzędzia -> region A ({cfg.origins['a']}):")
    for label, proxied in RECORDS.items():
        rec = tool_record(cf, cfg, label)
        if rec is None:
            rec, what = cf.create(cfg.fqdn(label), cfg.origins["a"], proxied, args.ttl), "utworzony"
        else:
            want = {"content": cfg.origins["a"], "proxied": proxied, "ttl": 1 if proxied else args.ttl}
            diff = {k: v for k, v in want.items() if rec.get(k) != v}
            rec, what = (cf.update(rec["id"], **diff), f"poprawiony: {', '.join(diff)}") if diff else (rec, "bez zmian")
        print(f"  {rec['name']}: {rec['content']} proxied={rec['proxied']} ttl={rec['ttl']} ({what})")

    auth = authoritative_servers(cf, cfg)
    report["authoritative"] = auth
    ok, answers = asyncio.run(wait_authoritative(cfg, auth, args.auth_timeout))
    report["authoritative_answers"] = answers
    print("Serwery autorytatywne:")
    for name, label, value, ttl in answers:
        print(f"  {name:16} {cfg.fqdn(label):20} {value} (TTL {ttl})")
    if not ok:
        problems.append(f"serwery autorytatywne nie podają rekordów w ciągu {args.auth_timeout:.0f} s "
                        f"- resolwerów nie pytam (NXDOMAIN zostałoby w ich pamięci)")

    print(f"Źródła bezpośrednio (http, port {cfg.http_port}):")
    report["origins_check"] = {}
    for site, ip in cfg.origins.items():
        row = asyncio.run(http_burst(f"http://{ip}:{cfg.http_port}/api/info", 1, 0.01))[0]
        report["origins_check"][site] = row
        good = row["ok"] and row["site"] == site
        print(f"  region {site} ({ip}): {'OK' if good else 'BŁĄD'} - status {row['status']} {row['error']} "
              f"site={row['site']} node={row['node']}")
        if not good:
            problems.append(f"źródło regionu {site} ({ip}:{cfg.http_port}) nie odpowiada jako site={site}"
                            + (" (enable_dns: port 80 na dr1?)" if site == "b" else ""))

    if ok:
        rows = asyncio.run(http_burst(cfg.proxied_url, args.rate, args.check_s))
        sites, colos = count(rows, "site"), sorted({r["colo"] for r in rows if r["colo"]})
        report["proxied_check"] = {"url": cfg.proxied_url, "n": len(rows), "status": count(rows, "status"),
                                   "errors": count(rows, "error"), "sites": sites, "colos": colos}
        print(f"Przez proxy ({cfg.proxied_url}, {args.rate:g}/s przez {args.check_s:g} s): {len(rows)} żądań, "
              f"status {count(rows, 'status')}, site {sites}, kolokacje {colos}")
        if any(not r["ok"] or r["site"] != "a" for r in rows):
            problems.append("ruch przez proxy Cloudflare nie trafia bez błędów do regionu A")
            for hint in proxy_hints(rows):
                print(f"  PODPOWIEDŹ: {hint}")

        host = cfg.fqdn("dns")
        res = asyncio.run(gather(*(dns_query(s, host) for s in cfg.resolvers)))
        report["resolvers"] = [(r["server"], r["ip"], dns_value(r), r["ttl"]) for r in res]
        print(f"Resolwery ({host}; po zmianie rekordu stary adres może zostać w pamięci do TTL):")
        for r in res:
            value = dns_value(r)
            note = "" if value == cfg.origins["a"] else "  <- UWAGA" + (" (brak odpowiedzi)" if value is None else "")
            print(f"  {r['server']:12} {r['ip']:15} {value} (TTL {r['ttl']}){note}")
        row = asyncio.run(http_via(cfg, host))
        report["http_via_resolver"] = row
        print(f"HTTP przez resolwer systemowy: {row['ip']} -> status {row['status']} {row['error']} site={row['site']}")
    report["resolvectl"] = resolvectl()
    out = cfg.results / RESULTS_NAME / "_setup"
    out.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    path, i = out / f"{stamp}.json", 1
    while path.exists():   # dwa setupy w tej samej sekundzie (test) - nie nadpisywać raportu
        path, i = out / f"{stamp}-{i}.json", i + 1
    report["problems"] = problems
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Raport: {path}")
    if problems:
        raise SystemExit("PROBLEMY:\n  - " + "\n  - ".join(problems))
    print("GOTOWE: można mierzyć (dnsexp proxied / dnsexp dnsonly).")


async def http_via(cfg, host):
    async with http_client() as client:
        return await http_via_resolver(cfg, client, host, 0)


def resolvectl():
    """Upstream resolwera systemowego OPS (do opisu ścieżki zwykłego klienta); w teście może go nie być."""
    try:
        return subprocess.run(["resolvectl", "dns"], capture_output=True, text=True, timeout=5).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def cmd_status(cfg, args):
    cf = Cloudflare(cfg)
    if cfg.hz_token:
        try:
            lb = Hetzner(cfg).load_balancer_by_ip(cfg.origins["a"])
            print(f"LB regionu A {lb['name']} ({cfg.origins['a']}): interfejs publiczny "
                  + ("włączony" if lb["public_net"]["enabled"] else "WYŁĄCZONY - włączy go dnsexp cleanup"))
        except (HetznerError, httpx.HTTPError) as exc:
            print(f"LB regionu A: stan niedostępny ({exc})")
    for label in RECORDS:
        found = cf.records(cfg.fqdn(label))
        if not found:
            print(f"{cfg.fqdn(label)}: brak rekordu")
        for rec in found:
            site = cfg.site_of(rec["content"])
            owner = "dnsexp" if rec.get("comment") == COMMENT else "CUDZY"
            print(f"{rec['name']}: {rec['content']} (region {site or '?'}) proxied={rec['proxied']} "
                  f"ttl={rec['ttl']} [{owner}]")
    auth = authoritative_servers(cf, cfg)
    pairs = [(s, label) for s in auth for label in RECORDS]
    rows = asyncio.run(gather(*(dns_query(s, cfg.fqdn(label), rd=False) for s, label in pairs)))
    print("Serwery autorytatywne:")
    for (s, label), row in zip(pairs, rows):
        print(f"  {s[0]:16} {cfg.fqdn(label):20} {dns_value(row)} (TTL {row['ttl']})")
    if not args.resolvers:
        return
    # Resolwery tylko wtedy, gdy serwery autorytatywne podają rekord dns - inaczej NXDOMAIN zostałoby w ich pamięci.
    if all(dns_value(row) in cfg.origins.values() for (s, label), row in zip(pairs, rows) if label == "dns"):
        res = asyncio.run(gather(*(dns_query(s, cfg.fqdn("dns")) for s in cfg.resolvers)))
        print("Resolwery:")
        for r in res:
            print(f"  {r['server']:16} {cfg.fqdn('dns'):20} {dns_value(r)} (TTL {r['ttl']})")
    else:
        print("Resolwerów nie pytam: serwery autorytatywne nie podają rekordu dns (NXDOMAIN zostałoby w pamięci).")


def cmd_cleanup(cfg, _args):
    cf = Cloudflare(cfg)
    if cfg.hz_token:
        # Najpierw wejście regionu A (po przerwanym przebiegu z awarią mogło zostać wyłączone), potem rekordy.
        try:
            hz = Hetzner(cfg)
            lb = hz.load_balancer_by_ip(cfg.origins["a"])
            if lb["public_net"]["enabled"]:
                print(f"LB {lb['name']}: interfejs publiczny włączony (bez zmian)")
            else:
                ensure_public(hz, lb)
        except (HetznerError, httpx.HTTPError) as exc:
            print(f"UWAGA: stanu interfejsu LB regionu A nie da się sprawdzić ({exc}) - sprawdź w panelu Hetznera")
    for label in RECORDS:
        for rec in cf.records(cfg.fqdn(label)):
            if rec.get("comment") == COMMENT:
                cf.delete(rec["id"])
                print(f"usunięty: {rec['name']} ({rec['content']})")
            else:
                print(f"pominięty: {rec['name']} ({rec['content']}) - nie jest rekordem dnsexp")
    print("Rekordy narzędzia usunięte (token Cloudflare usuń w panelu po zakończeniu pomiarów).")


def main():
    p = argparse.ArgumentParser(description="Wariant A E13: przekierowanie klientów do regionu B przez DNS "
                                            "(Cloudflare)")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("setup", help="rekordy na region A + kontrola źródeł, proxy, serwerów DNS i resolwerów")
    s.add_argument("--ttl", type=int, default=DNS_TTL, help="TTL rekordu dns [s] (minimum Cloudflare: 60)")
    s.add_argument("--rate", type=float, default=10.0, help="próba przez proxy: żądań na sekundę")
    s.add_argument("--check-s", type=float, default=5.0, help="próba przez proxy: czas [s]")
    s.add_argument("--auth-timeout", type=float, default=120.0,
                   help="maks. czas na pojawienie się rekordów u serwerów autorytatywnych [s]")
    st = sub.add_parser("status", help="rekordy i odpowiedzi serwerów autorytatywnych")
    st.add_argument("--resolvers", action="store_true",
                    help="także resolwery (wypełnia ich pamięć - nie tuż przed pomiarem dnsonly)")
    pr = sub.add_parser("proxied", help="seria: przełączanie rekordu przez proxy Cloudflare")
    pr.add_argument("--reps", type=int, default=10)
    pr.add_argument("--rate", type=float, default=10.0, help="żądań na sekundę")
    pr.add_argument("--baseline", type=float, default=10.0, help="faza bazowa przed zmianą [s]")
    pr.add_argument("--jitter", type=float, default=5.0, help="losowe wydłużenie fazy bazowej: U(0, jitter) [s]")
    pr.add_argument("--stable", type=float, default=20.0, help="stan ustalony: tyle sekund tylko nowy region")
    pr.add_argument("--max", type=float, default=120.0, help="maks. czas od zmiany do stanu ustalonego [s]")
    pr.add_argument("--seed", type=int, help="ziarno losowania fazy bazowej")
    pr.add_argument("--outage", choices=["a"],
                    help="awaria regionu przy odejściu z niego (przebiegi a -> b): wyłączenie publicznego interfejsu "
                         "LB regionu A przez API Hetznera przed zmianą rekordu, włączenie po stanie ustalonym")
    pr.add_argument("--outage-lead", type=float, default=30.0,
                    help="od skutku awarii do zmiany rekordu [s] (polityka decyzji jak w E13/E14)")
    pr.add_argument("--http-timeout", type=float,
                    help=f"limit czasu klienta [s] (domyślnie {HTTP_TIMEOUT:g}, z --outage {OUTAGE_HTTP_TIMEOUT:g})")
    pr.add_argument("--quiet", type=float,
                    help=f"cisza przed 1. przebiegiem [s] (domyślnie 0, z --outage {OUTAGE_QUIET:g}: wpisy brzegu "
                         f"z wcześniejszego ruchu wygasają)")
    do = sub.add_parser("dnsonly", help="seria: przełączanie zwykłego rekordu (TTL), resolwery i klient HTTP")
    do.add_argument("--reps", type=int, default=5)
    do.add_argument("--interval", type=float, default=1.0, help="odstęp zapytań [s]")
    do.add_argument("--quiet", type=float, help="cisza przed wypełnieniem pamięci [s] (domyślnie TTL + 10)")
    do.add_argument("--stable", type=float, default=30.0, help="stan ustalony: tyle sekund tylko nowy adres")
    do.add_argument("--max", type=float, default=600.0, help="maks. czas od zmiany do stanu ustalonego [s]")
    sub.add_parser("cleanup", help="usunięcie rekordów narzędzia")
    args = p.parse_args()
    if args.cmd == "proxied":
        if args.http_timeout is None:
            args.http_timeout = OUTAGE_HTTP_TIMEOUT if args.outage else HTTP_TIMEOUT
        if args.quiet is None:
            args.quiet = OUTAGE_QUIET if args.outage else 0.0
    cfg = Config()
    try:
        if args.cmd in ("proxied", "dnsonly"):
            cmd_series(cfg, args, args.cmd)
        else:
            {"setup": cmd_setup, "status": cmd_status, "cleanup": cmd_cleanup}[args.cmd](cfg, args)
    except CloudflareError as exc:
        raise SystemExit(f"API Cloudflare: {exc}")
    except HetznerError as exc:
        raise SystemExit(f"API Hetznera: {exc}")
    except httpx.HTTPError as exc:
        raise SystemExit(f"Połączenie z API (Cloudflare / Hetzner): {type(exc).__name__}: {exc}")


if __name__ == "__main__":
    main()

#!/usr/bin/env bash
# Pomiar uboczny E14 (od sesji uzupełniającej 27.10): model CPU serwerów e14-dr, żeby przypisać fazę cloud-init
# (największa zmienna część RTO) do loterii sprzętu jak w E5. Uruchamiać W TMUX NA OPS (incydent 3 z 26.10: ten sam
# odczyt jako zadanie w tle na laptopie milczał), przed `lab restore`, np.:
#   mkdir -p /root/results/_e14_host
#   N=7 T=5400 bash /root/e14host.sh | tee /root/results/_e14_host/watch-$(date -u +%Y%m%d-%H%M%S).jsonl
# Gdy w najnowszym przebiegu /root/results/e14-restore/<czas>/ pojawi się dr_ready (pierwszy zapis w regionie B -
# RTO już zmierzone), odczyt z serwera e14-dr kluczem runnera (tylko odczyt, jak e5.sh: remote.py + cpu.py): model CPU,
# BogoMIPS, test CPU, start systemu, etapy cloud-init. Mieści się w 30-s oknie obserwacji przed usunięciem serwera;
# w tym oknie nic nie jest metryką. Wynik: po linii JSON na przebieg na stdout (+ linie startu i końca).
N=${N:-3}
DEADLINE=$(( $(date +%s) + ${T:-3600} ))
seen=" "
count=0
echo "{\"watch_start\": $(date +%s.%N), \"n\": $N}"
while [ "$count" -lt "$N" ] && [ "$(date +%s)" -lt "$DEADLINE" ]; do
  sleep 1
  d=$(ls -dt "${D:-/root/results/e14-restore}"/*/ 2>/dev/null | head -n 1)
  [ -n "$d" ] || continue
  run=$(basename "$d")
  case "$seen" in *" $run "*) continue ;; esac
  grep -q ",dr_ready," "$d/events.csv" 2>/dev/null || continue
  ip=$(grep ",create_done," "$d/events.csv" | grep -o "publiczny [0-9.]*" | cut -d" " -f2)
  [ -n "$ip" ] || continue
  seen="$seen$run "
  count=$((count + 1))
  t_seen=$(date +%s.%N)
  # Klucz hosta nowego serwera jest zawsze nieznany - opcje jak SSH_OPTS runnera (nie zależą od ~/.ssh/config).
  info=$(ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
           -o LogLevel=ERROR "root@$ip" python3 - 2>/dev/null <<'PY'
import json
import time

now = time.time()
out = {"now": now, "boot": now - time.clock_gettime(time.CLOCK_BOOTTIME)}
try:
    with open("/var/lib/cloud/data/status.json", encoding="utf-8") as fh:
        v1 = json.load(fh)["v1"]
    out["cloud_init"] = {k: {"start": v.get("start"), "finished": v.get("finished"),
                             "errors": len(v.get("errors") or [])}
                         for k, v in v1.items() if isinstance(v, dict) and "start" in v}
except Exception as exc:
    out["cloud_init_error"] = repr(exc)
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
) || info='{"error": "brak odczytu przez SSH"}'
  [ -n "$info" ] || info='{"error": "pusta odpowiedź"}'
  echo "{\"run\": \"$run\", \"ip\": \"$ip\", \"t_seen\": $t_seen, \"t_done\": $(date +%s.%N), \"info\": $info}"
done
echo "{\"watch_end\": $(date +%s.%N), \"count\": $count}"

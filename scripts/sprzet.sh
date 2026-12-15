#!/usr/bin/env bash
# Odczyt sprzętu wszystkich maszyn środowiska (od sesji uzupełniającej 27.10 - wniosek z audytu: dokumentacja
# sprzętu): model CPU, BogoMIPS i test CPU tym samym kodem co cpu.py w scripts/e5.sh (2 x sum(i*i) dla 5 mln;
# mniej = szybszy host) na węzłach, OPS, pitr i dr1 (jeśli istnieją). Tylko odczyt, ok. 2-3 s na maszynę.
# Wynik: results/_srodowisko/<czas UTC>-sprzet.jsonl (linia na maszynę), na ekran - krótkie podsumowanie.
#   ./scripts/sprzet.sh            # na początku i na końcu sesji
source "$(dirname "$0")/common.sh"
out="$ROOT/results/_srodowisko/$(date -u +%Y%m%d-%H%M%S)-sprzet.jsonl"
mkdir -p "$(dirname "$out")"
# Wyjść o wartości null Terraform nie zapisuje w stanie (terraform output = błąd), stąd || echo null - jak w e5.sh.
aux() { tf_out "$1" 2>/dev/null || echo null; }
machines="$(tf_out node_public_ips | jq -c --arg ops "$OPS_IP" --argjson pitr "$(aux pitr_ip)" \
  --argjson dr1 "$(aux dr_ip)" '. + {ops: $ops, pitr: $pitr, dr1: $dr1} | with_entries(select(.value != null))')"
read -r -d '' CPU_PY <<'PY' || true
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
for name in $(jq -r 'keys[]' <<<"$machines"); do
  ip="$(jq -r --arg n "$name" '.[$n]' <<<"$machines")"
  # || true: przy set -e (common.sh) nieudane SSH do jednej maszyny przerwałoby odczyt pozostałych
  info="$(ssh "${SSH_OPTS[@]}" -o ConnectTimeout=10 "root@$ip" python3 - <<<"$CPU_PY" 2>/dev/null | tail -n 1)" || true
  [ -n "$info" ] || info='{"error": "brak odczytu przez SSH"}'
  jq -c --arg n "$name" --arg ip "$ip" --argjson t "$(date +%s.%N)" '{maszyna: $n, ip: $ip, t: $t} + .' \
    <<<"$info" | tee -a "$out" | jq -r '"\(.maszyna)\t\(.model_name // .error)\tBogoMIPS \(.bogomips // "-")\ttest CPU \(.compute_s // "-")"'
done
echo "Zapis: $out"

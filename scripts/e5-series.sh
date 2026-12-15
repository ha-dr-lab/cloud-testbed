#!/usr/bin/env bash
# Seria E5: N pomiarów scripts/e5.sh, każdy od zera; po każdym terraform destroy, z wyjątkiem ostatniego przy
# --keep-last (środowisko zostaje pod kolejne pomiary). Zmienia stan chmury: uruchamia użytkownik, po ręcznym
# `terraform plan` (w każdym przebiegu te same zasoby). Laptop nie może zasnąć w trakcie (zegar pomiaru, SSH).
# Pierwszy błąd zatrzymuje serię i zostawia środowisko do obejrzenia (potem ręcznie terraform destroy).
# Dziennik serii: results/e5/_seria-<czas UTC>.log - tylko starty, wyniki i błędy; wyjście Terraforma idzie wyłącznie
# na ekran (w planie bywają wartości z konfiguracji).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
n="${1:-}"
keep_last=false
if [ "${2:-}" = "--keep-last" ]; then
  keep_last=true
fi
if ! [[ "$n" =~ ^[1-9][0-9]*$ ]] || { [ -n "${2:-}" ] && ! $keep_last; } || [ -n "${3:-}" ]; then
  echo "Użycie: $0 N [--keep-last]" >&2
  exit 1
fi
mkdir -p results/e5
log="results/e5/_seria-$(date -u +%Y%m%d-%H%M%S).log"
note() { printf '%s UTC  %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$log"; }
newest() { find results/e5 -maxdepth 1 -name '*.json' -printf '%f\n' | sort | tail -n 1; }

last="ostatnie środowisko zostaje"
$keep_last || last="po ostatnim też destroy"
note "seria E5: $n przebiegów ($last)"
for i in $(seq 1 "$n"); do
  before="$(newest)"
  note "przebieg $i/$n: start"
  if ! ./scripts/e5.sh; then
    note "przebieg $i/$n: BŁĄD - seria zatrzymana, środowisko zostaje (lab.sh status, potem terraform destroy)"
    exit 1
  fi
  after="$(newest)"
  if [ "$after" = "$before" ]; then
    note "przebieg $i/$n: BŁĄD - brak nowego wyniku w results/e5/ - seria zatrzymana, środowisko zostaje"
    exit 1
  fi
  note "przebieg $i/$n: wynik results/e5/$after"
  if [ "$i" -eq "$n" ] && $keep_last; then
    note "ostatnie środowisko zostaje (--keep-last)"
    break
  fi
  terraform -chdir=infra destroy -auto-approve
  note "przebieg $i/$n: destroy zrobiony"
done
note "seria E5 zakończona"

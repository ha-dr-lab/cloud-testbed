#!/usr/bin/env bash
# Pobiera wyniki eksperymentów z OPS do ./results (rób to PRZED terraform destroy!). Najpierw eksport danych
# monitoringu: Prometheus znika razem z OPS -> results/_monitoring/<czas UTC>/.
source "$(dirname "$0")/common.sh"
mkdir -p "$ROOT/results"
stamp="$(date -u +%Y%m%d-%H%M%S)"
ssh "${SSH_OPTS[@]}" "root@$OPS_IP" "/opt/lab/venv/bin/python /opt/lab/promexport.py /root/results/_monitoring/$stamp" \
  || echo "UWAGA: eksport monitoringu nie powiódł się - dane Prometheusa NIE są zapisane (zrób to przed destroy)" >&2
rsync -av -e "ssh ${SSH_OPTS[*]}" "root@$OPS_IP:/root/results/" "$ROOT/results/"
echo "Gotowe. Analiza: python analysis/analyze.py summary results/ (warunki pomiaru: analyze.py warunki results/)"

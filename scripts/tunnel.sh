#!/usr/bin/env bash
# Tunel SSH do Grafany (http://localhost:3000) i Prometheusa (http://localhost:9090).
# Zostaw okno otwarte; Ctrl+C zamyka tunel.
source "$(dirname "$0")/common.sh"
echo "Grafana:    http://localhost:3000  (login: admin, hasło: $(terraform -chdir="$ROOT/infra" output -raw grafana_password))"
echo "Prometheus: http://localhost:9090"
ssh -N "${SSH_OPTS[@]}" -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 "root@$OPS_IP"

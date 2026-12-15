#!/usr/bin/env bash
# Uruchamia narzędzie DNS (wariant A E13, tools/dnsexp.py) na węźle OPS, np.:
#   ./scripts/dnsexp.sh setup
#   ./scripts/dnsexp.sh status --resolvers
#   ./scripts/dnsexp.sh cleanup
# Serie (proxied, dnsonly) lepiej puszczać w tmux na OPS (nie przerwie ich zamknięcie laptopa):
#   ssh root@<OPS> ; tmux ; dnsexp proxied --reps 10
source "$(dirname "$0")/common.sh"
ssh -t "${SSH_OPTS[@]}" "root@$OPS_IP" ${LAB_RESULTS_DIR:+"LAB_RESULTS_DIR=$LAB_RESULTS_DIR"} dnsexp "$@"

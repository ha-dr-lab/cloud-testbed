#!/usr/bin/env bash
# Uruchamia polecenie `lab` (runner eksperymentów) na węźle OPS, np.:
#   ./scripts/lab.sh status
#   ./scripts/lab.sh run app-stop --reps 3
# Próby/pilotaż poza results/ (pull-results.sh ich nie pobierze) - lokalna zmienna trafia do runnera:
#   LAB_RESULTS_DIR=/root/pilotaz ./scripts/lab.sh run db-switchover
# Długie serie lepiej puszczać w tmux na OPS (nie przerwie ich zamknięcie laptopa):
#   ssh root@<OPS> ; tmux ; lab run db-poweroff --reps 10
source "$(dirname "$0")/common.sh"
ssh -t "${SSH_OPTS[@]}" "root@$OPS_IP" ${LAB_RESULTS_DIR:+"LAB_RESULTS_DIR=$LAB_RESULTS_DIR"} lab "$@"

#!/usr/bin/env bash
# Wspólne ustawienia skryptów: adresy maszyn czytane z wyjść Terraforma.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tf_out() { terraform -chdir="$ROOT/infra" output -json "$1"; }
OPS_IP="$(tf_out ops_ip | jq -r .)"
SSH_OPTS=(-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR)

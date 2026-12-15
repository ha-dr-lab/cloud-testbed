#!/usr/bin/env bash
# Szybka iteracja: wgrywa app/main.py na wszystkie węzły i restartuje usługę (bez odtwarzania maszyn).
# Uwaga: przy następnym `terraform apply` Terraform i tak odtworzy węzły z aktualnego kodu
# (infrastruktura niezmienna) - przeczytaj plan, zanim go zatwierdzisz.
source "$(dirname "$0")/common.sh"
for ip in $(tf_out node_public_ips | jq -r '.[]'); do
  echo ">> $ip"
  scp -q "${SSH_OPTS[@]}" "$ROOT/app/main.py" "root@$ip:/opt/app/main.py"
  ssh "${SSH_OPTS[@]}" "root@$ip" "systemctl restart app && systemctl is-active app"
done

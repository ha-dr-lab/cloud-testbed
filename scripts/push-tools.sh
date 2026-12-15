#!/usr/bin/env bash
# Wgrywa prober, runner, eksport monitoringu (promexport.py) i narzędzie DNS (dnsexp.py) na OPS: zaraz po
# `terraform apply`, który tworzy OPS (narzędzia nie mieszczą się w limicie user_data Hetznera 32 KiB),
# i po każdej zmianie skryptów (OPS nie jest wtedy odtwarzany).
source "$(dirname "$0")/common.sh"
# Świeży OPS: czekamy na SSH i na koniec cloud-init (venv z bibliotekami); na działającym wraca od razu.
echo "Czekam na OPS ($OPS_IP): SSH i koniec cloud-init..."
for _ in $(seq 1 60); do
  ssh "${SSH_OPTS[@]}" -o ConnectTimeout=5 "root@$OPS_IP" true 2>/dev/null && break
  sleep 5
done
ssh "${SSH_OPTS[@]}" "root@$OPS_IP" "cloud-init status --wait | tail -n 1; mkdir -p /opt/lab"
scp -q "${SSH_OPTS[@]}" "$ROOT/tools/prober.py" "$ROOT/tools/experiment.py" "$ROOT/tools/promexport.py" \
  "$ROOT/tools/dnsexp.py" "root@$OPS_IP:/opt/lab/"
ssh "${SSH_OPTS[@]}" "root@$OPS_IP" \
  "sed -i '1s|.*|#!/opt/lab/venv/bin/python3|' /opt/lab/prober.py /opt/lab/experiment.py /opt/lab/dnsexp.py \
   && chmod +x /opt/lab/*.py && ln -sf /opt/lab/experiment.py /usr/local/bin/lab \
   && ln -sf /opt/lab/dnsexp.py /usr/local/bin/dnsexp"
# E14 (lab restore, przy enable_dr): parametry i cloud-init serwera, który runner tworzy od zera w regionie B.
# cloud-init zawiera sekrety (hasło bazy, klucz S3), więc idzie potokiem z `terraform output` prosto na OPS
# (plik 0600) - bez zapisu na dysku laptopa i bez wypisywania. Decyzja z flag w wyjściu `stage` (jest zawsze):
# wyjścia o wartości null Terraform w ogóle nie zapisuje w stanie i `terraform output e14_server` kończy się błędem.
if [ "$(tf_out stage | jq -r .dr)" = true ]; then
  tf_out e14_server | ssh "${SSH_OPTS[@]}" "root@$OPS_IP" \
    "install -d -m 0700 /root/e14 && umask 077 && cat > /root/e14/server.json"
  terraform -chdir="$ROOT/infra" output -raw e14_user_data | ssh "${SSH_OPTS[@]}" "root@$OPS_IP" \
    "umask 077 && cat > /root/e14/user_data.yaml"
  echo "E14: parametry i cloud-init serwera regionu B na OPS (/root/e14/)."
fi
# Wariant A E13 (dnsexp, przy enable_dns): token Cloudflare i adresy obu regionów - tak samo potokiem (plik 0600).
if [ "$(tf_out stage | jq -r .dns)" = true ]; then
  terraform -chdir="$ROOT/infra" output -raw dns_env | ssh "${SSH_OPTS[@]}" "root@$OPS_IP" \
    "install -d -m 0700 /root/dns && umask 077 && cat > /root/dns/dns.env"
  echo "DNS: konfiguracja dnsexp na OPS (/root/dns/dns.env)."
fi
echo "Narzędzia zaktualizowane na OPS ($OPS_IP)."

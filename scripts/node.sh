#!/usr/bin/env bash
# Polecenie na węźle regionu A wskazanym po nazwie (adres z wyjść Terraforma), np.:
#   ./scripts/node.sh s1 'patronictl -c /etc/patroni/config.yml list'
#   ./scripts/node.sh leader 'wal-g backup-list'   # leader = węzeł, który jest TERAZ liderem Patroni
#   ./scripts/node.sh s2                           # bez polecenia: zwykła sesja SSH
#   ./scripts/node.sh pitr 'pitr-restore ...'      # serwer PITR (etap 3, E12)
#   ./scripts/node.sh dr1 'dr-standby ...'         # rezerwa w regionie B (etap 3, E13)
# Opcje SSH jak w lab.sh (bez zapisywania kluczy hosta): Hetzner tasuje publiczne IP przy odtwarzaniu.
source "$(dirname "$0")/common.sh"
name="${1:?użycie: node.sh <s1|s2|s3|leader|pitr|dr1> [polecenie]}"
shift
ips="$(tf_out node_public_ips)"
if [ "$name" = leader ]; then
  # Lidera wskazuje Patroni na samym węźle (GET /primary -> 200), a nie zapamiętany stan.
  for n in $(jq -r 'keys[]' <<<"$ips"); do
    ip="$(jq -r --arg n "$n" '.[$n]' <<<"$ips")"
    if ssh "${SSH_OPTS[@]}" -o ConnectTimeout=5 "root@$ip" \
         'curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:8008/primary' 2>/dev/null | grep -q '^200$'; then
      name="$n"
      break
    fi
  done
  [ "$name" != leader ] || { echo "node.sh: żaden węzeł nie jest liderem" >&2; exit 1; }
  echo "(lider: $name)" >&2
fi
if [ "$name" = pitr ]; then
  ip="$(tf_out pitr_ip | jq -r '. // empty')"
elif [ "$name" = dr1 ]; then
  ip="$(tf_out dr_ip | jq -r '. // empty')"
else
  ip="$(jq -r --arg n "$name" '.[$n] // empty' <<<"$ips")"
fi
[ -n "$ip" ] || { echo "node.sh: nie ma węzła '$name'" >&2; exit 1; }
exec ssh "${SSH_OPTS[@]}" "root@$ip" "$@"

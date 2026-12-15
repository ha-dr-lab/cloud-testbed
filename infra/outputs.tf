output "lb_ip" {
  description = "Publiczny adres load balancera regionu A (tu kieruje ruch prober)"
  value       = hcloud_load_balancer.site_a.ipv4
}

output "ops_ip" {
  description = "Publiczny adres węzła OPS"
  value       = hcloud_server.ops.ipv4_address
}

output "node_public_ips" {
  value = { for s in hcloud_server.node : s.name => s.ipv4_address }
}

output "node_private_ips" {
  value = zipmap(local.node_names, local.node_ips)
}

output "pitr_ip" {
  description = "Publiczny adres serwera PITR (etap 3, E12); null, gdy enable_pitr = false"
  value       = one(hcloud_server.pitr[*].ipv4_address)
}

output "dr_ip" {
  description = "Publiczny adres rezerwy dr1 w regionie B (etap 3, E13); null, gdy enable_dr = false"
  value       = one(hcloud_server.dr[*].ipv4_address)
}

output "e14_server" {
  description = "Serwer E14 (lab restore): parametry dla API Hetznera, bez sekretów; null, gdy enable_dr = false"
  value = var.enable_dr ? {
    name        = local.e14_name
    server_type = var.server_type
    image       = var.image
    location    = var.dr_location
    ssh_keys    = [tonumber(hcloud_ssh_key.admin.id), tonumber(hcloud_ssh_key.lab.id)]
    firewall_id = tonumber(hcloud_firewall.dr[0].id)
    network_id  = tonumber(hcloud_network.main.id)
    labels      = { project = "inz", role = "e14", site = "b" }
  } : null
}

output "e14_user_data" {
  description = "cloud-init serwera E14 (jak dr1, inna nazwa). Zawiera sekrety - tylko potokiem na OPS (push-tools.sh)"
  value       = var.enable_dr ? local.e14_user_data : null
  sensitive   = true
}

output "dns_env" {
  description = "Konfiguracja tools/dnsexp.py (wariant A E13) z tokenem Cloudflare - tylko potokiem na OPS (push-tools.sh)"
  value = var.enable_dns && var.enable_dr ? join("\n", [
    "CLOUDFLARE_API_TOKEN=${var.cloudflare_api_token}",
    "DNS_ZONE=${var.dns_zone}",
    "DNS_ORIGIN_A=${hcloud_load_balancer.site_a.ipv4}",
    "DNS_ORIGIN_B=${hcloud_server.dr[0].ipv4_address}",
    "",
  ]) : null
  sensitive = true

  precondition {
    condition     = !var.enable_dns || (var.enable_dr && var.cloudflare_api_token != "")
    error_message = "enable_dns = true wymaga enable_dr = true (wejście regionu B = dr1) oraz cloudflare_api_token w terraform.tfvars."
  }
}

output "stage" {
  description = "Włączone etapy (flagi z tfvars, bez sekretów) - zapisywane przy pomiarze E5 (scripts/e5.sh)"
  value = {
    db     = var.enable_db
    backup = var.enable_backup
    pitr   = var.enable_pitr
    dr     = var.enable_dr
    dns    = var.enable_dns
  }
}

output "ssh_ops" {
  value = "ssh root@${hcloud_server.ops.ipv4_address}"
}

output "grafana_tunnel" {
  description = "Tunel do Grafany/Prometheusa (porty nie są wystawione publicznie)"
  value       = "ssh -N -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 root@${hcloud_server.ops.ipv4_address}"
}

output "grafana_password" {
  description = "Hasło użytkownika admin w Grafanie: terraform output -raw grafana_password"
  value       = random_password.grafana.result
  sensitive   = true
}

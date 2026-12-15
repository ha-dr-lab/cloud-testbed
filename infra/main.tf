# =============================================================================
#  Infrastruktura badawcza HA/DR - Hetzner Cloud
#
#  Region A (var.site_a_location, domyślnie nbg1):
#    Load Balancer + węzły s1..sN (aplikacja; od etapu 2 także PostgreSQL,
#    Patroni, etcd i HAProxy). Węzły w grupie "spread" = różne serwery fizyczne.
#  OPS (var.ops_location, domyślnie fsn1):
#    Prometheus + Grafana, prober, runner eksperymentów (polecenie `lab`).
#  Sieć prywatna 10.0.0.0/16 w strefie eu-central (obejmuje nbg1, fsn1 i hel1).
#
#  Etap 3: ciągła archiwizacja WAL i kopie bazowe WAL-G w Hetzner Object Storage (var.enable_backup;
#    bucket w var.s3_location, domyślnie fsn1 - poza regionem A i regionem DR). Bucket i klucz S3
#    powstają ręcznie w konsoli, poza tym stanem: kopie muszą przetrwać `terraform destroy` klastra.
#    Do tego serwer `pitr` do odtwarzania bazy do punktu w czasie (var.enable_pitr, E12) i ciepła
#    rezerwa dr1 w regionie B, domyślnie hel1 (var.enable_dr, E13). Wariant A E13 (var.enable_dns):
#    wejście regionu B na porcie 80 i rekordy w Cloudflare przełączane przez tools/dnsexp.py na OPS.
# =============================================================================

locals {
  subnet_cidr = "10.0.1.0/24"
  node_names  = [for i in range(var.node_count) : "s${i + 1}"]
  node_ips    = [for i in range(var.node_count) : cidrhost(local.subnet_cidr, 11 + i)]
  ops_ip      = cidrhost(local.subnet_cidr, 31)
  lb_ip       = cidrhost(local.subnet_cidr, 100)
  nodes       = [for i, name in local.node_names : { name = name, ip = local.node_ips[i] }]

  # Aplikacja łączy się z lokalnym HAProxy, który zawsze wskazuje aktualnego lidera.
  app_dsn = "host=127.0.0.1 port=5000 dbname=app user=app password=${random_password.pg_app.result} connect_timeout=2 application_name=ha-app"
  # OPS (weryfikacja utraconych zapisów) łączy się bezpośrednio: libpq sam wybiera węzeł z zapisem.
  ops_dsn = "host=${join(",", local.node_ips)} port=5432 dbname=app user=app password=${random_password.pg_app.result} target_session_attrs=read-write connect_timeout=3"

  etcd_initial_cluster = join(",", [for n in local.nodes : "${n.name}=http://${n.ip}:2380"])
  etcd_hosts           = join(",", [for n in local.nodes : "${n.ip}:2379"])
  haproxy_servers      = join("\n", [for n in local.nodes : "    server ${n.name} ${n.ip}:5432 check port 8008"])

  # Etap 3: WAL-G w przypiętej wersji. Plik pobierany z GitHuba jest sprawdzany sumą SHA-256 z wydania
  # (sprawdzona 23.10.2026: pole digest w API GitHuba = plik .sha256 wydania). Build dla Ubuntu 24.04,
  # czyli dla var.image - przy zmianie obrazu zmień też plik.
  walg_version = "v3.0.9"
  walg_url     = "https://github.com/wal-g/wal-g/releases/download/v3.0.9/wal-g-pg-24.04-amd64"
  walg_sha256  = "8015836f246a978f27b31a2462eac7765312558ae5b11ac033322b555abf9e22"
  # Konfiguracja WAL-G bez prefiksu w buckecie - prefiks ustala nakładka na węźle (setup-db.sh.tftpl)
  # albo pitr-restore (serwer PITR). Różni się tylko katalog danych.
  walg_config = {
    AWS_ACCESS_KEY_ID          = var.s3_access_key
    AWS_SECRET_ACCESS_KEY      = var.s3_secret_key
    AWS_ENDPOINT               = "https://${var.s3_location}.your-objectstorage.com"
    AWS_REGION                 = var.s3_location
    WALG_COMPRESSION_METHOD    = "lz4"
    WALG_PREVENT_WAL_OVERWRITE = "true"
    PGHOST                     = "/var/run/postgresql"
    PGUSER                     = "postgres"
  }
  walg_json      = jsonencode(merge(local.walg_config, { PGDATA = "/var/lib/postgresql/16/patroni" }))
  walg_json_pitr = jsonencode(merge(local.walg_config, { PGDATA = "/var/lib/postgresql/16/pitr" }))
  walg_json_dr   = jsonencode(merge(local.walg_config, { PGDATA = "/var/lib/postgresql/16/dr" }))
  pitr_ip        = cidrhost(local.subnet_cidr, 41)
  dr_ip          = cidrhost(local.subnet_cidr, 21)
  # Aplikacja w regionie B łączy się z lokalną bazą rezerwy (bez HAProxy - jeden serwer).
  dr_app_dsn = "host=127.0.0.1 port=5432 dbname=app user=app password=${random_password.pg_app.result} connect_timeout=2 application_name=ha-app"
  # Parametry szablonu dr.yaml.tftpl bez nazwy serwera: ten sam cloud-init ma dr1 (E13) i serwer, który runner
  # tworzy od zera po decyzji w E14 (`lab restore`, strategia „kopia i odtworzenie”).
  dr_template = {
    app_main  = base64gzip(file("${path.module}/../app/main.py"))
    app_req   = base64gzip(file("${path.module}/../app/requirements.txt"))
    db_dsn    = local.dr_app_dsn
    walg_json = base64gzip(local.walg_json_dr)
    # Wariant A E13: aplikacja także na porcie 80 (przekierowanie w jądrze, bez nowych pakietów).
    public_http = var.enable_dns
    setup_dr = base64gzip(templatefile("${path.module}/templates/setup-dr.sh.tftpl", {
      walg_version = local.walg_version
      walg_url     = local.walg_url
      walg_sha256  = local.walg_sha256
    }))
    dr_standby = base64gzip(templatefile("${path.module}/templates/dr-standby.sh.tftpl", {
      s3_bucket = var.s3_bucket
    }))
    dr_promote = base64gzip(file("${path.module}/templates/dr-promote.sh"))
  }
  e14_name      = "e14-dr"
  e14_user_data = templatefile("${path.module}/templates/dr.yaml.tftpl", merge(local.dr_template, { node_name = local.e14_name }))
}

# ----------------------------------------------------------------------------- klucze i hasła

resource "hcloud_ssh_key" "admin" {
  name       = "inz-admin"
  public_key = file(pathexpand(var.ssh_public_key_path))
}

# Klucz "laboratoryjny": OPS loguje się nim na węzły, żeby wstrzykiwać awarie.
resource "tls_private_key" "lab" {
  algorithm = "ED25519"
}

resource "hcloud_ssh_key" "lab" {
  name       = "inz-lab-ops"
  public_key = tls_private_key.lab.public_key_openssh
}

resource "random_password" "pg_superuser" {
  length  = 24
  special = false
}

resource "random_password" "pg_replicator" {
  length  = 24
  special = false
}

resource "random_password" "pg_app" {
  length  = 24
  special = false
}

resource "random_password" "grafana" {
  length  = 16
  special = false
}

# ----------------------------------------------------------------------------- sieć

resource "hcloud_network" "main" {
  name     = "inz-net"
  ip_range = "10.0.0.0/16"
}

resource "hcloud_network_subnet" "main" {
  network_id   = hcloud_network.main.id
  type         = "cloud"
  network_zone = "eu-central"
  ip_range     = local.subnet_cidr
}

# Anty-powinowactwo: każdy węzeł regionu A na innym serwerze fizycznym.
resource "hcloud_placement_group" "site_a" {
  name = "site-a-spread"
  type = "spread"
}

# Zapory Hetznera filtrują tylko interfejs publiczny; ruch w sieci prywatnej przechodzi.
resource "hcloud_firewall" "ops" {
  name = "inz-fw-ops"

  rule {
    description = "SSH - administrator"
    direction   = "in"
    protocol    = "tcp"
    port        = "22"
    source_ips  = var.admin_cidrs
  }

  rule {
    description = "ICMP"
    direction   = "in"
    protocol    = "icmp"
    source_ips  = ["0.0.0.0/0", "::/0"]
  }
}

resource "hcloud_firewall" "nodes" {
  name = "inz-fw-nodes"

  rule {
    description = "SSH - administrator oraz OPS (przez adres publiczny)"
    direction   = "in"
    protocol    = "tcp"
    port        = "22"
    source_ips  = concat(var.admin_cidrs, ["${hcloud_server.ops.ipv4_address}/32"])
  }

  rule {
    description = "ICMP"
    direction   = "in"
    protocol    = "icmp"
    source_ips  = ["0.0.0.0/0", "::/0"]
  }
}

# ----------------------------------------------------------------------------- load balancer (region A)

resource "hcloud_load_balancer" "site_a" {
  name               = "lb-site-a"
  load_balancer_type = "lb11"
  location           = var.site_a_location
  labels             = { project = "inz", site = "a" }

  algorithm {
    type = "round_robin"
  }
}

resource "hcloud_load_balancer_network" "site_a" {
  load_balancer_id = hcloud_load_balancer.site_a.id
  network_id       = hcloud_network.main.id
  ip               = local.lb_ip
  depends_on       = [hcloud_network_subnet.main]
}

resource "hcloud_load_balancer_service" "http" {
  load_balancer_id = hcloud_load_balancer.site_a.id
  protocol         = "http"
  listen_port      = 80
  destination_port = 8000

  health_check {
    protocol = "http"
    port     = 8000
    interval = var.lb_health_interval
    timeout  = var.lb_health_timeout
    retries  = var.lb_health_retries

    http {
      path         = var.lb_health_path
      status_codes = ["200"]
    }
  }
}

resource "hcloud_load_balancer_target" "nodes" {
  count            = var.node_count
  type             = "server"
  load_balancer_id = hcloud_load_balancer.site_a.id
  server_id        = hcloud_server.node[count.index].id
  use_private_ip   = true
  depends_on       = [hcloud_load_balancer_network.site_a]
}

# ----------------------------------------------------------------------------- OPS

resource "hcloud_server" "ops" {
  name         = "ops"
  server_type  = var.server_type
  image        = var.image
  location     = var.ops_location
  ssh_keys     = [hcloud_ssh_key.admin.id]
  firewall_ids = [hcloud_firewall.ops.id]
  labels       = { project = "inz", role = "ops" }

  user_data = templatefile("${path.module}/templates/ops.yaml.tftpl", {
    hcloud_token        = var.hcloud_token
    lab_nodes           = join(",", [for n in local.nodes : "${n.name}=${n.ip}"])
    lb_name             = hcloud_load_balancer.site_a.name
    lb_ip               = hcloud_load_balancer.site_a.ipv4
    ops_db_dsn          = local.ops_dsn
    grafana_password    = random_password.grafana.result
    lab_private_key_b64 = base64encode(tls_private_key.lab.private_key_openssh)
    compose_yaml        = base64gzip(file("${path.module}/../monitoring/compose.yaml"))
    grafana_ds          = base64gzip(file("${path.module}/../monitoring/grafana-datasource.yaml"))
    prometheus_yml = base64gzip(templatefile("${path.module}/templates/prometheus.yml.tftpl", {
      node_exporter_targets = jsonencode(concat([for ip in local.node_ips : "${ip}:9100"], ["127.0.0.1:9100"]))
      patroni_targets       = jsonencode([for ip in local.node_ips : "${ip}:8008"])
      http_probe_targets = jsonencode(concat(
        ["http://${hcloud_load_balancer.site_a.ipv4}/health"],
        [for ip in local.node_ips : "http://${ip}:8000/health"]
      ))
    }))
  })

  network {
    network_id = hcloud_network.main.id
    ip         = local.ops_ip
  }

  public_net {
    ipv4_enabled = true
    ipv6_enabled = false
  }

  # OPS to "stanowisko pomiarowe" (dane Prometheusa, wyniki eksperymentów) - nie odtwarzamy
  # go przy każdej zmianie skryptów. Narzędzia (runner, prober) wgrywa scripts/push-tools.sh - także
  # zaraz po pierwszym apply (w user_data nie mieszczą się w limicie 32 KiB).
  # Pełne odtworzenie: terraform apply -replace=hcloud_server.ops
  lifecycle {
    ignore_changes = [user_data]
  }

  depends_on = [hcloud_network_subnet.main]
}

# ----------------------------------------------------------------------------- węzły regionu A

resource "hcloud_server" "node" {
  count              = var.node_count
  name               = local.node_names[count.index]
  server_type        = var.server_type
  image              = var.image
  location           = var.site_a_location
  ssh_keys           = [hcloud_ssh_key.admin.id, hcloud_ssh_key.lab.id]
  firewall_ids       = [hcloud_firewall.nodes.id]
  placement_group_id = hcloud_placement_group.site_a.id
  # db = czy na węźle MA działać klaster bazy (etap 2+). Runner czyta to przez API, zamiast zgadywać
  # z tego, czy Patroni akurat odpowiada (brak odpowiedzi nie może znaczyć "nie oczekuję bazy").
  # backup = czy MA działać archiwizacja WAL (etap 3) - do odczytu przez runner tak samo jak db.
  labels = {
    project = "inz"
    role    = "node"
    site    = "a"
    db      = tostring(var.enable_db)
    backup  = tostring(var.enable_backup)
  }

  # Infrastruktura niezmienna: zmiana kodu aplikacji lub konfiguracji => nowy węzeł z czystym systemem.
  user_data = templatefile("${path.module}/templates/node.yaml.tftpl", {
    node_name     = local.node_names[count.index]
    site          = "a"
    enable_db     = var.enable_db
    enable_backup = var.enable_backup
    db_dsn        = var.enable_db ? local.app_dsn : ""
    app_main      = base64gzip(file("${path.module}/../app/main.py"))
    app_req       = base64gzip(file("${path.module}/../app/requirements.txt"))
    # Klucz S3 trafia do user_data tylko przy włączonych kopiach (jak hasła bazy - ograniczenie laboratorium).
    walg_json = var.enable_backup ? base64gzip(local.walg_json) : ""
    setup_db = base64gzip(templatefile("${path.module}/templates/setup-db.sh.tftpl", {
      node_name     = local.node_names[count.index]
      etcd_hosts    = local.etcd_hosts
      enable_backup = var.enable_backup
      s3_bucket     = var.s3_bucket
      walg_version  = local.walg_version
      walg_url      = local.walg_url
      walg_sha256   = local.walg_sha256
    }))
    etcd_env = base64gzip(templatefile("${path.module}/templates/etcd.env.tftpl", {
      node_name       = local.node_names[count.index]
      node_ip         = local.node_ips[count.index]
      initial_cluster = local.etcd_initial_cluster
    }))
    patroni = base64gzip(templatefile("${path.module}/templates/patroni.yml.tftpl", {
      node_name          = local.node_names[count.index]
      node_ip            = local.node_ips[count.index]
      etcd_hosts         = local.etcd_hosts
      ttl                = var.patroni_ttl
      loop_wait          = var.patroni_loop_wait
      retry_timeout      = var.patroni_retry_timeout
      superuser_password = random_password.pg_superuser.result
      replicator_pass    = random_password.pg_replicator.result
      enable_backup      = var.enable_backup
      archive_timeout    = var.walg_archive_timeout
    }))
    post_bootstrap = base64gzip(templatefile("${path.module}/templates/post_bootstrap.sh.tftpl", {
      app_password = random_password.pg_app.result
    }))
    haproxy = base64gzip(templatefile("${path.module}/templates/haproxy.cfg.tftpl", {
      node_name = local.node_names[count.index]
      node_ip   = local.node_ips[count.index]
      servers   = local.haproxy_servers
    }))
  })

  network {
    network_id = hcloud_network.main.id
    ip         = local.node_ips[count.index]
  }

  public_net {
    ipv4_enabled = true
    ipv6_enabled = false
  }

  lifecycle {
    precondition {
      condition     = !var.enable_backup || (var.enable_db && var.s3_bucket != "" && var.s3_access_key != "" && var.s3_secret_key != "")
      error_message = "enable_backup = true wymaga enable_db = true oraz s3_bucket, s3_access_key i s3_secret_key w terraform.tfvars."
    }
  }

  depends_on = [hcloud_network_subnet.main]
}

# ----------------------------------------------------------------------------- serwer PITR (etap 3, E12)

# Osobna maszyna do odtwarzania bazy do punktu w czasie (PITR) z kopii i archiwum WAL: tylko PostgreSQL
# i WAL-G, bez Patroni, etcd i aplikacji. W regionie A, bo odtwarza się obok produkcji, a odzyskane dane
# wracają do niej siecią prywatną. Odtworzona baza NIE archiwizuje (pitr-restore.sh.tftpl).
resource "hcloud_server" "pitr" {
  count        = var.enable_pitr ? 1 : 0
  name         = "pitr"
  server_type  = var.server_type
  image        = var.image
  location     = var.site_a_location
  ssh_keys     = [hcloud_ssh_key.admin.id, hcloud_ssh_key.lab.id]
  firewall_ids = [hcloud_firewall.nodes.id]
  labels       = { project = "inz", role = "pitr" }

  user_data = templatefile("${path.module}/templates/pitr.yaml.tftpl", {
    walg_json = base64gzip(local.walg_json_pitr)
    setup_pitr = base64gzip(templatefile("${path.module}/templates/setup-pitr.sh.tftpl", {
      walg_version = local.walg_version
      walg_url     = local.walg_url
      walg_sha256  = local.walg_sha256
    }))
    pitr_restore = base64gzip(templatefile("${path.module}/templates/pitr-restore.sh.tftpl", {
      s3_bucket = var.s3_bucket
    }))
  })

  network {
    network_id = hcloud_network.main.id
    ip         = local.pitr_ip
  }

  public_net {
    ipv4_enabled = true
    ipv6_enabled = false
  }

  lifecycle {
    precondition {
      condition     = var.enable_backup
      error_message = "enable_pitr = true wymaga enable_backup = true (serwer PITR odtwarza bazę z archiwum WAL-G)."
    }
  }

  depends_on = [hcloud_network_subnet.main]
}

# ----------------------------------------------------------------------------- region B: rezerwa dr1 (etap 3, E13)

# Aplikacja rezerwy dostępna tylko dla OPS (klient po przełączeniu regionu = prober); reszta jak na węzłach.
# Przy enable_dns także port 80 dla wszystkich (wejście regionu B dla Cloudflare i zwykłego DNS, jak LB regionu A).
resource "hcloud_firewall" "dr" {
  count = var.enable_dr ? 1 : 0
  name  = "inz-fw-dr"

  rule {
    description = "SSH - administrator oraz OPS (przez adres publiczny)"
    direction   = "in"
    protocol    = "tcp"
    port        = "22"
    source_ips  = concat(var.admin_cidrs, ["${hcloud_server.ops.ipv4_address}/32"])
  }

  rule {
    description = "ICMP"
    direction   = "in"
    protocol    = "icmp"
    source_ips  = ["0.0.0.0/0", "::/0"]
  }

  rule {
    description = "Aplikacja w regionie B - tylko z OPS (prober po przełączeniu regionu)"
    direction   = "in"
    protocol    = "tcp"
    port        = "8000"
    source_ips  = ["${hcloud_server.ops.ipv4_address}/32"]
  }

  dynamic "rule" {
    for_each = var.enable_dns ? [1] : []
    content {
      description = "Wariant A E13 (DNS): HTTP regionu B dla wszystkich, jak LB regionu A (na serwerze 80 -> 8000)"
      direction   = "in"
      protocol    = "tcp"
      port        = "80"
      source_ips  = ["0.0.0.0/0", "::/0"]
    }
  }
}

# Ciepła rezerwa w regionie B: PostgreSQL w trybie standby zasilany WYŁĄCZNIE z archiwum WAL w buckecie
# (restore_command), bez połączenia z regionem A, + ta sama aplikacja co w regionie A. Bazę przygotowuje
# polecenie dr-standby (identyfikator klastra produkcji poznajemy dopiero po jego starcie).
resource "hcloud_server" "dr" {
  count        = var.enable_dr ? 1 : 0
  name         = "dr1"
  server_type  = var.server_type
  image        = var.image
  location     = var.dr_location
  ssh_keys     = [hcloud_ssh_key.admin.id, hcloud_ssh_key.lab.id]
  firewall_ids = [hcloud_firewall.dr[0].id]
  labels       = { project = "inz", role = "dr", site = "b" }

  user_data = templatefile("${path.module}/templates/dr.yaml.tftpl", merge(local.dr_template, { node_name = "dr1" }))

  network {
    network_id = hcloud_network.main.id
    ip         = local.dr_ip
  }

  public_net {
    ipv4_enabled = true
    ipv6_enabled = false
  }

  lifecycle {
    precondition {
      condition     = var.enable_backup
      error_message = "enable_dr = true wymaga enable_backup = true (rezerwa jest zasilana z archiwum WAL-G)."
    }
  }

  depends_on = [hcloud_network_subnet.main]
}

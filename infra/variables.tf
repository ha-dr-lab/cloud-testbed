variable "hcloud_token" {
  description = "Token API (Read & Write) z OSOBNEGO projektu Hetzner, przeznaczonego tylko na to środowisko"
  type        = string
  sensitive   = true
}

variable "ssh_public_key_path" {
  description = "Publiczny klucz SSH administratora (logowanie na serwery)"
  type        = string
  default     = "~/.ssh/id_ed25519.pub"
}

variable "admin_cidrs" {
  description = "Adresy, z których wolno łączyć się przez SSH. Najlepiej tylko adres administratora: [\"1.2.3.4/32\"]"
  type        = list(string)
  default     = ["0.0.0.0/0", "::/0"]
}

variable "server_type" {
  description = "Typ maszyn (cx23 - najtańszy typ w czasie badań, 2026; lista: hcloud server-type list)"
  type        = string
  default     = "cx23"
}

variable "image" {
  type    = string
  default = "ubuntu-24.04"
}

variable "site_a_location" {
  description = "Region A (produkcja): LB + węzły s1..sN"
  type        = string
  default     = "nbg1"
}

variable "ops_location" {
  description = "Lokalizacja węzła OPS (monitoring + testy) - inna niż region A, żeby przetrwał jego awarię"
  type        = string
  default     = "fsn1"
}

variable "node_count" {
  description = "Liczba węzłów w regionie A (dla etcd/Patroni: nieparzysta, zalecane 3)"
  type        = number
  default     = 3

  validation {
    condition     = var.node_count >= 2 && var.node_count <= 5
    error_message = "node_count musi być z zakresu 2-5 (dla etapu 2 użyj 3)."
  }
}

variable "enable_db" {
  description = "Etap 2: PostgreSQL + Patroni + etcd + HAProxy na węzłach (zmiana = odtworzenie węzłów)"
  type        = bool
  default     = false
}

# --- Parametry health checka load balancera: wartości bazowe (E4 zmienia je na czas serii przez API - lab lb run) ---

variable "lb_health_interval" {
  description = "Co ile sekund LB sprawdza każdy węzeł"
  type        = number
  default     = 5
}

variable "lb_health_timeout" {
  description = "Limit czasu pojedynczego sprawdzenia [s] (mniejszy niż interval)"
  type        = number
  default     = 3
}

variable "lb_health_retries" {
  description = "Liczba nieudanych sprawdzeń, po której węzeł jest uznany za niezdrowy"
  type        = number
  default     = 2
}

variable "lb_health_path" {
  description = "Ścieżka health checka: /health (płytki, bez bazy) albo /ready (głęboki, z bazą)"
  type        = string
  default     = "/health"
}

# --- Parametry Patroni (tylko przy PIERWSZYM uruchomieniu klastra; później: patronictl edit-config) ---

variable "patroni_ttl" {
  description = "TTL blokady lidera w etcd [s] - główny składnik czasu failoveru (min. 20; loop_wait + 2*retry_timeout <= ttl)"
  type        = number
  default     = 30

  validation {
    condition     = var.patroni_ttl >= 20
    error_message = "Patroni wymaga TTL >= 20 s."
  }
}

variable "patroni_loop_wait" {
  type    = number
  default = 10
}

variable "patroni_retry_timeout" {
  type    = number
  default = 10
}

# --- Etap 3: kopie zapasowe (WAL-G -> Hetzner Object Storage) ---
# Bucket i klucz S3 tworzy się RĘCZNIE w konsoli Hetznera (provider hcloud ich nie obsługuje). Bucket
# celowo żyje poza tym stanem Terraforma: kopie muszą przetrwać `terraform destroy` klastra.

variable "enable_backup" {
  description = "Etap 3: ciągła archiwizacja WAL + kopie bazowe WAL-G (wymaga enable_db; zmiana = odtworzenie węzłów)"
  type        = bool
  default     = false
}

variable "s3_bucket" {
  description = "Nazwa bucketu (unikalna w całym Hetznerze), utworzonego ręcznie w konsoli"
  type        = string
  default     = ""
}

variable "s3_location" {
  description = "Lokalizacja bucketu: fsn1 = poza regionem A (nbg1) i regionem DR (hel1)"
  type        = string
  default     = "fsn1"
}

variable "s3_access_key" {
  description = "Klucz S3 (Access key) - tylko w terraform.tfvars"
  type        = string
  default     = ""
  sensitive   = true
}

variable "s3_secret_key" {
  description = "Klucz S3 (Secret key) - tylko w terraform.tfvars"
  type        = string
  default     = ""
  sensitive   = true
}

variable "enable_pitr" {
  description = "Etap 3, E12: osobny serwer `pitr` do odtwarzania bazy do punktu w czasie (wymaga enable_backup; nie rusza klastra)"
  type        = bool
  default     = false
}

variable "enable_dr" {
  description = "Etap 3, E13: region zapasowy - serwer dr1 (ciepła rezerwa zasilana z archiwum WAL; wymaga enable_backup; nie rusza klastra)"
  type        = bool
  default     = false
}

variable "dr_location" {
  description = "Region B (DR): lokalizacja dr1 - inna niż region A (nbg1) i bucket (fsn1)"
  type        = string
  default     = "hel1"
}

variable "walg_archive_timeout" {
  description = "archive_timeout [s]: najpóźniej po tylu sekundach niepełny segment WAL trafia do archiwum (górna granica RPO przy odtwarzaniu z archiwum)"
  type        = number
  default     = 60
}

# --- Wariant A E13: przekierowanie klientów do regionu B przez DNS (Cloudflare, tools/dnsexp.py) ---

variable "enable_dns" {
  description = "Wariant A E13: port 80 na dr1 (jak LB regionu A) i konfiguracja tools/dnsexp.py na OPS (wymaga enable_dr i tokenu; zmiana odtwarza dr1)"
  type        = bool
  default     = false
}

variable "dns_zone" {
  description = "Strefa w Cloudflare, w której tools/dnsexp.py tworzy rekordy app (przez proxy) i dns (zwykły)"
  type        = string
  default     = "example.com"
}

variable "cloudflare_api_token" {
  description = "Token API Cloudflare (Zone:Read i DNS:Edit tylko dla dns_zone, z datą wygaśnięcia) - tylko w terraform.tfvars"
  type        = string
  default     = ""
  sensitive   = true
}

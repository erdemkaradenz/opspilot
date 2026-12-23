# ==========================================
# 1. PROVIDER VE RESOURCE GROUP
# ==========================================
terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.0"
    }
    tls = {
      source  = "hashicorp/tls"
      version = "~> 4.0"
    }
  }

  backend "azurerm" {
    resource_group_name  = "rg-terraform-state"
    storage_account_name = "stterraformopspilot123"
    container_name       = "tfstate"
    key                  = "opspilot.terraform.tfstate"
  }
}

provider "azurerm" {
  features {
    resource_group {
      prevent_deletion_if_contains_resources = false
    }
  }
}

resource "random_string" "suffix" {
  length  = 5
  special = false
  upper   = false
}

# Üretim gizli anahtarları (yüksek entropili, otomatik üretilir, repoya yazılmaz)
resource "random_password" "jwt_secret" {
  length  = 48
  special = false
}

resource "random_password" "n8n_webhook_secret" {
  length  = 32
  special = false
}

resource "random_password" "metrics_bearer_token" {
  length  = 32
  special = false
}

resource "random_password" "redis_password" {
  length  = 32
  special = false
}

resource "random_password" "kafka_message_secret" {
  length  = 48
  special = false
}

resource "random_password" "kafka_sasl_password" {
  length  = 32
  special = false
}

# ==========================================
# 1.1. DAHİLİ KAFKA PKI (Private CA + Broker TLS Sertifikası — Sıfır PLAINTEXT)
# ==========================================
resource "tls_private_key" "kafka_ca" {
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_self_signed_cert" "kafka_ca" {
  private_key_pem       = tls_private_key.kafka_ca.private_key_pem
  is_ca_certificate     = true
  validity_period_hours = 87600 # 10 yıl

  subject {
    common_name  = "OpsPilot Internal Kafka CA"
    organization = "OpsPilot"
  }

  allowed_uses = [
    "cert_signing",
    "crl_signing",
  ]
}

resource "tls_private_key" "kafka_server" {
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_cert_request" "kafka_server" {
  private_key_pem = tls_private_key.kafka_server.private_key_pem
  dns_names       = ["opspilot-redpanda", "localhost"]

  subject {
    common_name  = "opspilot-redpanda"
    organization = "OpsPilot"
  }
}

resource "tls_locally_signed_cert" "kafka_server" {
  cert_request_pem      = tls_cert_request.kafka_server.cert_request_pem
  ca_private_key_pem    = tls_private_key.kafka_ca.private_key_pem
  ca_cert_pem           = tls_self_signed_cert.kafka_ca.cert_pem
  validity_period_hours = 43800 # 5 yıl

  allowed_uses = [
    "key_encipherment",
    "digital_signature",
    "server_auth",
  ]
}

resource "tls_private_key" "redis_server" {
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_cert_request" "redis_server" {
  private_key_pem = tls_private_key.redis_server.private_key_pem
  dns_names       = ["opspilot-redis", "localhost"]

  subject {
    common_name  = "opspilot-redis"
    organization = "OpsPilot"
  }
}

resource "tls_locally_signed_cert" "redis_server" {
  cert_request_pem      = tls_cert_request.redis_server.cert_request_pem
  ca_private_key_pem    = tls_private_key.kafka_ca.private_key_pem
  ca_cert_pem           = tls_self_signed_cert.kafka_ca.cert_pem
  validity_period_hours = 43800 # 5 yıl

  allowed_uses = [
    "key_encipherment",
    "digital_signature",
    "server_auth",
  ]
}

resource "tls_private_key" "postgres_server" {
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_cert_request" "postgres_server" {
  private_key_pem = tls_private_key.postgres_server.private_key_pem
  dns_names       = ["opspilot-postgres", "localhost"]

  subject {
    common_name  = "opspilot-postgres"
    organization = "OpsPilot"
  }
}

resource "tls_locally_signed_cert" "postgres_server" {
  cert_request_pem      = tls_cert_request.postgres_server.cert_request_pem
  ca_private_key_pem    = tls_private_key.kafka_ca.private_key_pem
  ca_cert_pem           = tls_self_signed_cert.kafka_ca.cert_pem
  validity_period_hours = 43800 # 5 yıl

  allowed_uses = [
    "key_encipherment",
    "digital_signature",
    "server_auth",
  ]
}

resource "azurerm_resource_group" "rg" {
  name     = "rg-opspilot-dev"
  location = "Italy North"
}

# ==========================================
# 2. AĞ MİMARİSİ (VNet & Subnetler)
# ==========================================
resource "azurerm_virtual_network" "vnet" {
  name                = "vnet-opspilot"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  address_space       = ["10.0.0.0/16"]
}

resource "azurerm_subnet" "snet_db" {
  name                 = "snet-postgres"
  resource_group_name  = azurerm_resource_group.rg.name
  virtual_network_name = azurerm_virtual_network.vnet.name
  address_prefixes     = ["10.0.1.0/24"]

  delegation {
    name = "fs-delegation"
    service_delegation {
      name    = "Microsoft.DBforPostgreSQL/flexibleServers"
      actions = ["Microsoft.Network/virtualNetworks/subnets/join/action"]
    }
  }

  lifecycle {
    ignore_changes = [service_endpoints]
  }
}

resource "azurerm_subnet" "snet_app" {
  name                 = "snet-containerapps"
  resource_group_name  = azurerm_resource_group.rg.name
  virtual_network_name = azurerm_virtual_network.vnet.name
  address_prefixes     = ["10.0.2.0/23"] # Container Apps minimum /23 prefix ister

  delegation {
    name = "aca-delegation"
    service_delegation {
      name    = "Microsoft.App/environments"
      actions = ["Microsoft.Network/virtualNetworks/subnets/join/action"]
    }
  }
}

resource "azurerm_private_dns_zone" "dns_db" {
  name                = "opspilot.postgres.database.azure.com"
  resource_group_name = azurerm_resource_group.rg.name
}

resource "azurerm_private_dns_zone_virtual_network_link" "dns_vnet_link" {
  name                  = "dns-link-opspilot"
  private_dns_zone_name = azurerm_private_dns_zone.dns_db.name
  virtual_network_id    = azurerm_virtual_network.vnet.id
  resource_group_name   = azurerm_resource_group.rg.name
}

# ==========================================
# DEĞİŞKENLER (Variables)
# ==========================================
variable "db_password" {
  type      = string
  sensitive = true
}

variable "gemini_api_key" {
  type      = string
  sensitive = true
}

variable "gemini_model" {
  type    = string
  default = "gemini-2.5-flash"
}

variable "otlp_endpoint" {
  type    = string
  default = "" # Boş bırakıldığında core/tracing.py temiz no-op çalışır
}

locals {
  # Özel karakter içeren şifreler URL-encode edilir; VNet-içi Postgres 16 + pgvector TLS 1.2+ zorunlu
  database_url        = "postgresql+asyncpg://opsadmin:${urlencode(var.db_password)}@opspilot-postgres:5432/opspilot_db?ssl=require"
  kafka_broker        = "opspilot-redpanda:9092"
  kafka_sasl_username = "opspilot"
  redis_url           = "rediss://:${random_password.redis_password.result}@opspilot-redis:6379"
}

# ==========================================
# 3. VERİTABANI NOTU
# Azure for Students / Italy North bölgesinde Managed Postgres Flexible Server
# Burstable SKU'ları SkuNotAvailable verdiği için PostgreSQL 16 + pgvector
# VNet-içi TLS 1.2/1.3 zorunlu opspilot-postgres Container App olarak 5.0 bölümünde çalışır.
# (Kredi/bölge değişiminde başka bölgeye taşınarak Managed PaaS'a geçilebilir.)
# ==========================================

# ==========================================
# 4. CONTAINER REGISTRY & IAM (Managed Identity)
# ==========================================
resource "azurerm_container_registry" "acr" {
  name                = "acropspilot${random_string.suffix.result}"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  sku                 = "Basic"
  admin_enabled       = false
}

resource "azurerm_user_assigned_identity" "aca_identity" {
  name                = "uai-opspilot-api"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
}

resource "azurerm_role_assignment" "acr_pull" {
  scope                = azurerm_container_registry.acr.id
  role_definition_name = "AcrPull"
  principal_id         = azurerm_user_assigned_identity.aca_identity.principal_id
}

# ==========================================
# 4.1. KALICI DEPOLAMA (n8n + Redpanda Azure File Shares)
# ==========================================
resource "azurerm_storage_account" "app_storage" {
  name                            = "opspilotn8n${random_string.suffix.result}"
  resource_group_name             = azurerm_resource_group.rg.name
  location                        = azurerm_resource_group.rg.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
}

resource "azurerm_storage_share" "n8n_share" {
  name                 = "n8ndata"
  storage_account_name = azurerm_storage_account.app_storage.name
  quota                = 1
}

resource "azurerm_storage_share" "redpanda_share" {
  name                 = "redpandadata"
  storage_account_name = azurerm_storage_account.app_storage.name
  quota                = 2
}

resource "azurerm_storage_share" "pg_backup_share" {
  name                 = "pgbackup"
  storage_account_name = azurerm_storage_account.app_storage.name
  quota                = 5
}

# ==========================================
# 5. SUNUCUSUZ ORTAM (Azure Container Apps Environment)
# ==========================================
resource "azurerm_log_analytics_workspace" "law" {
  name                = "law-opspilot"
  location            = azurerm_resource_group.rg.location
  resource_group_name = azurerm_resource_group.rg.name
  sku                 = "PerGB2018"
  retention_in_days   = 30
}

resource "azurerm_container_app_environment" "env" {
  name                       = "cae-opspilot"
  location                   = azurerm_resource_group.rg.location
  resource_group_name        = azurerm_resource_group.rg.name
  log_analytics_workspace_id = azurerm_log_analytics_workspace.law.id
  infrastructure_subnet_id   = azurerm_subnet.snet_app.id

  lifecycle {
    ignore_changes = [infrastructure_resource_group_name]
  }
}

resource "azurerm_container_app_environment_storage" "n8n_mount" {
  name                         = "n8nstorage"
  container_app_environment_id = azurerm_container_app_environment.env.id
  account_name                 = azurerm_storage_account.app_storage.name
  share_name                   = azurerm_storage_share.n8n_share.name
  access_key                   = azurerm_storage_account.app_storage.primary_access_key
  access_mode                  = "ReadWrite"
}

resource "azurerm_container_app_environment_storage" "redpanda_mount" {
  name                         = "redpandastorage"
  container_app_environment_id = azurerm_container_app_environment.env.id
  account_name                 = azurerm_storage_account.app_storage.name
  share_name                   = azurerm_storage_share.redpanda_share.name
  access_key                   = azurerm_storage_account.app_storage.primary_access_key
  access_mode                  = "ReadWrite"
}

resource "azurerm_container_app_environment_storage" "pg_backup_mount" {
  name                         = "pgbackupstorage"
  container_app_environment_id = azurerm_container_app_environment.env.id
  account_name                 = azurerm_storage_account.app_storage.name
  share_name                   = azurerm_storage_share.pg_backup_share.name
  access_key                   = azurerm_storage_account.app_storage.primary_access_key
  access_mode                  = "ReadWrite"
}

# ==========================================
# 5.0. DAHİLİ SERVİSLER: POSTGRES 16+PGVECTOR, REDIS & REDPANDA (Sadece VNet İçi, TLS 1.2+)
# ==========================================
resource "azurerm_container_app" "postgres" {
  name                         = "opspilot-postgres"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.aca_identity.id]
  }

  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.aca_identity.id
  }

  secret {
    name  = "postgres-password"
    value = var.db_password
  }

  secret {
    name  = "postgres-server-cert"
    value = tls_locally_signed_cert.postgres_server.cert_pem
  }

  secret {
    name  = "postgres-server-key"
    value = tls_private_key.postgres_server.private_key_pem
  }

  template {
    container {
      name   = "postgres"
      image  = "${azurerm_container_registry.acr.login_server}/mirror/pgvector:pg16"
      cpu    = 0.5
      memory = "1Gi"

      # SIFIR PLAINTEXT: ssl=on, TLSv1.2+, pg_hba.conf hostssl+scram-sha-256 (hostnossl reddedilir).
      # PGDATA yerel POSIX diskte çalışır (SMB izin/hardlink çakışmasız); /mnt/pgbackup Azure Files'a
      # 5 dk'da bir pg_dump alır ve yeniden başlatmada mevcut dump'ı otomatik geri yükler.
      command = [
        "sh", "-c",
        <<-EOT
        set -e
        mkdir -p /tmp/pgcerts /docker-entrypoint-initdb.d
        printf '%s\n' "$POSTGRES_SERVER_CERT" > /tmp/pgcerts/server.crt
        printf '%s\n' "$POSTGRES_SERVER_KEY" > /tmp/pgcerts/server.key
        chown -R postgres:postgres /tmp/pgcerts
        chmod 600 /tmp/pgcerts/server.key

        cat <<'SQL' > /docker-entrypoint-initdb.d/01-init-vector.sql
        CREATE EXTENSION IF NOT EXISTS vector;
        SQL

        cat <<'SH' > /docker-entrypoint-initdb.d/02-enforce-tls-and-restore.sh
        #!/bin/sh
        set -e
        cat <<'HBA' > "$PGDATA/pg_hba.conf"
        local   all all                 trust
        hostssl all all 0.0.0.0/0       scram-sha-256
        hostssl all all ::/0            scram-sha-256
        hostnossl all all 0.0.0.0/0     reject
        hostnossl all all ::/0          reject
        HBA
        if [ -f /mnt/pgbackup/latest.dump ]; then
          pg_restore --no-owner --clean --if-exists -U "$POSTGRES_USER" -d "$POSTGRES_DB" /mnt/pgbackup/latest.dump || true
        fi
        SH
        chmod +x /docker-entrypoint-initdb.d/02-enforce-tls-and-restore.sh

        (
          while true; do
            sleep 300
            if pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB" >/dev/null 2>&1; then
              pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc -f /mnt/pgbackup/latest.dump.tmp 2>/dev/null && mv /mnt/pgbackup/latest.dump.tmp /mnt/pgbackup/latest.dump || true
            fi
          done
        ) &

        exec docker-entrypoint.sh postgres \
          -c ssl=on \
          -c ssl_cert_file=/tmp/pgcerts/server.crt \
          -c ssl_key_file=/tmp/pgcerts/server.key \
          -c ssl_min_protocol_version=TLSv1.2 \
          -c password_encryption=scram-sha-256
        EOT
      ]

      env {
        name  = "POSTGRES_USER"
        value = "opsadmin"
      }
      env {
        name  = "POSTGRES_DB"
        value = "opspilot_db"
      }
      env {
        name        = "POSTGRES_PASSWORD"
        secret_name = "postgres-password"
      }
      env {
        name        = "POSTGRES_SERVER_CERT"
        secret_name = "postgres-server-cert"
      }
      env {
        name        = "POSTGRES_SERVER_KEY"
        secret_name = "postgres-server-key"
      }

      volume_mounts {
        name = "pg-backup-volume"
        path = "/mnt/pgbackup"
      }
    }

    volume {
      name         = "pg-backup-volume"
      storage_type = "AzureFile"
      storage_name = azurerm_container_app_environment_storage.pg_backup_mount.name
    }

    min_replicas = 1
    max_replicas = 1
  }

  ingress {
    external_enabled = false # Sadece VNet içi (TCP tüneli Postgres TLS 1.2/1.3 taşır)
    exposed_port     = 5432
    target_port      = 5432
    transport        = "tcp"
    traffic_weight {
      percentage      = 100
      latest_revision = true
    }
  }

  depends_on = [
    azurerm_container_app_environment_storage.pg_backup_mount,
    azurerm_role_assignment.acr_pull,
  ]
}
resource "azurerm_container_app" "redis" {
  name                         = "opspilot-redis"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"

  secret {
    name  = "redis-password"
    value = random_password.redis_password.result
  }

  secret {
    name  = "redis-server-cert"
    value = tls_locally_signed_cert.redis_server.cert_pem
  }

  secret {
    name  = "redis-server-key"
    value = tls_private_key.redis_server.private_key_pem
  }

  template {
    container {
      name   = "redis"
      image  = "public.ecr.aws/docker/library/redis:7-alpine"
      cpu    = 0.25
      memory = "0.5Gi"
      # SIFIR PLAINTEXT: plaintext port kapalı (--port 0), yalnızca TLS 1.2/1.3 (--tls-port 6379) + --requirepass
      command = [
        "sh", "-c",
        <<-EOT
        set -e
        mkdir -p /tmp/certs
        printf '%s\n' "$REDIS_SERVER_CERT" > /tmp/certs/redis.crt
        printf '%s\n' "$REDIS_SERVER_KEY" > /tmp/certs/redis.key
        chmod 600 /tmp/certs/redis.key
        cat <<'EOF' > /tmp/redis.conf
        port 0
        tls-port 6379
        tls-cert-file /tmp/certs/redis.crt
        tls-key-file /tmp/certs/redis.key
        tls-protocols "TLSv1.2 TLSv1.3"
        tls-auth-clients no
        save ""
        appendonly no
        EOF
        exec redis-server /tmp/redis.conf --requirepass "$REDIS_PASSWORD"
        EOT
      ]

      env {
        name        = "REDIS_PASSWORD"
        secret_name = "redis-password"
      }
      env {
        name        = "REDIS_SERVER_CERT"
        secret_name = "redis-server-cert"
      }
      env {
        name        = "REDIS_SERVER_KEY"
        secret_name = "redis-server-key"
      }
    }

    min_replicas = 1
    max_replicas = 1
  }

  ingress {
    external_enabled = false # Sadece VNet içi (TCP tüneli Redis TLS 1.2/1.3 taşır)
    exposed_port     = 6379
    target_port      = 6379
    transport        = "tcp"
    traffic_weight {
      percentage      = 100
      latest_revision = true
    }
  }
}

resource "azurerm_container_app" "redpanda" {
  name                         = "opspilot-redpanda"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.aca_identity.id]
  }

  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.aca_identity.id
  }

  secret {
    name  = "kafka-server-cert"
    value = tls_locally_signed_cert.kafka_server.cert_pem
  }

  secret {
    name  = "kafka-server-key"
    value = tls_private_key.kafka_server.private_key_pem
  }

  secret {
    name  = "kafka-sasl-password"
    value = random_password.kafka_sasl_password.result
  }

  template {
    container {
      name   = "redpanda"
      image  = "${azurerm_container_registry.acr.login_server}/mirror/redpanda:v24.2.10"
      cpu    = 0.5
      memory = "1Gi"

      # VNet içinde dahi SIFIR PLAINTEXT: tüm Kafka trafiği TLS 1.2+ + SASL/SCRAM-SHA-256 ile şifreli ve kimlikli.
      # Admin API yalnızca container-içi 127.0.0.1:9644'e bağlı (VNet'ten erişilemez).
      command = [
        "sh", "-c",
        <<-EOT
        set -e
        mkdir -p /tmp/certs
        printf '%s\n' "$KAFKA_SERVER_CERT" > /tmp/certs/server.crt
        printf '%s\n' "$KAFKA_SERVER_KEY" > /tmp/certs/server.key
        chmod 600 /tmp/certs/server.key
        cat <<'EOF' > /tmp/.bootstrap.yaml
        enable_sasl: true
        superusers:
          - opspilot
        EOF
        cat <<'EOF' > /tmp/redpanda.yaml
        redpanda:
          data_directory: /var/lib/redpanda/data
          node_id: 0
          developer_mode: true
          kafka_api:
            - name: tls_listener
              address: 0.0.0.0
              port: 9092
              authentication_method: sasl
          advertised_kafka_api:
            - name: tls_listener
              address: opspilot-redpanda
              port: 9092
          kafka_api_tls:
            - name: tls_listener
              enabled: true
              require_client_auth: false
              cert_file: /tmp/certs/server.crt
              key_file: /tmp/certs/server.key
          admin:
            - address: 127.0.0.1
              port: 9644
          rpc_server:
            address: 127.0.0.1
            port: 33145
        EOF
        (
          for i in $(seq 1 45); do
            if rpk cluster health --api-urls 127.0.0.1:9644 >/dev/null 2>&1; then
              rpk security user create opspilot -p "$KAFKA_SASL_PASSWORD" --mechanism SCRAM-SHA-256 --api-urls 127.0.0.1:9644 || true
              break
            fi
            sleep 2
          done
        ) &
        exec rpk --config /tmp/redpanda.yaml redpanda start --smp 1 --memory 1G --reserve-memory 0M --overprovisioned --check=false
        EOT
      ]

      env {
        name        = "KAFKA_SERVER_CERT"
        secret_name = "kafka-server-cert"
      }
      env {
        name        = "KAFKA_SERVER_KEY"
        secret_name = "kafka-server-key"
      }
      env {
        name        = "KAFKA_SASL_PASSWORD"
        secret_name = "kafka-sasl-password"
      }

      volume_mounts {
        name = "redpanda-volume"
        path = "/var/lib/redpanda/data"
      }
    }

    volume {
      name         = "redpanda-volume"
      storage_type = "AzureFile"
      storage_name = azurerm_container_app_environment_storage.redpanda_mount.name
    }

    min_replicas = 1
    max_replicas = 1
  }

  ingress {
    external_enabled = false # DIŞ DÜNYAYA KAPALI! (TCP tüneli Redpanda TLS 1.2+ + SASL taşır)
    exposed_port     = 9092
    target_port      = 9092
    transport        = "tcp"
    traffic_weight {
      percentage      = 100
      latest_revision = true
    }
  }

  depends_on = [
    azurerm_container_app_environment_storage.redpanda_mount,
    azurerm_role_assignment.acr_pull,
  ]
}

# ==========================================
# 5.1. İŞ AKIŞI OTOMASYONU: n8n (Sadece VNet İçi — Dışa Kapalı!)
# ==========================================
resource "azurerm_container_app" "n8n" {
  name                         = "opspilot-n8n"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"

  secret {
    name  = "n8n-webhook-secret"
    value = random_password.n8n_webhook_secret.result
  }

  template {
    container {
      name   = "n8n"
      image  = "ghcr.io/n8n-io/n8n:1.72.1"
      cpu    = 0.5
      memory = "1Gi"

      env {
        name  = "N8N_HOST"
        value = "opspilot-n8n"
      }
      env {
        name  = "N8N_PORT"
        value = "5678"
      }
      env {
        name  = "N8N_PROTOCOL"
        value = "https"
      }
      env {
        name        = "OPSPILOT_WEBHOOK_SECRET"
        secret_name = "n8n-webhook-secret"
      }

      volume_mounts {
        name = "n8n-volume"
        path = "/home/node/.n8n"
      }
    }

    volume {
      name         = "n8n-volume"
      storage_type = "AzureFile"
      storage_name = azurerm_container_app_environment_storage.n8n_mount.name
    }

    min_replicas = 1
    max_replicas = 1
  }

  ingress {
    allow_insecure_connections = false
    external_enabled           = false # Güvenlik (F-3b38e5d52f): Yalnızca VNet içinden erişilir
    target_port                = 5678
    transport                  = "auto"
    traffic_weight {
      percentage      = 100
      latest_revision = true
    }
  }

  depends_on = [azurerm_container_app_environment_storage.n8n_mount]
}

# ==========================================
# 5.2. ANA API SERVİSİ: ca-opspilot-api
# ==========================================
resource "azurerm_container_app" "api" {
  name                         = "ca-opspilot-api"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.aca_identity.id]
  }

  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.aca_identity.id
  }

  secret {
    name  = "database-url"
    value = local.database_url
  }

  secret {
    name  = "gemini-api-key"
    value = var.gemini_api_key
  }

  secret {
    name  = "jwt-secret-key"
    value = random_password.jwt_secret.result
  }

  secret {
    name  = "metrics-bearer-token"
    value = random_password.metrics_bearer_token.result
  }

  secret {
    name  = "redis-url"
    value = local.redis_url
  }

  secret {
    name  = "kafka-message-secret"
    value = random_password.kafka_message_secret.result
  }

  secret {
    name  = "kafka-sasl-password"
    value = random_password.kafka_sasl_password.result
  }

  secret {
    name  = "kafka-ca-cert"
    value = tls_self_signed_cert.kafka_ca.cert_pem
  }

  template {
    container {
      name   = "api"
      image  = "mcr.microsoft.com/azuredocs/containerapps-helloworld:latest"
      cpu    = 0.5
      memory = "1Gi"

      env {
        name        = "DATABASE_URL"
        secret_name = "database-url"
      }
      env {
        name        = "GEMINI_API_KEY"
        secret_name = "gemini-api-key"
      }
      env {
        name        = "JWT_SECRET_KEY"
        secret_name = "jwt-secret-key"
      }
      env {
        name        = "METRICS_BEARER_TOKEN"
        secret_name = "metrics-bearer-token"
      }
      env {
        name        = "REDIS_URL"
        secret_name = "redis-url"
      }
      env {
        name        = "REDIS_SSL_CA_CERT"
        secret_name = "kafka-ca-cert"
      }
      env {
        name        = "KAFKA_MESSAGE_SECRET"
        secret_name = "kafka-message-secret"
      }
      env {
        name  = "KAFKA_BROKER_URL"
        value = local.kafka_broker
      }
      env {
        name  = "KAFKA_SECURITY_PROTOCOL"
        value = "SASL_SSL"
      }
      env {
        name  = "KAFKA_SASL_MECHANISM"
        value = "SCRAM-SHA-256"
      }
      env {
        name  = "KAFKA_SASL_USERNAME"
        value = local.kafka_sasl_username
      }
      env {
        name        = "KAFKA_SASL_PASSWORD"
        secret_name = "kafka-sasl-password"
      }
      env {
        name        = "KAFKA_SSL_CA_CERT"
        secret_name = "kafka-ca-cert"
      }
      env {
        name  = "OTLP_ENDPOINT"
        value = var.otlp_endpoint
      }

      liveness_probe {
        transport               = "HTTP"
        port                    = 8000
        path                    = "/health/live"
        initial_delay           = 10
        interval_seconds        = 30
        failure_count_threshold = 3
      }

      readiness_probe {
        transport               = "HTTP"
        port                    = 8000
        path                    = "/health/ready"
        interval_seconds        = 15
        failure_count_threshold = 3
      }
    }

    min_replicas = 0
    max_replicas = 2
  }

  ingress {
    allow_insecure_connections = false
    external_enabled           = true
    target_port                = 8000
    traffic_weight {
      percentage      = 100
      latest_revision = true
    }
  }

  lifecycle {
    ignore_changes = [
      template[0].container[0].image,
      template[0].container[0].command,
    ]
  }

  depends_on = [azurerm_role_assignment.acr_pull]
}

# ==========================================
# 5.3. ARKA PLAN SERVİSLERİ (Tek İmaj, Çoklu Görev — KEDA Scale-to-Zero)
# DİKKAT: İlk imaj helloworld olduğundan command CI/CD deploy.yml tarafından set edilir.
# ==========================================
resource "azurerm_container_app" "incident_worker" {
  name                         = "ca-opspilot-incident-worker"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.aca_identity.id]
  }

  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.aca_identity.id
  }

  secret {
    name  = "database-url"
    value = local.database_url
  }

  secret {
    name  = "kafka-message-secret"
    value = random_password.kafka_message_secret.result
  }

  secret {
    name  = "kafka-sasl-username"
    value = local.kafka_sasl_username
  }

  secret {
    name  = "kafka-sasl-password"
    value = random_password.kafka_sasl_password.result
  }

  secret {
    name  = "kafka-ca-cert"
    value = tls_self_signed_cert.kafka_ca.cert_pem
  }

  template {
    container {
      name   = "incident-worker"
      image  = "mcr.microsoft.com/azuredocs/containerapps-helloworld:latest"
      cpu    = 0.25
      memory = "0.5Gi"

      env {
        name        = "DATABASE_URL"
        secret_name = "database-url"
      }
      env {
        name        = "KAFKA_MESSAGE_SECRET"
        secret_name = "kafka-message-secret"
      }
      env {
        name  = "KAFKA_BROKER_URL"
        value = local.kafka_broker
      }
      env {
        name  = "KAFKA_SECURITY_PROTOCOL"
        value = "SASL_SSL"
      }
      env {
        name  = "KAFKA_SASL_MECHANISM"
        value = "SCRAM-SHA-256"
      }
      env {
        name        = "KAFKA_SASL_USERNAME"
        secret_name = "kafka-sasl-username"
      }
      env {
        name        = "KAFKA_SASL_PASSWORD"
        secret_name = "kafka-sasl-password"
      }
      env {
        name        = "KAFKA_SSL_CA_CERT"
        secret_name = "kafka-ca-cert"
      }
      env {
        name  = "OTLP_ENDPOINT"
        value = var.otlp_endpoint
      }
    }

    min_replicas = 0
    max_replicas = 5

    custom_scale_rule {
      name             = "kafka-scaler"
      custom_rule_type = "kafka"
      metadata = {
        topic            = "telemetry_events"
        bootstrapServers = local.kafka_broker
        consumerGroup    = "incident-engine-group"
        lagThreshold     = "1"
        tls              = "enable"
        sasl             = "scram_sha256"
      }
      authentication {
        secret_name       = "kafka-sasl-username"
        trigger_parameter = "username"
      }
      authentication {
        secret_name       = "kafka-sasl-password"
        trigger_parameter = "password"
      }
      authentication {
        secret_name       = "kafka-ca-cert"
        trigger_parameter = "ca"
      }
    }
  }

  lifecycle {
    ignore_changes = [
      template[0].container[0].image,
      template[0].container[0].command,
    ]
  }

  depends_on = [azurerm_role_assignment.acr_pull]
}

resource "azurerm_container_app" "ai_worker" {
  name                         = "ca-opspilot-ai-worker"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.aca_identity.id]
  }

  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.aca_identity.id
  }

  secret {
    name  = "database-url"
    value = local.database_url
  }

  secret {
    name  = "gemini-api-key"
    value = var.gemini_api_key
  }

  secret {
    name  = "kafka-message-secret"
    value = random_password.kafka_message_secret.result
  }

  secret {
    name  = "kafka-sasl-username"
    value = local.kafka_sasl_username
  }

  secret {
    name  = "kafka-sasl-password"
    value = random_password.kafka_sasl_password.result
  }

  secret {
    name  = "kafka-ca-cert"
    value = tls_self_signed_cert.kafka_ca.cert_pem
  }

  template {
    container {
      name   = "ai-worker"
      image  = "mcr.microsoft.com/azuredocs/containerapps-helloworld:latest"
      cpu    = 0.5
      memory = "1Gi"

      env {
        name        = "DATABASE_URL"
        secret_name = "database-url"
      }
      env {
        name        = "GEMINI_API_KEY"
        secret_name = "gemini-api-key"
      }
      env {
        name        = "KAFKA_MESSAGE_SECRET"
        secret_name = "kafka-message-secret"
      }
      env {
        name  = "GEMINI_MODEL"
        value = var.gemini_model
      }
      env {
        name  = "KAFKA_BROKER_URL"
        value = local.kafka_broker
      }
      env {
        name  = "KAFKA_SECURITY_PROTOCOL"
        value = "SASL_SSL"
      }
      env {
        name  = "KAFKA_SASL_MECHANISM"
        value = "SCRAM-SHA-256"
      }
      env {
        name        = "KAFKA_SASL_USERNAME"
        secret_name = "kafka-sasl-username"
      }
      env {
        name        = "KAFKA_SASL_PASSWORD"
        secret_name = "kafka-sasl-password"
      }
      env {
        name        = "KAFKA_SSL_CA_CERT"
        secret_name = "kafka-ca-cert"
      }
      env {
        name  = "OTLP_ENDPOINT"
        value = var.otlp_endpoint
      }
    }

    min_replicas = 0
    max_replicas = 5

    custom_scale_rule {
      name             = "kafka-scaler"
      custom_rule_type = "kafka"
      metadata = {
        topic            = "ai_analysis_tasks"
        bootstrapServers = local.kafka_broker
        consumerGroup    = "ai-engine-group"
        lagThreshold     = "1"
        tls              = "enable"
        sasl             = "scram_sha256"
      }
      authentication {
        secret_name       = "kafka-sasl-username"
        trigger_parameter = "username"
      }
      authentication {
        secret_name       = "kafka-sasl-password"
        trigger_parameter = "password"
      }
      authentication {
        secret_name       = "kafka-ca-cert"
        trigger_parameter = "ca"
      }
    }
  }

  lifecycle {
    ignore_changes = [
      template[0].container[0].image,
      template[0].container[0].command,
    ]
  }

  depends_on = [azurerm_role_assignment.acr_pull]
}

resource "azurerm_container_app" "notification_adapter" {
  name                         = "ca-opspilot-notification-adapter"
  container_app_environment_id = azurerm_container_app_environment.env.id
  resource_group_name          = azurerm_resource_group.rg.name
  revision_mode                = "Single"

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.aca_identity.id]
  }

  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.aca_identity.id
  }

  secret {
    name  = "n8n-webhook-secret"
    value = random_password.n8n_webhook_secret.result
  }

  secret {
    name  = "kafka-message-secret"
    value = random_password.kafka_message_secret.result
  }

  secret {
    name  = "kafka-sasl-username"
    value = local.kafka_sasl_username
  }

  secret {
    name  = "kafka-sasl-password"
    value = random_password.kafka_sasl_password.result
  }

  secret {
    name  = "kafka-ca-cert"
    value = tls_self_signed_cert.kafka_ca.cert_pem
  }

  template {
    container {
      name   = "notification-adapter"
      image  = "mcr.microsoft.com/azuredocs/containerapps-helloworld:latest"
      cpu    = 0.25
      memory = "0.5Gi"

      env {
        name  = "KAFKA_BROKER_URL"
        value = local.kafka_broker
      }
      env {
        name        = "KAFKA_MESSAGE_SECRET"
        secret_name = "kafka-message-secret"
      }
      env {
        name  = "KAFKA_SECURITY_PROTOCOL"
        value = "SASL_SSL"
      }
      env {
        name  = "KAFKA_SASL_MECHANISM"
        value = "SCRAM-SHA-256"
      }
      env {
        name        = "KAFKA_SASL_USERNAME"
        secret_name = "kafka-sasl-username"
      }
      env {
        name        = "KAFKA_SASL_PASSWORD"
        secret_name = "kafka-sasl-password"
      }
      env {
        name        = "KAFKA_SSL_CA_CERT"
        secret_name = "kafka-ca-cert"
      }
      env {
        name  = "N8N_WEBHOOK_URL"
        value = "https://${azurerm_container_app.n8n.ingress[0].fqdn}/webhook/incident-alert"
      }
      env {
        name        = "N8N_WEBHOOK_SECRET"
        secret_name = "n8n-webhook-secret"
      }
      env {
        name  = "OTLP_ENDPOINT"
        value = var.otlp_endpoint
      }
    }

    min_replicas = 0
    max_replicas = 5

    custom_scale_rule {
      name             = "kafka-scaler"
      custom_rule_type = "kafka"
      metadata = {
        topic            = "ai_analysis_completed"
        bootstrapServers = local.kafka_broker
        consumerGroup    = "notification-adapter-group"
        lagThreshold     = "1"
        tls              = "enable"
        sasl             = "scram_sha256"
      }
      authentication {
        secret_name       = "kafka-sasl-username"
        trigger_parameter = "username"
      }
      authentication {
        secret_name       = "kafka-sasl-password"
        trigger_parameter = "password"
      }
      authentication {
        secret_name       = "kafka-ca-cert"
        trigger_parameter = "ca"
      }
    }
  }

  lifecycle {
    ignore_changes = [
      template[0].container[0].image,
      template[0].container[0].command,
    ]
  }

  depends_on = [azurerm_role_assignment.acr_pull]
}

# ==========================================
# 6. TEK SEFERLİK VNet GÖREVLERİ (Kafka Topic Bootstrap & DB Migration)
# ==========================================
resource "azurerm_container_app_job" "kafka_init" {
  name                         = "caj-opspilot-kafka-init"
  location                     = azurerm_resource_group.rg.location
  resource_group_name          = azurerm_resource_group.rg.name
  container_app_environment_id = azurerm_container_app_environment.env.id

  replica_timeout_in_seconds = 120
  replica_retry_limit        = 1

  manual_trigger_config {
    parallelism              = 1
    replica_completion_count = 1
  }

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.aca_identity.id]
  }

  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.aca_identity.id
  }

  secret {
    name  = "kafka-ca-cert"
    value = tls_self_signed_cert.kafka_ca.cert_pem
  }

  secret {
    name  = "kafka-sasl-password"
    value = random_password.kafka_sasl_password.result
  }

  template {
    container {
      name   = "kafka-init"
      image  = "${azurerm_container_registry.acr.login_server}/mirror/redpanda:v24.2.10"
      cpu    = 0.25
      memory = "0.5Gi"
      command = [
        "sh", "-c",
        <<-EOT
        set -e
        printf '%s\n' "$KAFKA_SSL_CA_CERT" > /tmp/ca.crt
        for t in telemetry_events ai_analysis_tasks ai_analysis_completed telemetry_dlq ai_analysis_dlq notification_dlq; do
          rpk topic create "$t" --partitions 3 --replicas 1 \
            -X brokers=opspilot-redpanda:9092 \
            -X tls.enabled=true \
            -X tls.ca=/tmp/ca.crt \
            -X sasl.mechanism=SCRAM-SHA-256 \
            -X user=opspilot \
            -X pass="$KAFKA_SASL_PASSWORD" || true
        done
        rpk topic list \
          -X brokers=opspilot-redpanda:9092 \
          -X tls.enabled=true \
          -X tls.ca=/tmp/ca.crt \
          -X sasl.mechanism=SCRAM-SHA-256 \
          -X user=opspilot \
          -X pass="$KAFKA_SASL_PASSWORD"
        EOT
      ]

      env {
        name        = "KAFKA_SSL_CA_CERT"
        secret_name = "kafka-ca-cert"
      }
      env {
        name        = "KAFKA_SASL_PASSWORD"
        secret_name = "kafka-sasl-password"
      }
    }
  }

  depends_on = [azurerm_container_app.redpanda]
}

resource "azurerm_container_app_job" "migrate" {
  name                         = "caj-opspilot-migrate"
  location                     = azurerm_resource_group.rg.location
  resource_group_name          = azurerm_resource_group.rg.name
  container_app_environment_id = azurerm_container_app_environment.env.id

  replica_timeout_in_seconds = 600
  replica_retry_limit        = 0

  manual_trigger_config {
    parallelism              = 1
    replica_completion_count = 1
  }

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.aca_identity.id]
  }

  registry {
    server   = azurerm_container_registry.acr.login_server
    identity = azurerm_user_assigned_identity.aca_identity.id
  }

  secret {
    name  = "database-url"
    value = local.database_url
  }

  template {
    container {
      name    = "migrate"
      image   = "mcr.microsoft.com/azuredocs/containerapps-helloworld:latest"
      cpu     = 0.25
      memory  = "0.5Gi"
      command = ["sh", "-c", "alembic upgrade head && python seed.py"]

      env {
        name        = "DATABASE_URL"
        secret_name = "database-url"
      }
    }
  }

  lifecycle {
    ignore_changes = [template[0].container[0].image]
  }

  depends_on = [
    azurerm_role_assignment.acr_pull,
    azurerm_container_app.postgres,
  ]
}

# ==========================================
# 7. ÇIKTILAR (Outputs)
# ==========================================
output "resource_group_name" {
  value = azurerm_resource_group.rg.name
}

output "acr_name" {
  value = azurerm_container_registry.acr.name
}

output "api_fqdn" {
  value = "https://${azurerm_container_app.api.ingress[0].fqdn}"
}

output "n8n_internal_fqdn" {
  value = "https://${azurerm_container_app.n8n.ingress[0].fqdn}"
}

output "postgres_fqdn" {
  value = "opspilot-postgres"
}

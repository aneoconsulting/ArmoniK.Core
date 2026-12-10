module "fluenbit" {
  source  = "./modules/monitoring/fluentbit"
  image   = var.log_driver_image
  network = local.network
  windows = var.windows
}

module "keycloak" {
  count      = var.enable_keycloak ? 1 : 0
  source     = "./modules/identity/keycloak"
  image      = var.keycloak_image
  network    = local.network
  log_driver = module.fluenbit.log_driver
}

module "oauth2_proxy" {
  count        = var.enable_proxy ? 1 : 0
  source       = "./modules/identity/oauth2-proxy"
  image        = var.oauth2_proxy_image
  network      = local.network
  issuer       = one(module.keycloak[*].authority)
  client_id    = one(module.keycloak[*].audience)
  groups_claim = one(module.keycloak[*].roles_claim)
  log_driver   = module.fluenbit.log_driver
}

module "seq" {
  count   = var.enable_seq ? 1 : 0
  source  = "./modules/monitoring/seq"
  image   = var.seq_image
  network = local.network
}

module "grafana" {
  count   = var.enable_grafana ? 1 : 0
  source  = "./modules/monitoring/grafana"
  image   = var.grafana_image
  network = local.network
}

module "prometheus" {
  count               = var.enable_prometheus ? 1 : 0
  source              = "./modules/monitoring/prometheus"
  image               = var.prometheus_image
  network             = local.network
  polling_agent_names = local.polling_agent_names
  submitter_names     = [var.submitter.name]
}

module "database_mongo" {
  source         = "./modules/storage/database/mongo"
  count          = var.database_storage.name == "mongo" ? 1 : 0
  image          = var.database_storage.image
  network        = local.network
  mongodb_params = var.mongodb_params
  windows        = var.windows
}

module "database_postgresql" {
  source            = "./modules/storage/database/postgresql"
  count             = var.database_storage.name == "postgresql" ? 1 : 0
  image             = var.database_storage.image
  network           = local.network
  postgresql_params = var.postgresql_params
  windows           = var.windows
}

module "object_redis" {
  source  = "./modules/storage/object/redis"
  count   = var.object_storage.name == "redis" ? 1 : 0
  image   = var.object_storage.image
  network = local.network
}

module "object_seaweedfs" {
  source      = "./modules/storage/object/seaweedfs"
  count       = var.object_storage.name == "seaweedfs" ? 1 : 0
  image       = var.object_storage.image
  host        = var.object_storage.host
  port        = var.object_storage.port
  login       = var.object_storage.login
  password    = var.object_storage.password
  bucket_name = var.object_storage.bucket_name
  network     = local.network
}

module "object_gcs" {
  source      = "./modules/storage/object/gcs"
  count       = var.object_storage.name == "gcs" ? 1 : 0
  image       = var.object_storage.image
  host        = var.object_storage.gcs_host
  port        = var.object_storage.gcs_port
  project_id  = var.object_storage.gcs_project_id
  bucket_name = var.object_storage.gcs_bucket_name
  network     = local.network
}

module "object_local" {
  source     = "./modules/storage/object/local"
  count      = var.object_storage.name == "local" ? 1 : 0
  local_path = var.object_storage.local_storage_path
}

module "object_embed" {
  source = "./modules/storage/object/embed"
  count  = var.object_storage.name == "embed" ? 1 : 0
}

module "object_null" {
  source = "./modules/storage/object/null"
  count  = var.object_storage.name == "null" ? 1 : 0
}

module "queue_rabbitmq" {
  source     = "./modules/storage/queue/rabbitmq"
  count      = var.queue_storage.name == "rabbitmq" ? 1 : 0
  queue_envs = var.queue_env_vars
  queue_list = local.queue_list
  image      = var.queue_storage.image
  network    = local.network
  windows    = var.windows
}

module "queue_activemq" {
  source     = "./modules/storage/queue/activemq"
  count      = var.queue_storage.name == "activemq" ? 1 : 0
  queue_envs = var.queue_env_vars
  queue_list = local.queue_list
  image      = var.queue_storage.image
  network    = local.network
}

module "queue_artemis" {
  source     = "./modules/storage/queue/artemis"
  count      = var.queue_storage.name == "artemis" ? 1 : 0
  queue_envs = var.queue_env_vars
  queue_list = local.queue_list
  image      = var.queue_storage.image
  network    = local.network
}

module "queue_pubsub" {
  source     = "./modules/storage/queue/pubsub"
  count      = var.queue_storage.name == "pubsub" ? 1 : 0
  queue_envs = var.queue_env_vars
  queue_list = local.queue_list
  image      = var.queue_storage.image
  network    = local.network
}

module "queue_nats" {
  source     = "./modules/storage/queue/nats"
  count      = var.queue_storage.name == "nats" ? 1 : 0
  queue_envs = var.queue_env_vars
  queue_list = local.queue_list
  image      = var.queue_storage.image
  network    = local.network
  windows    = var.windows
}

module "queue_broker" {
  source     = "./modules/storage/queue/broker"
  count      = var.queue_storage.name == "broker" ? 1 : 0
  queue_envs = var.queue_env_vars
  queue_list = local.queue_list
  image      = var.queue_storage.image
  network    = local.network
  windows    = var.windows
}

module "queue_sqs" {
  source     = "./modules/storage/queue/sqs"
  count      = var.queue_storage.name == "sqs" ? 1 : 0
  queue_envs = var.queue_env_vars
  queue_list = local.queue_list
  image      = var.queue_storage.image
  network    = local.network
}

module "queue_none" {
  source = "./modules/storage/queue/none"
  count  = var.queue_storage.name == "none" ? 1 : 0
}

module "submitter" {
  source             = "./modules/submitter"
  container_name     = local.submitter.name
  core_tag           = local.submitter.tag
  docker_image       = local.submitter.image
  network            = local.network
  generated_env_vars = local.environment
  log_driver         = module.fluenbit.log_driver
  volumes            = local.volumes
  mounts             = local.mounts
  container_init     = var.container_init
}

module "compute_plane" {
  source             = "./modules/compute_plane"
  for_each           = local.replicas
  replica_counter    = each.key
  num_partitions     = var.num_partitions
  core_tag           = local.compute_plane.tag
  polling_agent      = local.compute_plane.polling_agent
  worker             = local.compute_plane.worker
  socket_type        = var.socket_type
  generated_env_vars = local.environment
  volumes            = local.volumes
  network            = local.network
  log_driver         = module.fluenbit.log_driver
  mounts             = local.mounts
  container_init     = var.container_init
  windows            = var.windows
}

module "metrics_exporter" {
  source             = "./modules/monitoring/metrics"
  tag                = var.core_tag
  image              = var.armonik_metrics_image
  network            = local.network
  generated_env_vars = local.environment
  log_driver         = module.fluenbit.log_driver
  mounts             = local.mounts
  container_init     = var.container_init
}

module "ingress" {
  source   = "./modules/ingress"
  for_each = local.ingress_configs
  container = {
    name  = each.key,
    image = var.ingress.image
    tag   = var.ingress.tag
  }
  tls        = each.value.tls
  mtls       = each.value.mtls
  proxy      = each.value.proxy ? { url = one(module.oauth2_proxy[*].url) } : null
  port       = each.value.port
  network    = local.network
  submitter  = module.submitter
  log_driver = module.fluenbit.log_driver
}

module "tracing" {
  source               = "./modules/tracing"
  network              = local.network
  count                = var.tracing_exporters == null ? 0 : 1
  exporters            = var.tracing_exporters
  zipkin_image         = var.zipkin_image
  otel_collector_image = var.otel_collector_image
  ingestion_ports      = var.tracing_ingestion_ports
}

variable "core_tag" {
  type    = string
  default = "test"
}

variable "num_replicas" {
  type    = string
  default = "3"
}

variable "num_partitions" {
  type    = string
  default = "3"
}

variable "mongodb_params" {
  type = object({
    max_connection_pool_size = optional(string, "500")
    min_polling_delay        = optional(string, "00:00:01")
    max_polling_delay        = optional(string, "00:00:10")
    replica_set_name         = optional(string, "repSet0")
    use_direct_connection    = optional(bool, true)
    database_name            = optional(string, "database")
    exposed_port             = optional(number, 27017)
  })
  default = {}
}

variable "serilog" {
  type = object({
    loggin_level         = optional(string, "Information")
    loggin_level_routing = optional(string, "Warning")
  })
  default = {}
}

variable "aspnet_core_env" {
  type    = string
  default = "Development"
}

variable "submitter" {
  type = object({
    name  = optional(string, "armonik.control.submitter")
    image = optional(string, "dockerhubaneo/armonik_control")
    port  = optional(number, 5001)
  })
  default = {}
}

variable "object_storage" {
  type = object({
    name  = optional(string, "local")
    image = optional(string, "")
    # used by seaweedfs :
    host               = optional(string, "seaweedfs")
    port               = optional(number, 9000)
    login              = optional(string, "seaweedfs")
    password           = optional(string, "seaweedfs")
    bucket_name        = optional(string, "armonik-bucket")
    local_storage_path = optional(string, "/local_storage")
    # used by gcs (fake-gcs-server) :
    gcs_host        = optional(string, "fake-gcs")
    gcs_port        = optional(number, 4443)
    gcs_project_id  = optional(string, "test-project")
    gcs_bucket_name = optional(string, "armonik-test-bucket")
  })
  validation {
    condition     = can(regex("^(redis|local|seaweedfs|gcs|embed|null)$", var.object_storage.name))
    error_message = "Must be redis, seaweedfs, gcs, embed, local, or null"
  }
  default = {}
}

variable "queue_storage" {
  type = object({
    name  = optional(string, "rabbitmq")
    image = optional(string, "rabbitmq:4-management")
  })
  description = "Parameters to define the broker and protocol"
  validation {
    condition     = can(regex("^(activemq|rabbitmq|artemis|pubsub|nats|sqs|broker|none)$", var.queue_storage.name))
    error_message = "Must be activemq, rabbitmq, artemis, pubsub, nats, sqs, broker or none"
  }
  default = {}
}

variable "queue_env_vars" {
  type = object({
    user         = optional(string, "admin"),
    password     = optional(string, "admin"),
    host         = optional(string, "queue")
    port         = optional(number, 5672)
    max_priority = optional(number, 10)
    max_retries  = optional(number, 10)
    link_credit  = optional(number, 2)
  })
  description = "Environment variables for the queue"
  default     = {}
}

variable "worker_image" {
  type    = string
  default = "dockerhubaneo/armonik_core_htcmock_test_worker"
}

variable "socket_type" {
  type        = string
  description = "Socket type used by agent and worker to communicate"
  validation {
    condition     = can(regex("^(unixdomainsocket|tcp)$", var.socket_type))
    error_message = "Socket must be either unixdomainsocket or tcp"
  }
  default = "unixdomainsocket"
}

variable "compute_plane" {
  type = object({
    worker = object({
      name                     = optional(string, "armonik.compute.worker")
      port                     = optional(number, 1080)
      serilog_application_name = optional(string, "ArmoniK.Compute.Worker")
    })

    polling_agent = object({
      name                 = optional(string, "armonik.compute.pollingagent")
      image                = optional(string, "dockerhubaneo/armonik_pollingagent")
      port                 = optional(number, 9980)
      max_error_allowed    = optional(number, -1)
      worker_check_retries = optional(number, 10)
      worker_check_delay   = optional(string, "00:00:01")
      // should also be a variable for the worker but there is no distinction between
      // env for the agent and env for the worker
      // They will be used for both
      shared_socket = optional(string, "/cache")
      shared_data   = optional(string, "/comm")
    })
  })
  default = {
    polling_agent = {}
    worker        = {}
  }
}

variable "partition_data" {
  description = "Template to create multiple partitions"
  type = object({
    PartitionId          = optional(string, "TestPartition")
    Priority             = optional(number, 1)
    PodReserved          = optional(number, 50)
    PodMax               = optional(number, 100)
    PreemptionPercentage = optional(number, 20)
    ParentPartitionIds   = optional(list(string), [])
    PodConfiguration = optional(object({
      Configuration = map(string)
    }), null)
  })
  default = {}
}

variable "armonik_metrics_image" {
  type    = string
  default = "dockerhubaneo/armonik_control_metrics"
}

variable "log_driver_image" {
  type    = string
  default = "fluent/fluent-bit:latest"
}

variable "keycloak_image" {
  type    = string
  default = "quay.io/keycloak/keycloak:26.0"
}

variable "enable_keycloak" {
  description = "Deploy a Keycloak identity provider and validate tokens against it"
  type        = bool
  default     = false
}

variable "oauth2_proxy_image" {
  type    = string
  default = "quay.io/oauth2-proxy/oauth2-proxy:v7.15.5"
}

variable "enable_proxy" {
  description = "Deploy oauth2-proxy validating Keycloak tokens behind the ingress_proxy ingress, which writes the user and groups of the caller for the Headers method; requires enable_keycloak"
  type        = bool
  default     = false
  validation {
    condition     = !var.enable_proxy || var.enable_keycloak
    error_message = "enable_proxy requires enable_keycloak: oauth2-proxy validates the tokens of Keycloak"
  }
}

variable "seq_image" {
  type    = string
  default = "datalust/seq:latest"
}

variable "enable_seq" {
  type    = bool
  default = true
}

variable "zipkin_image" {
  type    = string
  default = "openzipkin/zipkin:latest"
}

variable "grafana_image" {
  type    = string
  default = "grafana/grafana:latest"
}

variable "enable_grafana" {
  type    = bool
  default = true
}

variable "prometheus_image" {
  type    = string
  default = "prom/prometheus:latest"
}

variable "enable_prometheus" {
  type    = bool
  default = true
}

variable "database_storage" {
  type = object({
    name  = optional(string, "mongo")
    image = optional(string, "mongo")
  })
  description = "Parameters to define the database backend"
  validation {
    condition     = can(regex("^(mongo|postgresql)$", var.database_storage.name))
    error_message = "Must be mongo or postgresql"
  }
  default = {}
}

variable "postgresql_params" {
  type = object({
    user              = optional(string, "postgres")
    password          = optional(string, "postgres")
    database_name     = optional(string, "database")
    ssl               = optional(bool, false)
    max_pool_size     = optional(number, 100)
    max_connections   = optional(number, 1000)
    exposed_port      = optional(number, 5432)
    min_polling_delay = optional(string, "00:00:01")
    max_polling_delay = optional(string, "00:00:10")
  })
  default = {}
}

variable "otel_collector_image" {
  type    = string
  default = "otel/opentelemetry-collector-contrib:0.83.0"
}


variable "ingress" {
  type = object({
    image = optional(string, "nginxinc/nginx-unprivileged"),
    tag   = optional(string, "1.23.3"),
    configs = optional(map(object({
      port  = number,
      tls   = optional(bool, false),
      mtls  = optional(bool, false),
      proxy = optional(bool, false),
      })),
      {
        ingress = {
          port = 5201
        },
        ingress_tls = {
          port = 5202,
          tls  = true
        },
        ingress_mtls = {
          port = 5203,
          tls  = true,
          mtls = true
      } }
  ) })
  # Without TLS, nginx has no client certificate to verify and forwards an empty one as if it were present
  validation {
    condition     = alltrue([for name, config in var.ingress.configs : config.tls || !config.mtls])
    error_message = "An ingress config with mtls = true must also set tls = true: ${join(", ", [for name, config in var.ingress.configs : name if config.mtls && !config.tls])}"
  }
  # One identity per listener: a caller presents either a certificate or the identity written by the proxy
  validation {
    condition     = alltrue([for name, config in var.ingress.configs : !(config.mtls && config.proxy)])
    error_message = "An ingress config cannot set both mtls and proxy: ${join(", ", [for name, config in var.ingress.configs : name if config.mtls && config.proxy])}"
  }
  default = {}
}

variable "custom_env_vars" {
  type = map(string)
  default = {
    MetricsExporter__Metrics = "completed,error,retried"
  }
}

variable "tracing_exporters" {
  type = object({
    file   = optional(bool, true)
    zipkin = optional(bool, false)
  })
  default = null
}

variable "tracing_ingestion_ports" {
  type = object({
    http   = optional(number, 4317)
    zipkin = optional(number, 9411)
  })
  default = {
  }
}

variable "container_init" {
  type    = bool
  default = true
}

variable "windows" {
  type    = bool
  default = false
}

variable "authorization" {
  description = "Authorization of requests: methods callers authenticate with (None, Cert, Token or Cert,Token; None allows every request), grants and permission sets of the access model"
  type = object({
    authentication  = optional(string, "None")
    config_revision = optional(number, 0)
    permission_sets = optional(list(object({
      name        = string
      permissions = list(string)
    })), [])
    grants = optional(list(object({
      id             = string
      principal      = string
      permission_set = string
      condition      = optional(string)
    })), [])
  })
  validation {
    condition     = contains(["None", "Cert", "Token", "Cert,Token", "Token,Cert"], replace(var.authorization.authentication, " ", ""))
    error_message = "authorization.authentication must be None, Cert, Token or Cert,Token, not '${var.authorization.authentication}'"
  }
  default = {}
}

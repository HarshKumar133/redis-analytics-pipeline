# Terraform configuration for Redis Analytics Pipeline on GCP
terraform {
  required_version = ">= 1.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 4.0"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
      version = "~> 4.0"
    }
  }
  
  backend "gcs" {
    bucket = "redis-analytics-terraform-state"
    prefix = "terraform/state"
  }
}

# Provider configuration
provider "google" {
  project = var.project_id
  region  = var.region
  zone    = var.zone
}

provider "google-beta" {
  project = var.project_id
  region  = var.region
  zone    = var.zone
}

# Enable required APIs
resource "google_project_service" "required_apis" {
  for_each = toset([
    "container.googleapis.com",
    "compute.googleapis.com",
    "bigquery.googleapis.com",
    "redis.googleapis.com",
    "monitoring.googleapis.com",
    "logging.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "iam.googleapis.com"
  ])
  
  service = each.value
  disable_dependent_services = false
  disable_on_destroy = false
}

# VPC Network
resource "google_compute_network" "analytics_vpc" {
  name                    = "analytics-vpc"
  auto_create_subnetworks = false
  routing_mode           = "REGIONAL"
  
  depends_on = [google_project_service.required_apis]
}

# Subnet for GKE
resource "google_compute_subnetwork" "gke_subnet" {
  name          = "gke-subnet"
  ip_cidr_range = "10.0.0.0/20"
  region        = var.region
  network       = google_compute_network.analytics_vpc.id
  
  # Enable flow logs for network monitoring
  log_config {
    aggregation_interval = "INTERVAL_5_SEC"
    flow_sampling       = 0.5
    metadata           = "INCLUDE_ALL_METADATA"
  }
}

# Subnet for Redis
resource "google_compute_subnetwork" "redis_subnet" {
  name          = "redis-subnet"
  ip_cidr_range = "10.1.0.0/20"
  region        = var.region
  network       = google_compute_network.analytics_vpc.id
}

# GKE Cluster
resource "google_container_cluster" "analytics_cluster" {
  name     = "analytics-cluster"
  location = var.zone
  
  # Remove default node pool
  remove_default_node_pool = true
  initial_node_count       = 1
  
  network    = google_compute_network.analytics_vpc.id
  subnetwork = google_compute_subnetwork.gke_subnet.id
  
  # Enable Workload Identity
  workload_pool_config {
    workload_pool = "${var.project_id}.svc.id.goog"
  }
  
  # Enable network policy
  network_policy {
    enabled = true
  }
  
  # Enable monitoring
  monitoring_config {
    enable_components = ["SYSTEM_COMPONENTS", "WORKLOADS"]
    
    managed_prometheus {
      enabled = true
    }
  }
  
  # Enable logging
  logging_config {
    enable_components = ["SYSTEM_COMPONENTS", "WORKLOADS"]
  }
  
  # Master authorized networks
  master_authorized_networks_config {
    cidr_blocks {
      cidr_block   = "0.0.0.0/0"
      display_name = "All"
    }
  }
  
  # Release channel
  release_channel {
    channel = "REGULAR"
  }
  
  depends_on = [google_project_service.required_apis]
}

# GKE Node Pool
resource "google_container_node_pool" "analytics_nodes" {
  name       = "analytics-node-pool"
  location   = var.zone
  cluster    = google_container_cluster.analytics_cluster.name
  node_count = var.node_count
  
  autoscaling {
    min_node_count = var.min_node_count
    max_node_count = var.max_node_count
  }
  
  node_config {
    oauth_scopes = [
      "https://www.googleapis.com/auth/logging.write",
      "https://www.googleapis.com/auth/monitoring",
      "https://www.googleapis.com/auth/devstorage.read_only",
      "https://www.googleapis.com/auth/bigquery",
      "https://www.googleapis.com/auth/cloud-platform"
    ]
    
    labels = {
      env = "production"
    }
    
    machine_type = var.machine_type
    
    disk_size_gb = 100
    disk_type    = "pd-ssd"
    
    # Enable workload identity
    workload_metadata_config {
      mode = "GKE_METADATA"
    }
    
    # Node image
    image_type = "COS_CONTAINERD"
    
    # Shielded nodes
    shielded_instance_config {
      enable_secure_boot          = true
      enable_integrity_monitoring = true
    }
    
    metadata = {
      disable-legacy-endpoints = "true"
    }
  }
  
  management {
    auto_repair  = true
    auto_upgrade = true
  }
  
  upgrade_settings {
    max_surge       = 1
    max_unavailable = 0
  }
}

# Redis Instance
resource "google_redis_instance" "analytics_redis" {
  name           = "analytics-redis"
  tier           = "STANDARD_HA"
  memory_size_gb = 5
  
  region                  = var.region
  alternative_location_id = var.alternative_zone
  
  authorized_network = google_compute_network.analytics_vpc.id
  
  redis_version = "REDIS_7_0"
  
  display_name = "Analytics Redis Instance"
  
  maintenance_policy {
    weekly_maintenance_window {
      day = "SUNDAY"
      start_time {
        hours   = 2
        minutes = 0
      }
    }
  }
  
  depends_on = [google_project_service.required_apis]
}

# BigQuery Dataset
resource "google_bigquery_dataset" "analytics_dataset" {
  dataset_id  = "analytics_data"
  description = "Dataset for analytics pipeline data"
  location    = var.bigquery_location
  
  # Set default table expiration
  default_table_expiration_ms = 365 * 24 * 60 * 60 * 1000  # 1 year
  
  # Labels
  labels = {
    environment = "production"
    project     = "analytics"
  }
  
  # Access control
  access {
    role          = "OWNER"
    user_by_email = "admin@${var.project_id}.iam.gserviceaccount.com"
  }
  
  access {
    role          = "READER"
    user_by_email = "analytics-service@${var.project_id}.iam.gserviceaccount.com"
  }
  
  depends_on = [google_project_service.required_apis]
}

# BigQuery Table for Events
resource "google_bigquery_table" "events_table" {
  dataset_id = google_bigquery_dataset.analytics_dataset.dataset_id
  table_id   = "events"
  
  description = "Analytics events table"
  
  schema = file("${path.module}/schemas/events_schema.json")
  
  # Partitioning
  time_partitioning {
    type                     = "DAY"
    field                    = "timestamp"
    require_partition_filter = false
  }
  
  # Clustering
  clustering = ["event_type", "user_id"]
  
  # Labels
  labels = {
    environment = "production"
    table_type  = "events"
  }
  
  depends_on = [google_bigquery_dataset.analytics_dataset]
}

# BigQuery Table for Aggregations
resource "google_bigquery_table" "aggregations_table" {
  dataset_id = google_bigquery_dataset.analytics_dataset.dataset_id
  table_id   = "aggregations"
  
  description = "Analytics aggregations table"
  
  schema = file("${path.module}/schemas/aggregations_schema.json")
  
  # Partitioning
  time_partitioning {
    type                     = "DAY"
    field                    = "timestamp"
    require_partition_filter = false
  }
  
  # Clustering
  clustering = ["aggregation_type", "time_window"]
  
  # Labels
  labels = {
    environment = "production"
    table_type  = "aggregations"
  }
  
  depends_on = [google_bigquery_dataset.analytics_dataset]
}

# Service Account for Analytics Pipeline
resource "google_service_account" "analytics_service_account" {
  account_id   = "analytics-service"
  display_name = "Analytics Pipeline Service Account"
  description  = "Service account for Redis Analytics Pipeline"
}

# IAM roles for the service account
resource "google_project_iam_member" "analytics_bigquery_user" {
  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.analytics_service_account.email}"
}

resource "google_project_iam_member" "analytics_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.analytics_service_account.email}"
}

resource "google_project_iam_member" "analytics_monitoring_writer" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.analytics_service_account.email}"
}

resource "google_project_iam_member" "analytics_logging_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.analytics_service_account.email}"
}

# Cloud Storage bucket for Terraform state
resource "google_storage_bucket" "terraform_state" {
  name          = "redis-analytics-terraform-state"
  location      = var.region
  force_destroy = false
  
  versioning {
    enabled = true
  }
  
  lifecycle_rule {
    condition {
      age = 365
    }
    action {
      type = "Delete"
    }
  }
  
  uniform_bucket_level_access = true
}

# Cloud Storage bucket for application artifacts
resource "google_storage_bucket" "artifacts" {
  name          = "redis-analytics-artifacts"
  location      = var.region
  force_destroy = false
  
  versioning {
    enabled = true
  }
  
  uniform_bucket_level_access = true
}

# Container Registry
resource "google_container_registry" "registry" {
  project = var.project_id
}

# Outputs
output "gke_cluster_name" {
  description = "GKE cluster name"
  value       = google_container_cluster.analytics_cluster.name
}

output "gke_cluster_endpoint" {
  description = "GKE cluster endpoint"
  value       = google_container_cluster.analytics_cluster.endpoint
}

output "redis_host" {
  description = "Redis instance host"
  value       = google_redis_instance.analytics_redis.host
}

output "redis_port" {
  description = "Redis instance port"
  value       = google_redis_instance.analytics_redis.port
}

output "bigquery_dataset_id" {
  description = "BigQuery dataset ID"
  value       = google_bigquery_dataset.analytics_dataset.dataset_id
}

output "service_account_email" {
  description = "Analytics service account email"
  value       = google_service_account.analytics_service_account.email
}

output "project_id" {
  description = "GCP project ID"
  value       = var.project_id
} 
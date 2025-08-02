# Terraform variables for Redis Analytics Pipeline

variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "GCP region"
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "GCP zone"
  type        = string
  default     = "us-central1-a"
}

variable "alternative_zone" {
  description = "Alternative GCP zone for Redis HA"
  type        = string
  default     = "us-central1-b"
}

variable "bigquery_location" {
  description = "BigQuery dataset location"
  type        = string
  default     = "US"
}

variable "node_count" {
  description = "Number of GKE nodes"
  type        = number
  default     = 3
}

variable "min_node_count" {
  description = "Minimum number of GKE nodes"
  type        = number
  default     = 1
}

variable "max_node_count" {
  description = "Maximum number of GKE nodes"
  type        = number
  default     = 10
}

variable "machine_type" {
  description = "GKE node machine type"
  type        = string
  default     = "e2-standard-4"
}

variable "redis_memory_size_gb" {
  description = "Redis instance memory size in GB"
  type        = number
  default     = 5
}

variable "redis_tier" {
  description = "Redis instance tier"
  type        = string
  default     = "STANDARD_HA"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "production"
  
  validation {
    condition     = contains(["development", "staging", "production"], var.environment)
    error_message = "Environment must be one of: development, staging, production."
  }
}

variable "enable_monitoring" {
  description = "Enable monitoring and logging"
  type        = bool
  default     = true
}

variable "enable_network_policy" {
  description = "Enable network policy on GKE cluster"
  type        = bool
  default     = true
}

variable "enable_workload_identity" {
  description = "Enable Workload Identity on GKE cluster"
  type        = bool
  default     = true
}

variable "enable_shielded_nodes" {
  description = "Enable shielded nodes on GKE"
  type        = bool
  default     = true
}

variable "node_disk_size_gb" {
  description = "GKE node disk size in GB"
  type        = number
  default     = 100
}

variable "node_disk_type" {
  description = "GKE node disk type"
  type        = string
  default     = "pd-ssd"
}

variable "master_authorized_networks" {
  description = "List of CIDR blocks authorized to access GKE master"
  type        = list(object({
    cidr_block   = string
    display_name = string
  }))
  default = [
    {
      cidr_block   = "0.0.0.0/0"
      display_name = "All"
    }
  ]
}

variable "gke_release_channel" {
  description = "GKE release channel"
  type        = string
  default     = "REGULAR"
  
  validation {
    condition     = contains(["RAPID", "REGULAR", "STABLE"], var.gke_release_channel)
    error_message = "GKE release channel must be one of: RAPID, REGULAR, STABLE."
  }
}

variable "bigquery_table_expiration_days" {
  description = "BigQuery table expiration in days"
  type        = number
  default     = 365
}

variable "terraform_state_bucket" {
  description = "GCS bucket for Terraform state"
  type        = string
  default     = "redis-analytics-terraform-state"
}

variable "artifacts_bucket" {
  description = "GCS bucket for application artifacts"
  type        = string
  default     = "redis-analytics-artifacts"
}

variable "vpc_cidr_range" {
  description = "VPC CIDR range"
  type        = string
  default     = "10.0.0.0/16"
}

variable "gke_subnet_cidr_range" {
  description = "GKE subnet CIDR range"
  type        = string
  default     = "10.0.0.0/20"
}

variable "redis_subnet_cidr_range" {
  description = "Redis subnet CIDR range"
  type        = string
  default     = "10.1.0.0/20"
}

variable "enable_flow_logs" {
  description = "Enable VPC flow logs"
  type        = bool
  default     = true
}

variable "flow_logs_aggregation_interval" {
  description = "VPC flow logs aggregation interval"
  type        = string
  default     = "INTERVAL_5_SEC"
}

variable "flow_logs_sampling" {
  description = "VPC flow logs sampling rate"
  type        = number
  default     = 0.5
}

variable "redis_maintenance_window_day" {
  description = "Redis maintenance window day"
  type        = string
  default     = "SUNDAY"
  
  validation {
    condition     = contains(["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"], var.redis_maintenance_window_day)
    error_message = "Redis maintenance window day must be a valid day of the week."
  }
}

variable "redis_maintenance_window_hour" {
  description = "Redis maintenance window hour (0-23)"
  type        = number
  default     = 2
  
  validation {
    condition     = var.redis_maintenance_window_hour >= 0 && var.redis_maintenance_window_hour <= 23
    error_message = "Redis maintenance window hour must be between 0 and 23."
  }
}

variable "tags" {
  description = "Common tags for all resources"
  type        = map(string)
  default = {
    project     = "redis-analytics"
    environment = "production"
    managed_by  = "terraform"
  }
} 
# Variable definitions for Terraform
# Contains configurable parameters like worker count, versions, and paths

variables.tf

variable "vm_user" {
  default = "hadoop-user"
}

variable "vm_password" {
  default = "root"
}

variable "worker_count" {
  description = "Number of worker nodes (auto-scale)"
  default     = 2
}

variable "max_workers" {
  default = 5
}

variable "base_image_path" {
  default = "/var/lib/libvirt/images/CentOS-Stream-9.qcow2"
}

variable "iceberg_version" {
  description = "Apache Iceberg version"
  default     = "1.5.0"
}

variable "iceberg_warehouse_path" {
  description = "Iceberg warehouse location"
  default     = "/warehouse/iceberg"
}

variable "hadoop_version" {
  default = "3.3.6"
}

variable "spark_version" {
  default = "3.5.1"
}

variable "hive_version" {
  default = "3.1.3"
}

variable "kafka_version" {
  default = "3.7.0"
}

variable "trino_version" {
  default = "442"
}



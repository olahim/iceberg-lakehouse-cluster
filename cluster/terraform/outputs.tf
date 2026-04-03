# Output definitions for Terraform
# Exports important values like IP addresses and cluster information

outputs.tf
output "master_ip" {
  value = libvirt_domain.masterdb.network_interface[0].addresses[0]
}

output "worker_ips" {
  value = libvirt_domain.workers[*].network_interface[0].addresses[0]
}

output "worker_count" {
  value = var.worker_count
}

output "iceberg_warehouse_path" {
  value = var.iceberg_warehouse_path
}


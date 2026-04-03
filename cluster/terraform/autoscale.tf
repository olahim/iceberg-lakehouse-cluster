# Auto-scaling configuration
# Handles dynamic worker scaling and triggers post-scaling operations

# autoscale.tf

# Trigger for auto-scaling events
resource "null_resource" "autoscale_trigger" {
  triggers = {
    worker_count = var.worker_count
  }

  provisioner "local-exec" {
    command = <<-EOT
      echo "[$(date)] Scaling cluster to ${var.worker_count} workers"
      cd ../ansible
      ansible-playbook -i inventory.ini playbook.yml --tags "hadoop-worker,spark-worker,kafka-broker"
      
      # Rebalance HDFS after scaling
      ansible masterdb -m shell -a "/opt/hadoop-${var.hadoop_version}/bin/hdfs balancer"
    EOT
  }
}


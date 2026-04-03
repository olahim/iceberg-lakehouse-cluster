
#!/bin/bash

# Script to create the cluster directory structure with commented placeholder files

echo "Creating cluster directory structure..."

# Create the main cluster directory
mkdir -p cluster
cd cluster

# ============================================
# Terraform directory
# ============================================
mkdir -p terraform
cd terraform

cat > main.tf << 'EOF'
# Terraform main configuration file
# Defines the primary infrastructure resources including provider, base image, and VM definitions
EOF

cat > network.tf << 'EOF'
# Network configuration for VMs
# Defines the libvirt network with NAT and DHCP settings for cluster communication
EOF

cat > variables.tf << 'EOF'
# Variable definitions for Terraform
# Contains configurable parameters like worker count, versions, and paths
EOF

cat > autoscale.tf << 'EOF'
# Auto-scaling configuration
# Handles dynamic worker scaling and triggers post-scaling operations
EOF

cat > cloudinit.cfg << 'EOF'
# Cloud-init configuration for VMs
# Sets up users, packages, and initial system configuration on VM boot
EOF

cat > outputs.tf << 'EOF'
# Output definitions for Terraform
# Exports important values like IP addresses and cluster information
EOF

cd ..

# ============================================
# Ansible directory
# ============================================
mkdir -p ansible/roles
cd ansible

cat > inventory.ini << 'EOF'
# Dynamic inventory file for Ansible
# Contains host definitions for master and worker nodes
EOF

cat > playbook.yml << 'EOF'
# Main Ansible playbook
# Orchestrates the complete cluster setup across all nodes
EOF

cat > ansible.cfg << 'EOF'
# Ansible configuration file
# Defines default settings like inventory location, host key checking, and timeout
EOF

# ============================================
# Create all Ansible roles
# ============================================
cd roles

# Role: common
mkdir -p common/{tasks,handlers,vars}
cat > common/tasks/main.yml << 'EOF'
# Common tasks for all nodes
# Installs base packages, configures Java, and sets up system-wide settings
EOF

cat > common/handlers/main.yml << 'EOF'
# Handlers for common role
# Restarts services like NTP when configuration changes
EOF

cat > common/vars/main.yml << 'EOF'
# Variables for common role
# Defines Java version, package lists, and common paths
EOF

# Role: docker
mkdir -p docker/{tasks,templates,vars}
cat > docker/tasks/main.yml << 'EOF'
# Docker installation and configuration tasks
# Installs Docker CE, configures daemon, and starts services
EOF

cat > docker/templates/daemon.json.j2 << 'EOF'
# Docker daemon configuration template
# Configures storage driver, logging, and runtime options
EOF

cat > docker/vars/main.yml << 'EOF'
# Variables for docker role
# Defines Docker and Docker Compose versions
EOF

# Role: hadoop
mkdir -p hadoop/{tasks,templates,vars}
cat > hadoop/tasks/main.yml << 'EOF'
# Main Hadoop tasks
# Downloads, extracts, and configures Hadoop distribution
EOF

cat > hadoop/tasks/master.yml << 'EOF'
# Hadoop master-specific tasks
# Formats NameNode and starts HDFS and YARN services on master node
EOF

cat > hadoop/tasks/worker.yml << 'EOF'
# Hadoop worker-specific tasks
# Starts DataNode and NodeManager services on worker nodes
EOF

cat > hadoop/templates/core-site.xml.j2 << 'EOF'
# Hadoop core-site.xml template
# Configures HDFS default filesystem and temporary directories
EOF

cat > hadoop/templates/hdfs-site.xml.j2 << 'EOF'
# Hadoop hdfs-site.xml template
# Configures NameNode/Datanode directories and replication factor
EOF

cat > hadoop/templates/yarn-site.xml.j2 << 'EOF'
# Hadoop yarn-site.xml template
# Configures ResourceManager host and NodeManager settings
EOF

cat > hadoop/templates/mapred-site.xml.j2 << 'EOF'
# Hadoop mapred-site.xml template
# Configures MapReduce framework to use YARN
EOF

cat > hadoop/templates/hadoop-env.sh.j2 << 'EOF'
# Hadoop environment configuration template
# Sets JAVA_HOME and Hadoop-specific environment variables
EOF

cat > hadoop/vars/main.yml << 'EOF'
# Variables for hadoop role
# Defines Hadoop version, installation path, and replication factor
EOF

# Role: spark
mkdir -p spark/{tasks,templates,vars}
cat > spark/tasks/main.yml << 'EOF'
# Main Spark tasks
# Downloads, extracts, and configures Spark distribution
EOF

cat > spark/tasks/master.yml << 'EOF'
# Spark master-specific tasks
# Starts Spark Master service on master node
EOF

cat > spark/tasks/worker.yml << 'EOF'
# Spark worker-specific tasks
# Starts Spark Worker services connecting to master node
EOF

cat > spark/templates/spark-env.sh.j2 << 'EOF'
# Spark environment configuration template
# Sets Spark master host, worker memory, and Java options
EOF

cat > spark/templates/spark-defaults.conf.j2 << 'EOF'
# Spark defaults configuration template
# Defines default Spark properties like master URL and event log settings
EOF

cat > spark/templates/spark-config.sh.j2 << 'EOF'
# Spark shell configuration template
# Sets SPARK_HOME and creates convenience aliases
EOF

cat > spark/vars/main.yml << 'EOF'
# Variables for spark role
# Defines Spark version and installation path
EOF

# Role: hive
mkdir -p hive/{tasks,templates,vars}
cat > hive/tasks/main.yml << 'EOF'
# Hive installation and configuration tasks
# Downloads Hive, configures metastore, and starts services
EOF

cat > hive/templates/hive-site.xml.j2 << 'EOF'
# Hive configuration template
# Configures metastore connection to PostgreSQL and warehouse directory
EOF

cat > hive/vars/main.yml << 'EOF'
# Variables for hive role
# Defines Hive version and installation path
EOF

# Role: postgres
mkdir -p postgres/{tasks,templates,vars}
cat > postgres/tasks/main.yml << 'EOF'
# PostgreSQL installation and configuration tasks
# Installs PostgreSQL, initializes database, and creates Hive metastore DB
EOF

cat > postgres/templates/pg_hba.conf.j2 << 'EOF'
# PostgreSQL client authentication configuration template
# Defines access policies for database connections
EOF

cat > postgres/templates/postgresql.conf.j2 << 'EOF'
# PostgreSQL server configuration template
# Configures listening address, port, and performance settings
EOF

cat > postgres/vars/main.yml << 'EOF'
# Variables for postgres role
# Defines database names, users, and passwords
EOF

# Role: iceberg
mkdir -p iceberg/{tasks,templates,handlers,vars}
cat > iceberg/tasks/main.yml << 'EOF'
# Apache Iceberg installation and integration tasks
# Downloads Iceberg, copies JARs to Hive/Spark/Trino, and configures catalog
EOF

cat > iceberg/templates/hive-site-iceberg.xml.j2 << 'EOF'
# Iceberg-specific Hive configuration additions
# Enables Iceberg engine in Hive and sets catalog properties
EOF

cat > iceberg/templates/spark-iceberg-config.sh.j2 << 'EOF'
# Spark Iceberg configuration script
# Sets Spark session extensions and Iceberg catalog settings
EOF

cat > iceberg/templates/trino-iceberg.properties.j2 << 'EOF'
# Trino Iceberg catalog configuration
# Configures Hive connector with Iceberg support for Trino
EOF

cat > iceberg/handlers/main.yml << 'EOF'
# Handlers for iceberg role
# Restarts Hive Metastore and Trino services after Iceberg configuration
EOF

cat > iceberg/vars/main.yml << 'EOF'
# Variables for iceberg role
# Defines Iceberg version, installation path, and warehouse location
EOF

# Role: kafka
mkdir -p kafka/{tasks,templates,vars}
cat > kafka/tasks/main.yml << 'EOF'
# Main Kafka tasks
# Downloads and extracts Kafka distribution
EOF

cat > kafka/tasks/controller.yml << 'EOF'
# Kafka KRaft controller tasks for master node
# Configures Kafka as controller and broker, formats storage, and starts service
EOF

cat > kafka/tasks/broker.yml << 'EOF'
# Kafka KRaft broker tasks for worker nodes
# Configures Kafka as broker only and starts service
EOF

cat > kafka/templates/server.properties.j2 << 'EOF'
# Kafka KRaft server configuration template
# Configures roles, node IDs, and listeners for Kafka cluster
EOF

cat > kafka/vars/main.yml << 'EOF'
# Variables for kafka role
# Defines Kafka version and installation path
EOF

# Role: trino
mkdir -p trino/{tasks,templates,vars}
cat > trino/tasks/main.yml << 'EOF'
# Trino installation and configuration tasks
# Downloads Trino, configures catalog, and starts coordinator
EOF

cat > trino/templates/node.properties.j2 << 'EOF'
# Trino node properties template
# Defines node environment, ID, and data directory
EOF

cat > trino/templates/jvm.config.j2 << 'EOF'
# Trino JVM configuration template
# Sets memory settings and GC options for Trino
EOF

cat > trino/templates/config.properties.j2 << 'EOF'
# Trino coordinator configuration template
# Configures HTTP port, query memory limits, and discovery URI
EOF

cat > trino/templates/hive.properties.j2 << 'EOF'
# Trino Hive catalog configuration template
# Connects to Hive Metastore and configures Iceberg support
EOF

cat > trino/vars/main.yml << 'EOF'
# Variables for trino role
# Defines Trino version and installation path
EOF

# Role: superset
mkdir -p superset/{tasks,templates,vars}
cat > superset/tasks/main.yml << 'EOF'
# Apache Superset installation and configuration tasks
# Installs Python dependencies, configures database, and starts service
EOF

cat > superset/templates/superset_config.py.j2 << 'EOF'
# Superset configuration template
# Defines secret key, database URI, and feature flags
EOF

cat > superset/vars/main.yml << 'EOF'
# Variables for superset role
# Defines admin credentials and configuration paths
EOF

# Role: airflow
mkdir -p airflow/{tasks,templates,vars}
cat > airflow/tasks/main.yml << 'EOF'
# Apache Airflow installation and configuration tasks
# Creates directory structure and starts services with Docker Compose
EOF

cat > airflow/templates/airflow.cfg.j2 << 'EOF'
# Airflow configuration template
# Defines executor, database connection, and DAG settings
EOF

cat > airflow/vars/main.yml << 'EOF'
# Variables for airflow role
# Defines Airflow version and home directory
EOF

# Role: monitoring
mkdir -p monitoring/{tasks,templates,vars}
cat > monitoring/tasks/main.yml << 'EOF'
# Monitoring stack installation tasks
# Installs Prometheus and Node Exporter for metrics collection
EOF

cat > monitoring/templates/prometheus.yml.j2 << 'EOF'
# Prometheus configuration template
# Defines scrape intervals and targets for cluster monitoring
EOF

cat > monitoring/templates/node_exporter.service.j2 << 'EOF'
# Node Exporter systemd service template
# Defines service configuration for system metrics exporter
EOF

cat > monitoring/vars/main.yml << 'EOF'
# Variables for monitoring role
# Defines Prometheus and Node Exporter versions
EOF

cd ../../..

# ============================================
# Docker directory
# ============================================
mkdir -p docker/superset
cd docker

cat > docker-compose.yml << 'EOF'
# Docker Compose configuration for supporting services
# Defines Prometheus, Grafana, and Redis containers
EOF

cat > prometheus.yml << 'EOF'
# Prometheus configuration file
# Defines scrape targets for cluster monitoring
EOF

cd superset

cat > Dockerfile << 'EOF'
# Dockerfile for Apache Superset
# Builds custom Superset image with required drivers
EOF

cat > superset_config.py << 'EOF'
# Superset configuration file
# Defines database connections, secret key, and feature flags
EOF

cat > superset_init.sh << 'EOF'
#!/bin/bash
# Superset initialization script
# Runs database upgrades, creates admin user, and initializes application
EOF
chmod +x superset_init.sh

cd ../..

# ============================================
# Dags directory
# ============================================
mkdir -p dags
cd dags

cat > etl_pipeline.py << 'EOF'
# Airflow DAG for ETL pipeline
# Orchestrates data extraction from Kafka, Spark transformation, and Iceberg loading
EOF

cat > iceberg_maintenance.py << 'EOF'
# Airflow DAG for Iceberg table maintenance
# Manages snapshot expiration, file rewriting, and orphan file cleanup
EOF

cd ..

# ============================================
# Summary
# ============================================
echo ""
echo "✅ Directory structure created successfully!"
echo ""
echo "📁 Structure created at: $(pwd)"
echo ""
echo "📊 Summary of created directories:"
echo "   - terraform/        (6 files)"
echo "   - ansible/          (3 files + 12 roles)"
echo "   - docker/           (2 files + superset subdirectory)"
echo "   - dags/             (2 files)"
echo ""
echo "📦 Ansible roles created:"
echo "   common, docker, hadoop, spark, hive, postgres,"
echo "   iceberg, kafka, trino, superset, airflow, monitoring"
echo ""
echo "📝 All files contain comment headers only - ready for content population"


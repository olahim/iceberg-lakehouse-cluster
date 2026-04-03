# Airflow DAG for Iceberg table maintenance
# Manages snapshot expiration, file rewriting, and orphan file cleanup

"""
Iceberg Table Maintenance DAG

This DAG handles routine maintenance operations for Iceberg tables:
1. Expire old snapshots to prevent metadata bloat
2. Rewrite small data files for better performance
3. Remove orphan files to free up storage
4. Compact partitions for query optimization
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Default arguments
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=10),
}

dag = DAG(
    'iceberg_maintenance',
    default_args=default_args,
    description='Iceberg table maintenance (snapshots, compaction, orphan files)',
    schedule_interval='@daily',
    catchup=False,
    tags=['maintenance', 'iceberg', 'optimization'],
)

# List of tables to maintain
ICEberg_TABLES = [
    'iceberg_db.processed_events',
    'iceberg_db.staging_events',
    'iceberg_db.user_actions',
]

# Spark Iceberg configuration
spark_iceberg_opts = """
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    --conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.iceberg.type=hive \
    --conf spark.sql.catalog.iceberg.uri=thrift://masterdb:9083
"""

# Task 1: Expire old snapshots (keep last 5 snapshots)
expire_snapshots_tasks = []
for table in ICEberg_TABLES:
    table_safe = table.replace('.', '_')
    expire_task = BashOperator(
        task_id=f'expire_snapshots_{table_safe}',
        bash_command=f"""
            echo "Expiring snapshots for table: {table}"
            /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql {spark_iceberg_opts} \
                -e "CALL iceberg.system.expire_snapshots('{table}', retain_last=5)"
            echo "Completed snapshot expiration for {table}"
        """,
        dag=dag,
    )
    expire_snapshots_tasks.append(expire_task)

# Task 2: Rewrite small data files (compaction)
rewrite_files_tasks = []
for table in ICEberg_TABLES:
    table_safe = table.replace('.', '_')
    rewrite_task = BashOperator(
        task_id=f'rewrite_files_{table_safe}',
        bash_command=f"""
            echo "Rewriting files for table: {table}"
            /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql {spark_iceberg_opts} \
                -e "CALL iceberg.system.rewrite_data_files(
                    table => '{table}',
                    options => map('target-file-size-bytes', '536870912')
                )"
            echo "Completed file rewrite for {table}"
        """,
        dag=dag,
    )
    rewrite_files_tasks.append(rewrite_task)

# Task 3: Remove orphan files
remove_orphans_tasks = []
for table in ICEberg_TABLES:
    table_safe = table.replace('.', '_')
    orphan_task = BashOperator(
        task_id=f'remove_orphan_files_{table_safe}',
        bash_command=f"""
            echo "Removing orphan files for table: {table}"
            /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql {spark_iceberg_opts} \
                -e "CALL iceberg.system.remove_orphan_files(table => '{table}')"
            echo "Completed orphan file removal for {table}"
        """,
        dag=dag,
    )
    remove_orphans_tasks.append(orphan_task)

# Task 4: Rewrite manifests (optimize metadata)
rewrite_manifests = BashOperator(
    task_id='rewrite_manifests',
    bash_command=f"""
        echo "Rewriting manifests for all tables"
        /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql {spark_iceberg_opts} \
            -e "CALL iceberg.system.rewrite_manifests('iceberg_db.processed_events')"
        /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql {spark_iceberg_opts} \
            -e "CALL iceberg.system.rewrite_manifests('iceberg_db.staging_events')"
        echo "Completed manifest rewrite"
    """,
    dag=dag,
)

# Task 5: Migrate table to new partition spec (if needed)
migrate_partition = BashOperator(
    task_id='migrate_partition_spec',
    bash_command=f"""
        echo "Checking and migrating partition spec if needed"
        /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql {spark_iceberg_opts} \
            -e "
            -- Add new partition spec if not exists
            ALTER TABLE iceberg.iceberg_db.processed_events 
            SET TBLPROPERTIES ('write.partition-evolution.enabled'='true');
            "
        echo "Partition evolution enabled"
    """,
    dag=dag,
)

# Task 6: Analyze table statistics
analyze_tables = BashOperator(
    task_id='analyze_tables',
    bash_command=f"""
        echo "Analyzing table statistics"
        for table in processed_events staging_events user_actions; do
            /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql {spark_iceberg_opts} \
                -e "ANALYZE TABLE iceberg.iceberg_db.$\{{table}} COMPUTE STATISTICS FOR ALL COLUMNS"
        done
        echo "Completed table analysis"
    """,
    dag=dag,
)

# Task 7: Generate maintenance report
maintenance_report = BashOperator(
    task_id='maintenance_report',
    bash_command=f"""
        echo "Generating Iceberg maintenance report"
        REPORT_DATE=$(date +%Y%m%d_%H%M%S)
        REPORT_FILE="/tmp/iceberg_report_${{REPORT_DATE}}.txt"
        
        echo "=== Iceberg Maintenance Report ===" > $REPORT_FILE
        echo "Date: $(date)" >> $REPORT_FILE
        echo "" >> $REPORT_FILE
        
        for table in processed_events staging_events user_actions; do
            echo "Table: $table" >> $REPORT_FILE
            /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql {spark_iceberg_opts} \
                -e "SELECT COUNT(*) as snapshot_count FROM iceberg.iceberg_db.${{table}}.snapshots" \
                2>/dev/null >> $REPORT_FILE
            echo "" >> $REPORT_FILE
        done
        
        # Copy report to HDFS
        hdfs dfs -mkdir -p /data/maintenance/reports/
        hdfs dfs -put -f $REPORT_FILE /data/maintenance/reports/
        rm $REPORT_FILE
        
        echo "Maintenance report saved to HDFS"
    """,
    dag=dag,
)

# Define dependencies
# Run expire snapshots first, then rewrite files, then remove orphans
for expire, rewrite, orphan in zip(expire_snapshots_tasks, rewrite_files_tasks, remove_orphans_tasks):
    expire >> rewrite >> orphan

# Chain remaining tasks
all_maintenance_tasks = remove_orphans_tasks + [rewrite_manifests, migrate_partition]
for task in all_maintenance_tasks:
    task >> analyze_tables >> maintenance_report


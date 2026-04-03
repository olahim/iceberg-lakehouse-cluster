# Airflow DAG for ETL pipeline
# Orchestrates data extraction from Kafka, Spark transformation, and Iceberg loading 

"""
ETL Pipeline DAG for Iceberg Lakehouse

This DAG orchestrates the complete ETL workflow:
1. Extract: Consume data from Kafka and write to HDFS
2. Transform: Process data with Spark and create Iceberg tables
3. Load: Write transformed data to Iceberg format
4. Optimize: Run Iceberg maintenance tasks
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.models import Variable

# Default arguments for all tasks
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ['alerts@example.com'],
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2),
}

# DAG definition
dag = DAG(
    'etl_pipeline',
    default_args=default_args,
    description='ETL pipeline with Spark, Hive, Iceberg, and Trino',
    schedule_interval='@hourly',
    catchup=False,
    tags=['etl', 'iceberg', 'lakehouse'],
)

# Spark configuration for Iceberg
spark_iceberg_conf = {
    'spark.sql.extensions': 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
    'spark.sql.catalog.iceberg': 'org.apache.iceberg.spark.SparkCatalog',
    'spark.sql.catalog.iceberg.type': 'hive',
    'spark.sql.catalog.iceberg.uri': 'thrift://masterdb:9083',
    'spark.sql.catalog.iceberg.warehouse': '/warehouse/iceberg',
    'spark.sql.defaultCatalog': 'iceberg',
    'spark.executor.memory': '2g',
    'spark.executor.cores': '2',
}

# Task 1: Check Kafka topic availability
check_kafka_topic = BashOperator(
    task_id='check_kafka_topic',
    bash_command="""
        /opt/kafka_2.13-3.7.0/bin/kafka-topics.sh \
            --bootstrap-server masterdb:9092 \
            --list | grep -q raw_data || \
        /opt/kafka_2.13-3.7.0/bin/kafka-topics.sh \
            --bootstrap-server masterdb:9092 \
            --create --topic raw_data --partitions 3 --replication-factor 2
    """,
    dag=dag,
)

# Task 2: Consume Kafka messages to HDFS
kafka_to_hdfs = BashOperator(
    task_id='kafka_to_hdfs',
    bash_command="""
        TIMESTAMP=$(date +%Y%m%d_%H%M%S)
        /opt/kafka_2.13-3.7.0/bin/kafka-console-consumer.sh \
            --bootstrap-server masterdb:9092 \
            --topic raw_data \
            --from-beginning \
            --max-messages 10000 \
            --timeout-ms 5000 > /tmp/raw_data_${TIMESTAMP}.json
        
        # Upload to HDFS if file has content
        if [ -s /tmp/raw_data_${TIMESTAMP}.json ]; then
            hdfs dfs -mkdir -p /data/raw/dt=$(date +%Y%m%d)/hr=$(date +%H)
            hdfs dfs -put /tmp/raw_data_${TIMESTAMP}.json /data/raw/dt=$(date +%Y%m%d)/hr=$(date +%H)/
            rm /tmp/raw_data_${TIMESTAMP}.json
        fi
    """,
    dag=dag,
)

# Task 3: Spark transformation to Iceberg table
spark_transform_iceberg = SparkSubmitOperator(
    task_id='spark_transform_iceberg',
    application='/opt/airflow/dags/spark_transform_iceberg.py',
    name='iceberg-etl-transform',
    conn_id='spark_default',
    conf=spark_iceberg_conf,
    verbose=True,
    dag=dag,
)

# Task 4: Create/Update Iceberg table from transformed data
create_iceberg_table = BashOperator(
    task_id='create_iceberg_table',
    bash_command="""
        /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql \
            --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
            --conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog \
            --conf spark.sql.catalog.iceberg.type=hive \
            --conf spark.sql.catalog.iceberg.uri=thrift://masterdb:9083 \
            -e "
            CREATE TABLE IF NOT EXISTS iceberg.iceberg_db.processed_events (
                event_id BIGINT,
                event_type STRING,
                event_time TIMESTAMP,
                user_id STRING,
                payload STRING,
                processed_time TIMESTAMP,
                dt STRING
            ) USING iceberg
            PARTITIONED BY (dt)
            TBLPROPERTIES (
                'write.format.default'='parquet',
                'write.target-file-size-bytes'='536870912',
                'history.expire.max-snapshot-age-ms'='604800000',
                'history.expire.min-snapshots-to-keep'='5'
            )
            "
    """,
    dag=dag,
)

# Task 5: Load data into Iceberg table
load_iceberg_table = BashOperator(
    task_id='load_iceberg_table',
    bash_command="""
        DT=$(date +%Y%m%d)
        /opt/spark-3.5.1-bin-hadoop3/bin/spark-sql \
            --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
            --conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog \
            --conf spark.sql.catalog.iceberg.type=hive \
            -e "
            INSERT INTO iceberg.iceberg_db.processed_events
            SELECT 
                event_id,
                event_type,
                event_time,
                user_id,
                payload,
                CURRENT_TIMESTAMP() as processed_time,
                '$DT' as dt
            FROM iceberg.iceberg_db.staging_events
            "
    """,
    dag=dag,
)

# Task 6: Run Trino query for analytics
trino_analytics = BashOperator(
    task_id='trino_analytics',
    bash_command="""
        trino --server masterdb:8080 --execute "
        SELECT 
            event_type,
            COUNT(*) as event_count,
            DATE(event_time) as event_date,
            COUNT(DISTINCT user_id) as unique_users
        FROM iceberg.iceberg_db.processed_events
        WHERE event_time > CURRENT_TIMESTAMP - INTERVAL '24' HOUR
        GROUP BY event_type, DATE(event_time)
        ORDER BY event_date DESC, event_count DESC;
        "
    """,
    dag=dag,
)

# Task 7: Export results to CSV for Superset
export_to_csv = BashOperator(
    task_id='export_to_csv',
    bash_command="""
        trino --server masterdb:8080 --execute "
        SELECT 
            event_type,
            COUNT(*) as event_count,
            DATE(event_time) as event_date,
            COUNT(DISTINCT user_id) as unique_users
        FROM iceberg.iceberg_db.processed_events
        WHERE event_time > CURRENT_TIMESTAMP - INTERVAL '7' DAY
        GROUP BY event_type, DATE(event_time)
        ORDER BY event_date DESC
        " --output-format CSV > /tmp/analytics_metrics_$(date +%Y%m%d).csv
        
        # Copy to HDFS for persistence
        hdfs dfs -mkdir -p /data/analytics/daily/
        hdfs dfs -put -f /tmp/analytics_metrics_$(date +%Y%m%d).csv /data/analytics/daily/
    """,
    dag=dag,
)

# Define task dependencies
check_kafka_topic >> kafka_to_hdfs >> spark_transform_iceberg >> create_iceberg_table
create_iceberg_table >> load_iceberg_table >> trino_analytics >> export_to_csv


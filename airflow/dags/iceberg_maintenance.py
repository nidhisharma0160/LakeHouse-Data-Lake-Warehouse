from airflow import DAG
from airflow.providers.trino.operators.trino import TrinoOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'iceberg_maintenance',
    default_args=default_args,
    description='Perform compaction/Z-ordering and snapshot expiration for Iceberg tables via Trino',
    schedule_interval='@daily',
    catchup=False,
) as dag:

    # 1. Optimize the table with Z-ordering (partitioned by day natively via dbt)
    optimize_users = TrinoOperator(
        task_id='optimize_users_table',
        trino_conn_id='trino_default',
        sql="""
        ALTER TABLE iceberg.default.users_partitioned
        EXECUTE optimize(
            file_size_threshold => '100MB'
        )
        """
    )
    # Note: If you want to use explicit Z-ordering in Trino for a specific column (e.g. email or id):
    # ALTER TABLE ... EXECUTE optimize(file_size_threshold => '100MB') WHERE ...
    # Z-ordering is not directly an arg in Trino optimize as of older Trino, but recent Trino versions 
    # support 'ORDER BY' or 'ZORDER BY' in table properties or during rewrite.
    # We rely on the dbt partitioning to ensure clustering.

    # 2. Expire old snapshots to reclaim space and maintain metadata performance
    expire_snapshots = TrinoOperator(
        task_id='expire_snapshots',
        trino_conn_id='trino_default',
        sql="""
        ALTER TABLE iceberg.default.users_partitioned
        EXECUTE expire_snapshots(retention_threshold => '7d')
        """
    )

    # 3. Clean up orphan files
    remove_orphan_files = TrinoOperator(
        task_id='remove_orphan_files',
        trino_conn_id='trino_default',
        sql="""
        ALTER TABLE iceberg.default.users_partitioned
        EXECUTE remove_orphan_files(retention_threshold => '7d')
        """
    )

    optimize_users >> expire_snapshots >> remove_orphan_files

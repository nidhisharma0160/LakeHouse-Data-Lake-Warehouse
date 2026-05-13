from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def run_great_expectations():
    import great_expectations as gx
    from great_expectations.core.batch import BatchRequest
    from great_expectations.data_context.types.base import (
        DataContextConfig,
        DatasourceConfig,
        FilesystemStoreBackendDefaults,
        S3StoreBackendDefaults,
    )
    
    # We build an in-memory DataContext configured to write Data Docs to MinIO
    # We use the S3 credentials exposed to the Airflow container (if any) or explicitly passing them.
    # We will just write locally and use an S3 store for docs.
    
    import boto3
    from botocore.client import Config
    
    # Ensure bucket exists (just in case minio-init missed it)
    s3 = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='admin',
        aws_secret_access_key='password',
        region_name='us-east-1',
        config=Config(signature_version='s3v4')
    )
    try:
        s3.head_bucket(Bucket='data-quality')
    except:
        s3.create_bucket(Bucket='data-quality')

    data_context_config = DataContextConfig(
        datasources={
            "trino_iceberg": DatasourceConfig(
                class_name="Datasource",
                execution_engine={
                    "class_name": "SqlAlchemyExecutionEngine",
                    "connection_string": "trino://admin@trino:8080/iceberg/default",
                },
                data_connectors={
                    "default_inferred_data_connector_name": {
                        "class_name": "InferredAssetSqlDataConnector",
                        "include_schema_name": True,
                    },
                },
            )
        },
        store_backend_defaults=FilesystemStoreBackendDefaults(root_directory="/tmp/gx"),
        data_docs_sites={
            "s3_site": {
                "class_name": "SiteBuilder",
                "show_how_to_buttons": False,
                "store_backend": {
                    "class_name": "TupleS3StoreBackend",
                    "bucket": "data-quality",
                    "endpoint_url": "http://minio:9000",
                    "aws_access_key_id": "admin",
                    "aws_secret_access_key": "password",
                },
                "site_index_builder": {
                    "class_name": "DefaultSiteIndexBuilder"
                }
            }
        }
    )

    context = gx.get_context(project_config=data_context_config)

    # Create expectation suite
    suite_name = "users_partitioned_suite"
    context.add_or_update_expectation_suite(expectation_suite_name=suite_name)

    # Get validator
    batch_request = BatchRequest(
        datasource_name="trino_iceberg",
        data_connector_name="default_inferred_data_connector_name",
        data_asset_name="default.users_partitioned",
    )
    
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=suite_name
    )

    # Define Expectations
    validator.expect_column_values_to_not_be_null(column="id")
    validator.expect_column_values_to_be_unique(column="id")
    validator.expect_column_values_to_not_be_null(column="email")
    validator.expect_column_values_to_match_regex(column="email", regex="^\\S+@\\S+\\.\\S+$")

    validator.save_expectation_suite(discard_failed_expectations=False)

    # Run Checkpoint
    checkpoint_config = {
        "name": "users_checkpoint",
        "config_version": 1.0,
        "class_name": "SimpleCheckpoint",
        "run_name_template": "%Y%m%d-%H%M%S-users-validation",
    }
    context.add_or_update_checkpoint(**checkpoint_config)
    
    result = context.run_checkpoint(
        checkpoint_name="users_checkpoint",
        validations=[
            {
                "batch_request": batch_request,
                "expectation_suite_name": suite_name
            }
        ]
    )

    # Build S3 Data Docs
    context.build_data_docs(site_names=["s3_site"])
    
    if not result["success"]:
        logging.error("Data Quality checks failed!")
        raise Exception("Great Expectations validation failed.")
    else:
        logging.info("Data Quality checks passed!")

with DAG(
    'data_quality_checks',
    default_args=default_args,
    description='Run Great Expectations on Iceberg Silver layer',
    schedule_interval='@daily',
    catchup=False,
) as dag:

    run_gx = PythonOperator(
        task_id='run_great_expectations',
        python_callable=run_great_expectations
    )

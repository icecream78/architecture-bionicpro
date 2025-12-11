from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime, timedelta
import pandas as pd
import requests
import logging
from typing import Dict, Any
from airflow.models import Variable
from transformation_utils import (
    create_date_dimension,
    aggregate_sensor_data,
    transform_crm_data,
    transform_device_data,
    enrich_sensor_data_with_activity_types,
    calculate_advanced_metrics,
    load_to_data_mart,
    create_clickhouse_tables
)

# Default arguments for the DAG
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 12, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'sla': timedelta(hours=2)
}

# Initialize the DAG
dag = DAG(
    'prosthetic_reporting_etl',
    default_args=default_args,
    description='ETL for prosthetic device reporting combining CRM and sensor data',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    catchup=False,
    tags=['etl', 'prosthetic', 'reporting', 'crm', 'sensors'],
    max_active_runs=1  # Only allow one instance of this DAG to run at a time
)

# Function to extract CRM data
def extract_crm_data(**context):
    """
    Extract customer and device data from CRM system
    """
    logging.info("Starting CRM data extraction")

    # In a real implementation, this would connect to your CRM API
    # For this example, we'll simulate the data extraction
    try:
        # Simulate API call to CRM
        # crm_api_url = Variable.get("crm_api_url")
        # headers = {"Authorization": f"Bearer {Variable.get('crm_api_token')}"}
        # response = requests.get(f"{crm_api_url}/customers", headers=headers)

        # For demo purposes, we'll create sample CRM data
        crm_data = [
            {"customer_id": 1, "first_name": "John", "last_name": "Smith", "email": "john.smith@example.com", "device_id": "DEV001"},
            {"customer_id": 2, "first_name": "Jane", "last_name": "Doe", "email": "jane.doe@example.com", "device_id": "DEV002"},
            {"customer_id": 3, "first_name": "Robert", "last_name": "Johnson", "email": "robert.johnson@example.com", "device_id": "DEV003"},
        ]

        # Convert to DataFrame
        df = pd.DataFrame(crm_data)

        # Save to temporary location for next step
        df.to_csv('/tmp/crm_data.csv', index=False)
        logging.info(f"CRM data extraction completed. Rows: {len(df)}")

    except Exception as e:
        logging.exception("Error extracting CRM data:")
        raise

# Function to extract sensor data
def extract_sensor_data(**context):
    """
    Extract telemetry data from prosthetic device sensors
    """
    logging.info("Starting sensor data extraction")

    try:
        # Simulate reading from sensor data source
        # In real implementation, this could be from IoT platform, database, etc.
        sensor_data = [
            {"sensor_id": 1, "device_id": "DEV001", "customer_id": 1, "timestamp": "2024-12-01 08:30:00", "usage_minutes": 120, "battery_level": 85, "activity_type": "walking"},
            {"sensor_id": 2, "device_id": "DEV001", "customer_id": 1, "timestamp": "2024-12-01 12:15:00", "usage_minutes": 90, "battery_level": 80, "activity_type": "standing"},
            {"sensor_id": 3, "device_id": "DEV002", "customer_id": 2, "timestamp": "2024-12-01 09:00:00", "usage_minutes": 150, "battery_level": 90, "activity_type": "walking"},
            {"sensor_id": 4, "device_id": "DEV003", "customer_id": 3, "timestamp": "2024-12-01 10:45:00", "usage_minutes": 75, "battery_level": 75, "activity_type": "walking"},
            {"sensor_id": 5, "device_id": "DEV001", "customer_id": 1, "timestamp": "2024-12-02 07:20:00", "usage_minutes": 110, "battery_level": 88, "activity_type": "walking"},
        ]

        df = pd.DataFrame(sensor_data)
        df['timestamp'] = pd.to_datetime(df['timestamp'])

        # Save to temporary location
        df.to_csv('/tmp/sensor_data.csv', index=False)
        logging.info(f"Sensor data extraction completed. Rows: {len(df)}")

    except Exception as e:
        logging.exception("Error extracting sensor data:")
        raise

# Function to validate data
def validate_data(**context):
    """
    Validate extracted data quality
    """
    logging.info("Starting data validation")

    try:
        # Load both datasets
        crm_df = pd.read_csv('/tmp/crm_data.csv')
        sensor_df = pd.read_csv('/tmp/sensor_data.csv')
        sensor_df['timestamp'] = pd.to_datetime(sensor_df['timestamp'])

        # Validation checks
        validation_results = []

        # Check for null values in critical fields
        crm_nulls = crm_df.isnull().sum()
        sensor_nulls = sensor_df.isnull().sum()

        if crm_nulls['customer_id'].sum() > 0:
            validation_results.append("CRM data has null customer_id values")
        if sensor_nulls['device_id'].sum() > 0:
            validation_results.append("Sensor data has null device_id values")

        # Check data ranges
        if (sensor_df['usage_minutes'] < 0).any():
            validation_results.append("Sensor data has negative usage_minutes")

        if (sensor_df['battery_level'] < 0).any() or (sensor_df['battery_level'] > 100).any():
            validation_results.append("Sensor data has invalid battery_level values")

        # Log validation results
        if validation_results:
            logging.warning(f"Data validation issues found: {validation_results}")
        else:
            logging.info("Data validation passed")

    except Exception as e:
        logging.exception("Error during data validation:")
        raise

# Function to transform data
def transform_data(**context):
    """
    Transform and join CRM and sensor data to create the reporting data mart
    """
    logging.info("Starting data transformation")

    try:
        # Load datasets
        crm_df = pd.read_csv('/tmp/crm_data.csv')
        sensor_df = pd.read_csv('/tmp/sensor_data.csv')
        sensor_df['timestamp'] = pd.to_datetime(sensor_df['timestamp'])

        # Use transformation utilities
        # Create date dimension
        min_date = sensor_df['timestamp'].min().date()
        max_date = sensor_df['timestamp'].max().date()
        date_dim = create_date_dimension(min_date.strftime('%Y-%m-%d'), max_date.strftime('%Y-%m-%d'))
        date_dim.to_csv('/tmp/date_dim.csv', index=False)

        # Transform CRM data
        transformed_crm = transform_crm_data(crm_df)
        transformed_crm.to_csv('/tmp/transformed_crm.csv', index=False)

        # Transform device data
        device_dim = transform_device_data(crm_df)
        device_dim.to_csv('/tmp/device_dim.csv', index=False)

        # Aggregate sensor data
        aggregated_sensor = aggregate_sensor_data(sensor_df)

        # Enrich with activity types
        enriched_sensor = enrich_sensor_data_with_activity_types(aggregated_sensor)

        # Calculate advanced metrics
        final_df = calculate_advanced_metrics(enriched_sensor)

        # Join with CRM data to add customer details
        result_df = final_df.merge(
            transformed_crm[['customer_id', 'first_name', 'last_name', 'email', 'phone']],
            on='customer_id',
            how='left'
        )

        # Save transformed data
        result_df.to_csv('/tmp/transformed_data.csv', index=False)
        logging.info(f"Data transformation completed. Rows: {len(result_df)}")

    except Exception as e:
        logging.exception("Error during data transformation:")
        raise

# Function to create ClickHouse tables
def create_clickhouse_tables_task(**context):
    """
    Create ClickHouse tables for the data mart
    """
    logging.info("Creating ClickHouse tables")

    try:
        # Use the function from transformation_utils
        create_clickhouse_tables('clickhouse_prosthetic_db')
        logging.info("ClickHouse tables created successfully")

    except Exception as e:
        logging.exception("Error creating ClickHouse tables:")
        raise

# Function to load data to staging
def load_staging_data(**context):
    """
    Load transformed data to staging tables
    """
    logging.info("Loading data to staging tables")

    try:
        # Load CRM data to staging
        crm_df = pd.read_csv('/tmp/crm_data.csv')

        # In a real implementation, we would use psycopg2 to insert data
        # For this example, we'll just log the operation
        logging.info(f"Loading {len(crm_df)} CRM records to staging")

        # Load sensor data to staging
        sensor_df = pd.read_csv('/tmp/sensor_data.csv')
        sensor_df['timestamp'] = pd.to_datetime(sensor_df['timestamp'])
        logging.info(f"Loading {len(sensor_df)} sensor records to staging")

    except Exception as e:
        logging.exception("Error loading staging data:")
        raise

# Function to load data to data mart
def load_data_mart(**context):
    """
    Load transformed data to the final data mart tables
    """
    logging.info("Loading data to data mart")

    try:
        # Load transformed data
        transformed_df = pd.read_csv('/tmp/transformed_data.csv')

        # Load date dimension
        date_dim_df = pd.read_csv('/tmp/date_dim.csv')

        # Load CRM data
        crm_df = pd.read_csv('/tmp/transformed_crm.csv')

        # Load device dimension
        device_dim_df = pd.read_csv('/tmp/device_dim.csv')

        # Use transformation utilities to load data to appropriate tables
        load_to_data_mart(crm_df, 'dim_customers', 'clickhouse_prosthetic_db')
        load_to_data_mart(device_dim_df, 'dim_devices', 'clickhouse_prosthetic_db')
        load_to_data_mart(date_dim_df, 'dim_date', 'clickhouse_prosthetic_db')
        load_to_data_mart(transformed_df, 'fact_prosthetic_usage', 'clickhouse_prosthetic_db')

        logging.info("All data loaded to data mart successfully")

    except Exception as e:
        logging.exception("Error loading data mart:")
        raise

# Define tasks
extract_crm_task = PythonOperator(
    task_id='extract_crm_data',
    python_callable=extract_crm_data,
    dag=dag
)

extract_sensor_task = PythonOperator(
    task_id='extract_sensor_data',
    python_callable=extract_sensor_data,
    dag=dag
)

validate_data_task = PythonOperator(
    task_id='validate_data',
    python_callable=validate_data,
    dag=dag
)

transform_data_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag
)

create_tables_task = PythonOperator(
    task_id='create_clickhouse_tables',
    python_callable=create_clickhouse_tables_task,
    dag=dag
)

load_data_mart_task = PythonOperator(
    task_id='load_data_mart',
    python_callable=load_data_mart,
    dag=dag
)

# Define task dependencies
extract_crm_task >> [extract_sensor_task]
extract_sensor_task >> validate_data_task
validate_data_task >> transform_data_task
transform_data_task >> create_tables_task
create_tables_task >> load_data_mart_task
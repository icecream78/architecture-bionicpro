import pandas as pd
import numpy as np
import logging
from typing import Dict, Any, List
from datetime import datetime
from clickhouse_driver import Client
from airflow.models import Variable


def create_date_dimension(start_date: str, end_date: str) -> pd.DataFrame:
    """
    Create a date dimension table with various date attributes
    """
    logging.info(f"Creating date dimension from {start_date} to {end_date}")

    dates = pd.date_range(start=start_date, end=end_date, freq='D')

    # Create the date dimension with season assignment using conditional logic instead of pd.cut
    # to avoid duplicate label issues
    date_dim = pd.DataFrame({
        'date': dates,
        'date_id': dates.strftime('%Y%m%d').astype(int),
        'day_of_week': dates.dayofweek,  # 0=Monday, 6=Sunday
        'day_of_month': dates.day,
        'day_of_year': dates.dayofyear,
        'week_of_year': dates.isocalendar().week.astype(int),
        'month': dates.month,
        'month_name': dates.month_name(),
        'quarter': dates.quarter,
        'year': dates.year,
        'is_weekend': (dates.dayofweek >= 5).astype(int),  # 5=Saturday, 6=Sunday
    })

    # Create season assignment using conditional logic to avoid duplicate labels entirely
    day_of_year = dates.dayofyear

    # Create season based on day of year ranges
    season = []
    for day in day_of_year:
        if 1 <= day <= 79:  # Dec 21 - Mar 20: Winter
            season.append('Winter')
        elif 80 <= day <= 171:  # Mar 21 - Jun 20: Spring
            season.append('Spring')
        elif 172 <= day <= 264:  # Jun 21 - Sep 21: Summer
            season.append('Summer')
        elif 265 <= day <= 354:  # Sep 22 - Dec 20: Autumn
            season.append('Autumn')
        else:  # Remaining days (Dec 21 onwards) are Winter
            season.append('Winter')

    date_dim['season'] = season

    # Adjust for year wraparound - late December and early January should be the same season
    date_dim.loc[(date_dim['month'] == 12) & (date_dim['day_of_month'] >= 21), 'season'] = 'Winter'
    date_dim.loc[(date_dim['month'] == 1) & (date_dim['day_of_month'] <= 20), 'season'] = 'Winter'

    return date_dim


def aggregate_sensor_data(sensor_df: pd.DataFrame) -> pd.DataFrame:
    """
    Aggregate sensor data by customer and date
    """
    logging.info("Aggregating sensor data by customer and date")

    # Convert timestamp to date for grouping
    sensor_df['usage_date'] = pd.to_datetime(sensor_df['timestamp']).dt.date
    sensor_df['date_id'] = pd.to_datetime(sensor_df['timestamp']).dt.strftime('%Y%m%d').astype(int)

    # Group by customer and date to create daily summaries
    grouped = sensor_df.groupby(['customer_id', 'device_id', 'usage_date', 'date_id'])

    # Perform aggregations separately to avoid MultiIndex issues
    agg_usage_minutes = grouped['usage_minutes'].agg(['sum', 'mean']).add_suffix('_usage_minutes')
    agg_battery_level = grouped['battery_level'].agg(['mean', 'min', 'max']).add_suffix('_battery_level')
    agg_sensor_id = grouped['sensor_id'].count().rename('activity_count')
    agg_activity_type = grouped['activity_type'].apply(lambda x: x.mode().iloc[0] if not x.mode().empty else 'unknown').rename('primary_activity_type')

    # Combine all aggregations
    aggregated = pd.concat([agg_usage_minutes, agg_battery_level, agg_sensor_id, agg_activity_type], axis=1).reset_index()

    # Rename columns to have meaningful names
    aggregated = aggregated.rename(columns={
        'sum_usage_minutes': 'total_usage_minutes',
        'mean_usage_minutes': 'avg_usage_minutes',
        'mean_battery_level': 'avg_battery_level',
        'min_battery_level': 'min_battery_level',
        'max_battery_level': 'max_battery_level'
    })

    # Calculate derived metrics
    aggregated['usage_intensity_score'] = (
        (aggregated['total_usage_minutes'] / 240) * 100  # Normalize against 4-hour max usage
    ).round(4)

    # Additional metrics
    aggregated['avg_signal_quality'] = 85  # Placeholder - would come from actual sensor data
    aggregated['max_signal_quality'] = 95  # Placeholder - would come from actual sensor data
    aggregated['min_signal_quality'] = 75 # Placeholder - would come from actual sensor data

    return aggregated


def transform_crm_data(crm_df: pd.DataFrame) -> pd.DataFrame:
    """
    Transform CRM data to fit the data mart schema
    """
    logging.info("Transforming CRM data")

    # Basic transformation - in real implementation would include more business logic
    transformed_df = crm_df.copy()

    # Add any additional CRM transformations here
    # For example, segment customers based on purchase history, etc.

    # Ensure required columns exist
    if 'phone' not in transformed_df.columns:
        transformed_df['phone'] = None
    if 'address' not in transformed_df.columns:
        transformed_df['address'] = None
    if 'registration_date' not in transformed_df.columns:
        transformed_df['registration_date'] = datetime.now().date()

    return transformed_df


def transform_device_data(crm_df: pd.DataFrame) -> pd.DataFrame:
    """
    Create device dimension data from CRM data
    """
    logging.info("Creating device dimension data")

    # Create device dimension from CRM data
    device_dim = crm_df[['device_id', 'customer_id']].copy()

    # Add device-specific information (in real implementation would come from device registry)
    device_dim['device_model'] = 'Prosthetic Model X'
    device_dim['device_serial'] = device_dim['device_id']  # In real implementation would be different
    device_dim['device_type'] = 'Leg Prosthetic'
    device_dim['purchase_date'] = datetime.now().date()
    device_dim['warranty_end_date'] = datetime.now().date().replace(year=datetime.now().year + 2)
    device_dim['activation_date'] = datetime.now().date()

    return device_dim


def load_to_data_mart(df: pd.DataFrame, table_name: str, conn_id: str = 'clickhouse_prosthetic_db'):
    """
    Load transformed data to the ClickHouse data mart
    """
    logging.info(f"Loading {len(df)} records to {table_name}")

    try:
        # Get connection details from Airflow variables or connections
        host = Variable.get(f"{conn_id}_host", default_var="clickhouse")
        port = Variable.get(f"{conn_id}_port", default_var=9000)
        database = Variable.get(f"{conn_id}_db", default_var="prosthetic_reporting")
        username = Variable.get(f"{conn_id}_user", default_var="default")
        password = Variable.get(f"{conn_id}_password", default_var="")

        # Connect to ClickHouse
        client = Client(
            host=host,
            port=port,
            database=database,
            user=username,
            password=password
        )

        # Get the table schema to ensure column compatibility
        schema_query = f"DESCRIBE {table_name}"
        table_schema = client.execute(schema_query)

        # Extract column names and types from the schema
        table_structure = [(col[0], col[1]) for col in table_schema]  # (name, type)
        table_columns = [col[0] for col in table_structure]

        # Filter DataFrame columns to only include those that exist in the table
        available_columns = [col for col in df.columns if col in table_columns]
        filtered_df = df[available_columns].copy()  # Use copy to avoid modifying original

        if len(available_columns) != len(df.columns):
            missing_cols = set(df.columns) - set(available_columns)
            logging.warning(f"Columns not in {table_name}: {missing_cols}. Only inserting available columns.")

        # Clean the data by replacing NaN values appropriately for each column type
        for col in filtered_df.columns:
            # Replace all kinds of missing values (NaN, NaT, None) with None for database insertion
            filtered_df[col] = filtered_df[col].apply(
                lambda x: None if pd.isna(x) or (isinstance(x, float) and np.isnan(x)) else x
            )

        # Handle date/datetime columns to ensure they're in proper format for ClickHouse
        for col_name, col_type in table_structure:
            if col_name in filtered_df.columns:
                # If it's a date/datetime column, parse it appropriately
                if 'Date' in col_type or 'Timestamp' in col_type:
                    try:
                        # Convert string dates to proper datetime objects
                        filtered_df[col_name] = pd.to_datetime(filtered_df[col_name], errors='coerce').dt.date
                        # Replace NaT with None
                        filtered_df[col_name] = filtered_df[col_name].apply(
                            lambda x: None if pd.isna(x) else x
                        )
                    except Exception as e:
                        logging.warning(f"Could not convert column {col_name} to date: {str(e)}")

        # Convert filtered DataFrame to list of tuples for insertion
        records = [tuple(row) for row in filtered_df.to_numpy()]

        # Get column names for the INSERT statement
        columns = ', '.join(filtered_df.columns)

        # Prepare the INSERT statement
        insert_query = f"INSERT INTO {table_name} ({columns}) VALUES"

        # Execute the insert
        client.execute(insert_query, records)

        logging.info(f"Successfully loaded {len(df)} records to {table_name}")

    except Exception as e:
        logging.exception(f"Error loading data to {table_name}:")
        raise


def create_clickhouse_tables(conn_id: str = 'clickhouse_prosthetic_db'):
    """
    Create ClickHouse tables for the data mart
    """
    logging.info("Creating ClickHouse tables for data mart")

    try:
        # Get connection details from Airflow variables or connections
        host = Variable.get(f"{conn_id}_host", default_var="clickhouse")
        port = Variable.get(f"{conn_id}_port", default_var=9000)
        database = Variable.get(f"{conn_id}_db", default_var="prosthetic_reporting")
        username = Variable.get(f"{conn_id}_user", default_var="default")
        password = Variable.get(f"{conn_id}_password", default_var="")

        # Connect to ClickHouse
        client = Client(
            host=host,
            port=port,
            database=database,
            user=username,
            password=password
        )

        # Read the SQL schema file
        with open('/opt/airflow/dags/sql/create_data_mart_clickhouse.sql', 'r') as sql_file:
            sql_commands = sql_file.read()

        # Split and execute each command separately
        commands = [cmd.strip() for cmd in sql_commands.split(';') if cmd.strip()]

        for command in commands:
            if command.upper().startswith('CREATE') or command.upper().startswith('INSERT') or command.upper().startswith('USE'):
                client.execute(command)

        logging.info("Successfully created ClickHouse tables")

    except Exception as e:
        logging.exception("Error creating ClickHouse tables:")
        raise


def enrich_sensor_data_with_activity_types(sensor_df: pd.DataFrame) -> pd.DataFrame:
    """
    Enrich sensor data with activity type IDs
    """
    logging.info("Enriching sensor data with activity type IDs")

    # Map activity types to IDs (in real implementation would join with dim_activity_types)
    activity_mapping = {
        'walking': 1,
        'standing': 2,
        'sitting': 3,
        'stairs': 4,
        'running': 5,
        'sleeping': 6,
        'exercise': 7,
        'unknown': 8
    }

    sensor_df['activity_type_id'] = sensor_df['primary_activity_type'].map(activity_mapping)

    # Handle unmapped activities
    sensor_df['activity_type_id'] = sensor_df['activity_type_id'].fillna(8)  # Default to 'unknown'

    return sensor_df


def calculate_advanced_metrics(aggregated_df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculate advanced metrics for reporting
    """
    logging.info("Calculating advanced metrics")

    # Calculate comfort and performance scores (these would be based on actual sensor metrics)
    aggregated_df['comfort_score'] = (
        (aggregated_df['avg_battery_level'] / 100 * 5) +  # Battery contributes to comfort
        (aggregated_df['avg_usage_minutes'] / 240 * 3) +  # Usage pattern contributes to comfort
        2 # Base score
    ).round(2).clip(1, 10)  # Clamp between 1 and 10

    aggregated_df['performance_score'] = (
        (aggregated_df['usage_intensity_score'] / 100 * 7) +  # Usage intensity contributes to performance
        (aggregated_df['avg_battery_level'] / 100 * 3)  # Battery health contributes to performance
    ).round(2).clip(1, 10)  # Clamp between 1 and 10

    # Calculate additional metrics
    aggregated_df['steps_count'] = (aggregated_df['total_usage_minutes'] * 1.2).astype(int)  # Estimate
    aggregated_df['distance_meters'] = (aggregated_df['steps_count'] * 0.75).round(2)  # Estimate
    aggregated_df['calories_burned'] = (aggregated_df['total_usage_minutes'] * 0.8).astype(int)  # Estimate

    return aggregated_df
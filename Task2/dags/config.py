# Configuration file for Prosthetic Reporting ETL

# DAG Configuration
DAG_CONFIG = {
    'dag_id': 'prosthetic_reporting_etl',
    'description': 'ETL for prosthetic device reporting combining CRM and sensor data',
    'schedule_interval': '0 2 * * *',  # Daily at 2 AM
    'catchup': False,
    'max_active_runs': 1,
    'tags': ['etl', 'prosthetic', 'reporting', 'crm', 'sensors']
}

# Data source configurations
DATA_SOURCES = {
    'crm_api': {
        'base_url': 'http://crm-api:8080',
        'timeout': 30,
        'retry_count': 3
    },
    'sensor_data': {
        'source_type': 'kafka',  # or 'database', 'api', etc.
        'connection_string': 'kafka://sensor-broker:9092',
        'topic': 'prosthetic_telemetry'
    }
}

# Database configuration
DB_CONFIG = {
    'clickhouse_prosthetic_db': {
        'host': 'clickhouse',
        'port': 9000,
        'database': 'prosthetic_reporting',
        'username': 'default',
        'password': '',
        'engine': 'clickhouse'
    }
}

# Transformation parameters
TRANSFORMATION_PARAMS = {
    'max_usage_minutes_per_day': 24 * 60,  # 24 hours in minutes
    'intensity_normalization_base': 240,   # 4 hours as base for intensity calculation
    'comfort_score_weights': {
        'battery_health': 0.5,
        'usage_pattern': 0.3,
        'activity_type': 0.2
    },
    'performance_score_weights': {
        'usage_intensity': 0.7,
        'battery_efficiency': 0.3
    }
}

# Validation rules
VALIDATION_RULES = {
    'battery_level_range': (0, 100),
    'usage_minutes_range': (0, 1440),  # Max minutes in a day
    'required_fields': [
        'customer_id',
        'device_id',
        'timestamp',
        'usage_minutes'
    ]
}

# Scheduling parameters
SCHEDULING_CONFIG = {
    'daily_full_load_time': '02:00',
    'incremental_load_interval': '*/4 * * * *',  # Every 4 hours
    'data_retention_days': 365,  # Keep 1 year of data
    'archive_after_days': 180   # Archive after 6 months
}

# Notification settings
NOTIFICATION_CONFIG = {
    'on_failure': ['data-team@example.com'],
    'on_success': False,
    'sla_alert_threshold': 2  # Hours
}

# ClickHouse specific settings
CLICKHOUSE_CONFIG = {
    'connection_timeout': 30,
    'send_receive_timeout': 120,
    'compress': True,
    'settings': {
        'max_memory_usage': 10000000000,  # 10GB
        'max_threads': 8
    }
}
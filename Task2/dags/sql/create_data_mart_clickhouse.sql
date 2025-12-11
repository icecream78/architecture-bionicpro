-- Create the OLAP Data Mart Schema for Prosthetic Device Reporting in ClickHouse

-- Create database if it doesn't exist
CREATE DATABASE IF NOT EXISTS prosthetic_reporting;

-- Use the database
USE prosthetic_reporting;

-- Dimension table: Customers
CREATE TABLE IF NOT EXISTS dim_customers (
    customer_id UInt32,
    first_name String,
    last_name String,
    email String,
    phone Nullable(String),
    address Nullable(String),
    registration_date Date DEFAULT today(),
    customer_segment String DEFAULT 'Standard',
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (customer_id)
SETTINGS index_granularity = 8192;

-- Dimension table: Devices
CREATE TABLE IF NOT EXISTS dim_devices (
    device_id String,
    customer_id UInt32,
    device_model String,
    device_serial String,
    device_type String,
    purchase_date Date,
    warranty_end_date Date,
    activation_date Date,
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (device_id, customer_id)
SETTINGS index_granularity = 8192;

-- Dimension table: Date
CREATE TABLE IF NOT EXISTS dim_date (
    date_id UInt32,  -- Format: YYYYMMDD
    date Date NOT NULL,
    day_of_week UInt8,          -- 0=Monday, 6=Sunday
    day_of_month UInt8,         -- 1-31
    day_of_year UInt16,         -- 1-366
    week_of_year UInt8,         -- 1-53
    month UInt8,                -- 1-12
    month_name String,
    quarter UInt8,              -- 1-4
    year UInt16,                -- 4 digit year
    is_weekend UInt8,
    is_holiday UInt8 DEFAULT 0,
    season String
) ENGINE = MergeTree()
ORDER BY (date_id)
SETTINGS index_granularity = 8192;

-- Dimension table: Activity Types
CREATE TABLE IF NOT EXISTS dim_activity_types (
    activity_type_id UInt32,
    activity_type_name String,
    activity_category String,
    description Nullable(String),
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (activity_type_id)
SETTINGS index_granularity = 8192;

-- Fact table: Prosthetic Usage (using SummingMergeTree for aggregations)
CREATE TABLE IF NOT EXISTS fact_prosthetic_usage (
    usage_record_id UInt64,
    customer_id UInt32,
    device_id String,
    date_id UInt32,
    activity_type_id UInt32,
    usage_minutes UInt32,
    usage_seconds UInt32 DEFAULT 0,
    battery_start_level Nullable(UInt8),
    battery_end_level Nullable(UInt8),
    avg_battery_level Nullable(Float32),
    min_battery_level Nullable(UInt8),
    max_battery_level Nullable(UInt8),
    steps_count UInt32 DEFAULT 0,
    distance_meters Nullable(Float32) DEFAULT 0,
    calories_burned UInt32 DEFAULT 0,
    max_signal_quality Nullable(UInt8),
    avg_signal_quality Nullable(Float32),
    min_signal_quality Nullable(UInt8),
    activity_count UInt32,
    usage_intensity_score Nullable(Float32),  -- Normalized score 0-100
    comfort_score Nullable(Float32),          -- User-rated comfort 1-10
    performance_score Nullable(Float32),      -- Calculated performance score
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (customer_id, date_id, device_id)
PARTITION BY toYYYYMM(toDate(toString(date_id)))
SETTINGS index_granularity = 8192;

-- Create table for usage summary (materialized view)
CREATE TABLE IF NOT EXISTS customer_usage_summary_mv AS fact_prosthetic_usage ENGINE = AggregatingMergeTree()
ORDER BY (customer_id, toYear(toDate(toString(date_id))), toMonth(toDate(toString(date_id))))
SETTINGS index_granularity = 8192;

-- Insert default activity types
INSERT INTO dim_activity_types (activity_type_id, activity_type_name, activity_category, description) VALUES
(1, 'walking', 'mobility', 'Normal walking activity'),
(2, 'standing', 'stationary', 'Standing in one place'),
(3, 'sitting', 'stationary', 'Sitting down'),
(4, 'stairs', 'mobility', 'Climbing stairs'),
(5, 'running', 'mobility', 'Running activity'),
(6, 'sleeping', 'rest', 'Rest period'),
(7, 'exercise', 'activity', 'Exercise routine'),
(8, 'unknown', 'unknown', 'Unknown activity type');

-- Create a view for easier reporting
CREATE VIEW IF NOT EXISTS customer_usage_summary AS
SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    c.email,
    d.device_id,
    d.device_model,
    toYear(toDate(toString(fpu.date_id))) as year,
    toMonth(toDate(toString(fpu.date_id))) as month,
    toMonthName(toDate(toString(fpu.date_id))) as month_name,
    sum(fpu.usage_minutes) as total_usage_minutes,
    avg(fpu.avg_battery_level) as avg_battery_level,
    avg(fpu.usage_intensity_score) as avg_intensity_score,
    count(fpu.usage_record_id) as activity_days
FROM fact_prosthetic_usage fpu
JOIN dim_customers c ON fpu.customer_id = c.customer_id
JOIN dim_devices d ON fpu.device_id = d.device_id
GROUP BY
    c.customer_id, c.first_name, c.last_name, c.email,
    d.device_id, d.device_model,
    toYear(toDate(toString(fpu.date_id))),
    toMonth(toDate(toString(fpu.date_id))),
    toMonthName(toDate(toString(fpu.date_id)));

-- Create a view for daily user reports
CREATE VIEW IF NOT EXISTS user_daily_report AS
SELECT
    c.customer_id,
    concat(c.first_name, ' ', c.last_name) as customer_name,
    d.device_id,
    toDate(toString(fpu.date_id)) as date,
    fpu.usage_minutes,
    fpu.avg_battery_level,
    fpu.usage_intensity_score,
    at.activity_type_name,
    fpu.comfort_score,
    fpu.performance_score
FROM fact_prosthetic_usage fpu
JOIN dim_customers c ON fpu.customer_id = c.customer_id
JOIN dim_devices d ON fpu.device_id = d.device_id
JOIN dim_activity_types at ON fpu.activity_type_id = at.activity_type_id;
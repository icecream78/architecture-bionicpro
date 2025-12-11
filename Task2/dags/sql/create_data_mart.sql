-- Create the OLAP Data Mart Schema for Prosthetic Device Reporting

-- Drop existing tables if they exist (for development)
DROP SCHEMA IF EXISTS prosthetic_reporting CASCADE;
CREATE SCHEMA prosthetic_reporting;

-- Set search path to new schema
SET search_path TO prosthetic_reporting;

-- Dimension table: Customers
CREATE TABLE dim_customers (
    customer_id INTEGER PRIMARY KEY,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(200),
    phone VARCHAR(50),
    address TEXT,
    registration_date DATE,
    customer_segment VARCHAR(50) DEFAULT 'Standard',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dimension table: Devices
CREATE TABLE dim_devices (
    device_id VARCHAR(50) PRIMARY KEY,
    customer_id INTEGER,
    device_model VARCHAR(100),
    device_serial VARCHAR(100),
    device_type VARCHAR(50),
    purchase_date DATE,
    warranty_end_date DATE,
    activation_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES dim_customers(customer_id)
);

-- Dimension table: Date
CREATE TABLE dim_date (
    date_id INTEGER PRIMARY KEY,  -- Format: YYYYMMDD
    date DATE NOT NULL,
    day_of_week INTEGER,          -- 0=Sunday, 1=Monday, ... 6=Saturday
    day_of_month INTEGER,         -- 1-31
    day_of_year INTEGER,          -- 1-366
    week_of_year INTEGER,         -- 1-53
    month INTEGER,                -- 1-12
    month_name VARCHAR(10),
    quarter INTEGER,              -- 1-4
    year INTEGER,                 -- 4 digit year
    is_weekend BOOLEAN,
    is_holiday BOOLEAN DEFAULT FALSE,
    season VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dimension table: Activity Types
CREATE TABLE dim_activity_types (
    activity_type_id SERIAL PRIMARY KEY,
    activity_type_name VARCHAR(50) UNIQUE NOT NULL,
    activity_category VARCHAR(50),
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Fact table: Prosthetic Usage
CREATE TABLE fact_prosthetic_usage (
    usage_record_id SERIAL PRIMARY KEY,
    customer_id INTEGER,
    device_id VARCHAR(50),
    date_id INTEGER,
    activity_type_id INTEGER,
    usage_minutes INTEGER,
    usage_seconds INTEGER DEFAULT 0,
    battery_start_level INTEGER,
    battery_end_level INTEGER,
    avg_battery_level DECIMAL(5,2),
    min_battery_level INTEGER,
    max_battery_level INTEGER,
    steps_count INTEGER DEFAULT 0,
    distance_meters DECIMAL(10,2) DEFAULT 0,
    calories_burned INTEGER DEFAULT 0,
    max_signal_quality INTEGER,
    avg_signal_quality INTEGER,
    min_signal_quality INTEGER,
    activity_count INTEGER,
    usage_intensity_score DECIMAL(7,4),  -- Normalized score 0-100
    comfort_score DECIMAL(5,2),          -- User-rated comfort 1-10
    performance_score DECIMAL(5,2),      -- Calculated performance score
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES dim_customers(customer_id),
    FOREIGN KEY (device_id) REFERENCES dim_devices(device_id),
    FOREIGN KEY (date_id) REFERENCES dim_date(date_id),
    FOREIGN KEY (activity_type_id) REFERENCES dim_activity_types(activity_type_id)
);

-- Create indexes for performance
CREATE INDEX idx_fact_usage_customer_date ON fact_prosthetic_usage(customer_id, date_id);
CREATE INDEX idx_fact_usage_device_date ON fact_prosthetic_usage(device_id, date_id);
CREATE INDEX idx_fact_usage_date ON fact_prosthetic_usage(date_id);
CREATE INDEX idx_fact_usage_activity ON fact_prosthetic_usage(activity_type_id);

-- Insert default activity types
INSERT INTO dim_activity_types (activity_type_name, activity_category, description) VALUES
('walking', 'mobility', 'Normal walking activity'),
('standing', 'stationary', 'Standing in one place'),
('sitting', 'stationary', 'Sitting down'),
('stairs', 'mobility', 'Climbing stairs'),
('running', 'mobility', 'Running activity'),
('sleeping', 'rest', 'Rest period'),
('exercise', 'activity', 'Exercise routine');

-- Create a view for easier reporting
CREATE VIEW customer_usage_summary AS
SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    c.email,
    d.device_id,
    d.device_model,
    dd.year,
    dd.month,
    dd.month_name,
    SUM(fpu.usage_minutes) as total_usage_minutes,
    AVG(fpu.avg_battery_level) as avg_battery_level,
    AVG(fpu.usage_intensity_score) as avg_intensity_score,
    COUNT(fpu.usage_record_id) as activity_days
FROM fact_prosthetic_usage fpu
JOIN dim_customers c ON fpu.customer_id = c.customer_id
JOIN dim_devices d ON fpu.device_id = d.device_id
JOIN dim_date dd ON fpu.date_id = dd.date_id
GROUP BY
    c.customer_id, c.first_name, c.last_name, c.email,
    d.device_id, d.device_model,
    dd.year, dd.month, dd.month_name;

-- Create a view for daily user reports
CREATE VIEW user_daily_report AS
SELECT
    c.customer_id,
    CONCAT(c.first_name, ' ', c.last_name) as customer_name,
    d.device_id,
    dd.date,
    fpu.usage_minutes,
    fpu.avg_battery_level,
    fpu.usage_intensity_score,
    at.activity_type_name,
    fpu.comfort_score,
    fpu.performance_score
FROM fact_prosthetic_usage fpu
JOIN dim_customers c ON fpu.customer_id = c.customer_id
JOIN dim_devices d ON fpu.device_id = d.device_id
JOIN dim_date dd ON fpu.date_id = dd.date_id
JOIN dim_activity_types at ON fpu.activity_type_id = at.activity_type_id;
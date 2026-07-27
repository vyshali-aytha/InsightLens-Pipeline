-- CREATE DATABASE IF NOT EXISTS bbi;

CREATE SCHEMA IF NOT EXISTS insightlens;
SET search_path TO insightlens;

CREATE TABLE dim_customer (
    customer_key SERIAL PRIMARY KEY,
    customer_id VARCHAR(20) NOT NULL,
    customer_name VARCHAR(100),
    city VARCHAR(50),
    segment VARCHAR(20),
    gender VARCHAR(10),
    mobile VARCHAR(15),
    email VARCHAR(100),
    join_date DATE,
    is_active BOOLEAN DEFAULT TRUE,
    effective_from DATE DEFAULT CURRENT_DATE,
    effective_to DATE DEFAULT '9999-12-31',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_by VARCHAR(50) DEFAULT CURRENT_USER,
    updated_by VARCHAR(50) DEFAULT CURRENT_USER
);

CREATE TABLE dim_product (
    product_key SERIAL PRIMARY KEY,
    product_id VARCHAR(20) NOT NULL,
    product_name VARCHAR(100),
    category VARCHAR(50),
    subcategory VARCHAR(50),
    company_name VARCHAR(100),
    unit_price NUMERIC(10,2),
    is_active BOOLEAN DEFAULT TRUE,
    effective_from DATE DEFAULT CURRENT_DATE,
    effective_to DATE DEFAULT '9999-12-31',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_by VARCHAR(50) DEFAULT CURRENT_USER,
    updated_by VARCHAR(50) DEFAULT CURRENT_USER
);

CREATE TABLE dim_store (
    store_key SERIAL PRIMARY KEY,
    store_id VARCHAR(20) NOT NULL,
    store_name VARCHAR(100),
    city VARCHAR(50),
    state VARCHAR(50),
    store_status BOOLEAN DEFAULT TRUE,
    is_active BOOLEAN DEFAULT TRUE,
    effective_from DATE DEFAULT CURRENT_DATE,
    effective_to DATE DEFAULT '9999-12-31',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_by VARCHAR(50) DEFAULT CURRENT_USER,
    updated_by VARCHAR(50) DEFAULT CURRENT_USER
);

CREATE TABLE dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE,
    day INTEGER,
    month INTEGER,
    quarter INTEGER,
    year INTEGER,
    weekday VARCHAR(20)
);

CREATE TABLE etl_file_info (
    file_id SERIAL PRIMARY KEY,
    file_name VARCHAR(255) NOT NULL,
    file_type VARCHAR(50),
    file_size_kb NUMERIC(10,2),
    file_received TIMESTAMP,
    total_records INTEGER,
    status VARCHAR(20) DEFAULT 'PENDING',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_by VARCHAR(50) DEFAULT CURRENT_USER,
    updated_by VARCHAR(50) DEFAULT CURRENT_USER,
    file_hash VARCHAR(64)
);

CREATE TABLE fact_sales (
    transaction_id BIGSERIAL PRIMARY KEY,
    file_id INTEGER,
    customer_key INTEGER NOT NULL,
    product_key INTEGER NOT NULL,
    store_key INTEGER NOT NULL,
    date_key INTEGER NOT NULL,
    payment_id INTEGER,
    quantity INTEGER,
    unit_price NUMERIC(10,2),
    discount NUMERIC(5,2),
    gross_amount NUMERIC(12,2),
    net_amount NUMERIC(12,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_by VARCHAR(50) DEFAULT CURRENT_USER,
    updated_by VARCHAR(50) DEFAULT CURRENT_USER,

    FOREIGN KEY (customer_key) REFERENCES dim_customer(customer_key),
    FOREIGN KEY (product_key) REFERENCES dim_product(product_key),
    FOREIGN KEY (store_key) REFERENCES dim_store(store_key),
    FOREIGN KEY (date_key) REFERENCES dim_date(date_key),
    FOREIGN KEY (file_id) REFERENCES etl_file_info(file_id)
);

CREATE TABLE dim_payment (
    payment_id SERIAL PRIMARY KEY,
    transaction_id BIGINT,
    store_key INTEGER,
    customer_key INTEGER,
    payment_method VARCHAR(50) NOT NULL,
    payment_provider VARCHAR(50),
    payment_status VARCHAR(50),
    amount NUMERIC(12,2),
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_by VARCHAR(50) DEFAULT CURRENT_USER,
    updated_by VARCHAR(50) DEFAULT CURRENT_USER
);

CREATE TABLE fact_returns (
    return_id VARCHAR(30) PRIMARY KEY,
    transaction_id BIGINT NOT NULL,
    customer_key INTEGER NOT NULL,
    product_key INTEGER NOT NULL,
    date_key INTEGER NOT NULL,
    return_qty INTEGER,
    return_amount NUMERIC(12,2),
    reason VARCHAR(100),
    return_status VARCHAR(50) DEFAULT 'Pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_by VARCHAR(50) DEFAULT CURRENT_USER,
    updated_by VARCHAR(50) DEFAULT CURRENT_USER,

    FOREIGN KEY (transaction_id) REFERENCES fact_sales(transaction_id),
    FOREIGN KEY (customer_key) REFERENCES dim_customer(customer_key),
    FOREIGN KEY (product_key) REFERENCES dim_product(product_key),
    FOREIGN KEY (date_key) REFERENCES dim_date(date_key)
);

CREATE TABLE fact_inventory (
    inventory_id BIGSERIAL PRIMARY KEY,
    product_key INTEGER NOT NULL,
    store_key INTEGER NOT NULL,
    date_key INTEGER NOT NULL,
    stock_capacity INTEGER,
    reorder_level INTEGER,
    available_stock INTEGER,
    inventory_status VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_by VARCHAR(50) DEFAULT CURRENT_USER,
    updated_by VARCHAR(50) DEFAULT CURRENT_USER,

    FOREIGN KEY (product_key) REFERENCES dim_product(product_key),
    FOREIGN KEY (store_key) REFERENCES dim_store(store_key),
    FOREIGN KEY (date_key) REFERENCES dim_date(date_key)
);

CREATE TABLE etl_process_log (
    process_id SERIAL PRIMARY KEY,
    file_id INTEGER NOT NULL,
    start_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    end_time TIMESTAMP,
    records_success INTEGER DEFAULT 0,
    records_failed INTEGER DEFAULT 0,
    status VARCHAR(20),
    message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_by VARCHAR(50) DEFAULT CURRENT_USER,
    updated_by VARCHAR(50) DEFAULT CURRENT_USER,
    FOREIGN KEY (file_id) REFERENCES etl_file_info(file_id)
);

CREATE TABLE etl_error_log (
    error_id SERIAL PRIMARY KEY,
    file_id INTEGER REFERENCES etl_file_info(file_id),
    record_data TEXT,
    error_message TEXT NOT NULL,
    error_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ---------------------------------------------------------------------------
-- Load-layer support columns (added for Stage 3 / load_db.py)
-- ---------------------------------------------------------------------------
-- transaction_id (fact_sales) and payment_id (dim_payment) are both DB-
-- generated (BIGSERIAL / SERIAL). The incoming SALES/PAYMENTS CSVs carry
-- their OWN natural transaction_id/payment_id values from the source
-- system, with no column to record the CSV -> DB id mapping. These two
-- columns close that gap: they let the loader look up "has this CSV row
-- already been loaded?" via ON CONFLICT ... DO NOTHING (idempotent
-- re-runs), and let fact_sales / dim_payment be inserted independently
-- of each other despite the circular FK between them.
ALTER TABLE fact_sales
ADD COLUMN source_transaction_id VARCHAR(30) UNIQUE;

ALTER TABLE dim_payment
ADD COLUMN source_payment_id VARCHAR(30) UNIQUE;

ALTER TABLE fact_sales
ADD CONSTRAINT fk_sales_payment
FOREIGN KEY (payment_id)
REFERENCES dim_payment(payment_id);

ALTER TABLE dim_payment
ADD CONSTRAINT fk_payment_transaction FOREIGN KEY (transaction_id)
REFERENCES fact_sales(transaction_id);

ALTER TABLE dim_payment
ADD CONSTRAINT fk_payment_store FOREIGN KEY (store_key)
REFERENCES dim_store(store_key);

ALTER TABLE dim_payment
ADD CONSTRAINT fk_payment_customer FOREIGN KEY (customer_key)
REFERENCES dim_customer(customer_key);

CREATE INDEX idx_fs_customer ON fact_sales(customer_key);
CREATE INDEX idx_fs_product ON fact_sales(product_key);
CREATE INDEX idx_fs_store ON fact_sales(store_key);
CREATE INDEX idx_fs_date ON fact_sales(date_key);

CREATE INDEX idx_fr_transaction ON fact_returns(transaction_id);
CREATE INDEX idx_fr_product ON fact_returns(product_key);

CREATE INDEX idx_fi_product ON fact_inventory(product_key);
CREATE INDEX idx_fi_store ON fact_inventory(store_key);

CREATE INDEX idx_dim_customer_city ON dim_customer(city);
CREATE INDEX idx_dim_store_city ON dim_store(city);
CREATE INDEX idx_dim_product_category ON dim_product(category);
CREATE INDEX idx_dim_customer_segment ON dim_customer(segment);
CREATE INDEX idx_dim_date_ym ON dim_date(year, month);

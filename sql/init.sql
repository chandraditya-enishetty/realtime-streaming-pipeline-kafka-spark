-- sql/init.sql
-- Runs automatically when PostgreSQL container starts.
-- Creates the tables that Spark Streaming writes to.

CREATE TABLE IF NOT EXISTS orders (
    order_id        VARCHAR(36) PRIMARY KEY,
    customer_id     VARCHAR(20) NOT NULL,
    product         VARCHAR(100) NOT NULL,
    category        VARCHAR(50) NOT NULL,
    quantity        INTEGER NOT NULL,
    unit_price      NUMERIC(10, 2) NOT NULL,
    total_amount    NUMERIC(10, 2) NOT NULL,
    payment_method  VARCHAR(30) NOT NULL,
    country         VARCHAR(50) NOT NULL,
    order_status    VARCHAR(20) NOT NULL,
    event_timestamp TIMESTAMP NOT NULL,
    processed_at    TIMESTAMP DEFAULT NOW()
);

-- Aggregated metrics table (updated every micro-batch)
CREATE TABLE IF NOT EXISTS order_metrics (
    metric_time     TIMESTAMP PRIMARY KEY,
    total_orders    INTEGER,
    total_revenue   NUMERIC(12, 2),
    avg_order_value NUMERIC(10, 2),
    top_category    VARCHAR(50),
    top_country     VARCHAR(50)
);

-- Revenue by category (for dashboard)
CREATE TABLE IF NOT EXISTS revenue_by_category (
    category        VARCHAR(50) PRIMARY KEY,
    total_revenue   NUMERIC(12, 2),
    order_count     INTEGER,
    updated_at      TIMESTAMP DEFAULT NOW()
);

-- Revenue by country (for dashboard)
CREATE TABLE IF NOT EXISTS revenue_by_country (
    country         VARCHAR(50) PRIMARY KEY,
    total_revenue   NUMERIC(12, 2),
    order_count     INTEGER,
    updated_at      TIMESTAMP DEFAULT NOW()
);

-- Index for fast dashboard queries
CREATE INDEX IF NOT EXISTS idx_orders_timestamp ON orders(event_timestamp);
CREATE INDEX IF NOT EXISTS idx_orders_category  ON orders(category);
CREATE INDEX IF NOT EXISTS idx_orders_country   ON orders(country);

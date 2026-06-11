
-- 1. RAW DATA of response API
CREATE TABLE IF NOT EXISTS raw_exchange_rates (
    id              SERIAL PRIMARY KEY,
    base_currency   VARCHAR(3) NOT NULL,
    target_currencies TEXT NOT NULL,
    raw_response    JSONB NOT NULL,
    api_date        DATE,
    ingestion_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    execution_date  DATE NOT NULL
);

-- Index on execution date
CREATE INDEX IF NOT EXISTS idx_raw_execution_date ON raw_exchange_rates(execution_date);

-- 2. Structured table (one row per currency pair and date)
CREATE TABLE IF NOT EXISTS exchange_rates (
    id              SERIAL PRIMARY KEY,
    base_currency   VARCHAR(3) NOT NULL,
    target_currency VARCHAR(3) NOT NULL,
    rate            NUMERIC(18, 8) NOT NULL,
    rate_date       DATE NOT NULL,
    ingestion_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    execution_date  DATE NOT NULL,
    CONSTRAINT uq_exchange_rate UNIQUE (base_currency, target_currency, rate_date)
);

CREATE INDEX IF NOT EXISTS idx_exchange_rates_pair ON exchange_rates(base_currency, target_currency);
CREATE INDEX IF NOT EXISTS idx_exchange_rates_date ON exchange_rates(rate_date);

-- 3. Rejected records (data cemetery)
CREATE TABLE IF NOT EXISTS rejected_records (
    id              SERIAL PRIMARY KEY,
    execution_date  DATE NOT NULL,
    base_currency   VARCHAR(3),
    target_currency VARCHAR(3),
    raw_data        TEXT NOT NULL,
    rejection_reason TEXT NOT NULL,
    rejection_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_rejected_execution ON rejected_records(execution_date);

-- 4. Data quality check log
CREATE TABLE IF NOT EXISTS data_quality_log (
    id              SERIAL PRIMARY KEY,
    execution_date  DATE NOT NULL,
    check_name      VARCHAR(100) NOT NULL,
    dimension       VARCHAR(50) NOT NULL,
    status          VARCHAR(20) NOT NULL,
    details         TEXT,
    checked_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dq_execution ON data_quality_log(execution_date);

-- 5. Rate variation alerts
CREATE TABLE IF NOT EXISTS alert_variations (
    id              SERIAL PRIMARY KEY,
    base_currency   VARCHAR(3) NOT NULL,
    target_currency VARCHAR(3) NOT NULL,
    previous_rate   NUMERIC(18, 8) NOT NULL,
    current_rate    NUMERIC(18, 8) NOT NULL,
    variation_pct   NUMERIC(10, 4) NOT NULL,
    alert_threshold NUMERIC(10, 4) NOT NULL,
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    execution_date  DATE NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alert_execution ON alert_variations(execution_date);

-- 6. Pipeline execution log
CREATE TABLE IF NOT EXISTS execution_log (
    id              SERIAL PRIMARY KEY,
    execution_date  DATE NOT NULL,
    dag_run_id      VARCHAR(255) NOT NULL,
    status          VARCHAR(20) NOT NULL,
    lines_received  INT DEFAULT 0,
    lines_valid     INT DEFAULT 0,
    lines_rejected  INT DEFAULT 0,
    lines_inserted  INT DEFAULT 0,
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    error_message   TEXT,
    CONSTRAINT uq_execution_log UNIQUE (dag_run_id)
);

CREATE INDEX IF NOT EXISTS idx_execution_log_date ON execution_log(execution_date);

-- KPI 1: Daily rate trend per pair (7-day moving average)
CREATE OR REPLACE VIEW v_kpi_daily_trend AS
SELECT
    base_currency,
    target_currency,
    rate_date,
    rate AS current_rate,
    ROUND(AVG(rate) OVER (
        PARTITION BY base_currency, target_currency
        ORDER BY rate_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 6) AS moving_avg_7d,
    ROUND(
        (rate - LAG(rate) OVER (PARTITION BY base_currency, target_currency ORDER BY rate_date))
        / NULLIF(LAG(rate) OVER (PARTITION BY base_currency, target_currency ORDER BY rate_date), 0) * 100,
        4
    ) AS daily_variation_pct
FROM exchange_rates
ORDER BY base_currency, target_currency, rate_date DESC;

-- KPI 2: Most volatile pairs over the last 30 days
CREATE OR REPLACE VIEW v_kpi_volatility_30d AS
SELECT
    base_currency,
    target_currency,
    COUNT(*) AS num_observations,
    MIN(rate) AS min_rate,
    MAX(rate) AS max_rate,
    ROUND(AVG(rate), 6) AS avg_rate,
    ROUND(STDDEV(rate), 6) AS stddev_rate,
    ROUND(
        (MAX(rate) - MIN(rate)) / NULLIF(AVG(rate), 0) * 100,
        4
    ) AS volatility_pct,
    MAX(rate_date) AS last_updated
FROM exchange_rates
WHERE rate_date >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY base_currency, target_currency
ORDER BY volatility_pct DESC;

-- KPI 3: Latest variation alerts
CREATE OR REPLACE VIEW v_kpi_recent_alerts AS
SELECT
    base_currency,
    target_currency,
    previous_rate,
    current_rate,
    variation_pct,
    alert_threshold,
    detected_at,
    execution_date
FROM alert_variations
ORDER BY detected_at DESC
LIMIT 50;

-- KPI 4: Recent execution summary
CREATE OR REPLACE VIEW v_kpi_execution_summary AS
SELECT
    execution_date,
    status,
    lines_received,
    lines_valid,
    lines_rejected,
    lines_inserted,
    started_at,
    finished_at,
    ROUND(EXTRACT(EPOCH FROM (finished_at - started_at))::numeric, 2) AS duration_seconds
FROM execution_log
ORDER BY execution_date DESC
LIMIT 30;

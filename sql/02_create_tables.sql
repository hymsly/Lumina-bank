CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.lumina_curated.fact_transactions`
(
 transaction_id STRING NOT NULL,
 customer_id STRING,
 event_ts TIMESTAMP NOT NULL,
 amount FLOAT64,
 transaction_type STRING,
 channel STRING,
 district STRING,
 lat FLOAT64,
 lon FLOAT64,
 origin_balance FLOAT64,
 destination_balance FLOAT64,
 device_id STRING,
 fraud_rule_flag BOOL,
 fraud_rule_reason STRING,
 is_fraud_label INT64,
 ingestion_ts TIMESTAMP
)
PARTITION BY DATE(event_ts)
CLUSTER BY customer_id, channel, district;

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.lumina_curated.fraud_features`
(
 transaction_id STRING,
 customer_id STRING,
 event_date DATE,
 amount FLOAT64,
 transaction_type STRING,
 channel STRING,
 district STRING,
 is_night INT64,
 high_amount_flag INT64,
 recent_tx_count INT64,
 avg_amount_customer FLOAT64,
 fraud_rule_flag INT64,
 label INT64
)
PARTITION BY event_date
CLUSTER BY customer_id, channel, district;

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.lumina_marts.kpi_daily`
(
 kpi_date DATE,
 total_transactions INT64,
 total_amount FLOAT64,
 fraud_rule_count INT64,
 avg_amount FLOAT64,
 digital_conversion_rate FLOAT64,
 estimated_cost_per_tx FLOAT64
)
PARTITION BY kpi_date;

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.lumina_marts.fraud_predictions`
(
 transaction_id STRING,
 customer_id STRING,
 event_ts TIMESTAMP,
 amount FLOAT64,
 channel STRING,
 district STRING,
 fraud_probability FLOAT64,
 predicted_label INT64,
 scored_at TIMESTAMP
)
PARTITION BY DATE(scored_at)
CLUSTER BY customer_id, channel, district;

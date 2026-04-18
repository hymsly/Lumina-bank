CREATE OR REPLACE MODEL `${PROJECT_ID}.lumina_ml.fraud_model`
OPTIONS (
 MODEL_TYPE = 'LOGISTIC_REG',
 INPUT_LABEL_COLS = ['label']
) AS
SELECT
 amount,
 IFNULL(is_night, 0) AS is_night,
 IFNULL(high_amount_flag, 0) AS high_amount_flag,
 IFNULL(recent_tx_count, 0) AS recent_tx_count,
 IFNULL(avg_amount_customer, 0) AS avg_amount_customer,
 IFNULL(fraud_rule_flag, 0) AS fraud_rule_flag,
 transaction_type,
 channel,
 district,
 label
FROM `${PROJECT_ID}.lumina_curated.fraud_features`
WHERE label IS NOT NULL;

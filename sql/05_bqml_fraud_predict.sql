CREATE OR REPLACE TABLE `${PROJECT_ID}.lumina_marts.fraud_predictions`
PARTITION BY DATE(scored_at)
CLUSTER BY customer_id, channel, district AS
SELECT
 f.transaction_id,
 f.customer_id,
 t.event_ts,
 f.amount,
 f.channel,
 f.district,
 predicted_label_probs[OFFSET(1)].prob AS fraud_probability,
 predicted_label AS predicted_label,
 CURRENT_TIMESTAMP() AS scored_at
FROM ML.PREDICT(
 MODEL `${PROJECT_ID}.lumina_ml.fraud_model`,
 (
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
     transaction_id,
     customer_id
   FROM `${PROJECT_ID}.lumina_curated.fraud_features`
 )
) p
JOIN `${PROJECT_ID}.lumina_curated.fraud_features` f
 ON p.transaction_id = f.transaction_id
JOIN `${PROJECT_ID}.lumina_curated.fact_transactions` t
 ON f.transaction_id = t.transaction_id;

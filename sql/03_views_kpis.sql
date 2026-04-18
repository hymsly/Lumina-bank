CREATE OR REPLACE VIEW `${PROJECT_ID}.lumina_marts.vw_kpi_daily` AS
SELECT
 DATE(event_ts) AS kpi_date,
 COUNT(*) AS total_transactions,
 SUM(amount) AS total_amount,
 COUNTIF(fraud_rule_flag) AS fraud_rule_count,
 AVG(amount) AS avg_amount,
 SAFE_DIVIDE(COUNTIF(channel IN ('mobile_app','web')), COUNT(*)) AS digital_conversion_rate,
 ROUND(0.02 + COUNT(*) * 0.00001, 4) AS estimated_cost_per_tx
FROM `${PROJECT_ID}.lumina_curated.fact_transactions`
GROUP BY 1
ORDER BY 1 DESC;

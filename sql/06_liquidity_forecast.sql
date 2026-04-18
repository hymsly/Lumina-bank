CREATE OR REPLACE TABLE `${PROJECT_ID}.lumina_marts.liquidity_forecast` AS
WITH base AS (
 SELECT
   DATE(event_ts) AS event_date,
   district,
   COUNT(*) AS tx_count,
   SUM(amount) AS total_amount,
   AVG(amount) AS avg_amount
 FROM `${PROJECT_ID}.lumina_curated.fact_transactions`
 GROUP BY 1,2
),
rolling AS (
 SELECT
   event_date,
   district,
   tx_count,
   total_amount,
   avg_amount,
   AVG(total_amount) OVER (
     PARTITION BY district
     ORDER BY event_date
     ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
   ) AS rolling_7d_amount
 FROM base
)
SELECT
 DATE_ADD(event_date, INTERVAL 1 DAY) AS forecast_date,
 district,
 ROUND(rolling_7d_amount * 1.05, 2) AS predicted_cash_needed,
 ROUND(tx_count * 1.03, 0) AS predicted_tx_count,
 CASE
   WHEN rolling_7d_amount > 1000000 THEN 'HIGH'
   WHEN rolling_7d_amount > 300000 THEN 'MEDIUM'
   ELSE 'LOW'
 END AS risk_level
FROM rolling;

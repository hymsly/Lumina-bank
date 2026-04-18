from flask import Flask, request, jsonify
from google.cloud import bigquery
import os

app = Flask(__name__)
client = bigquery.Client()

PROJECT_ID = os.environ.get("PROJECT_ID", "luminabank-bigdata-493603")
DATASET_MARTS = os.environ.get("DATASET_MARTS", "lumina_marts")

@app.route("/health")
def health():
   return {"status": "ok"}

@app.route("/kpis/today")
def kpis_today():
   query = f"""
   SELECT *
   FROM `{PROJECT_ID}.{DATASET_MARTS}.vw_kpi_daily`
   ORDER BY kpi_date DESC
   LIMIT 1
   """
   rows = list(client.query(query).result())
   return jsonify([dict(r.items()) for r in rows])

@app.route("/fraud/top")
def fraud_top():
   query = f"""
   SELECT transaction_id, customer_id, amount, channel, district, fraud_probability, predicted_label
   FROM `{PROJECT_ID}.{DATASET_MARTS}.fraud_predictions`
   ORDER BY fraud_probability DESC
   LIMIT 10
   """
   rows = list(client.query(query).result())
   return jsonify([dict(r.items()) for r in rows])

if __name__ == "__main__":
   app.run(host="0.0.0.0", port=8080)

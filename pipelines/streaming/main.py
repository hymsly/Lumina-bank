import argparse
import json
from datetime import datetime
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery

class ParseMessage(beam.DoFn):
  def process(self, element):
    record = json.loads(element.decode("utf-8"))
    record["ingestion_ts"] = datetime.utcnow().isoformat() + "Z"
    yield record

class ValidateAndEnrich(beam.DoFn):
  def process(self, record):
    amount = float(record.get("amount", 0) or 0)
    tx_type = record.get("transaction_type", "UNKNOWN")
    origin_balance = float(record.get("origin_balance", 0) or 0)
    district = record.get("district", "UNKNOWN")

    fraud_flag = False
    fraud_reason = None

    if amount > 200000:
        fraud_flag = True
        fraud_reason = "HIGH_AMOUNT"
    elif tx_type == "TRANSFER" and amount > 50000 and origin_balance < amount:
        fraud_flag = True
        fraud_reason = "LOW_BALANCE_TRANSFER"
    elif district == "Distrito_Financiero_8" and amount > 80000:
        fraud_flag = True
        fraud_reason = "HIGH_RISK_DISTRICT"

    record["fraud_rule_flag"] = fraud_flag
    record["fraud_rule_reason"] = fraud_reason
    yield record

def run():
  parser = argparse.ArgumentParser()
  parser.add_argument("--input_subscription", required=True)
  parser.add_argument("--output_table", required=True)
  known_args, pipeline_args = parser.parse_known_args()

  options = PipelineOptions(pipeline_args, save_main_session=True, streaming=True)
  options.view_as(SetupOptions).save_main_session = True

  schema = {
    "fields": [
      {"name":"transaction_id","type":"STRING","mode":"REQUIRED"},
      {"name":"customer_id","type":"STRING","mode":"NULLABLE"},
      {"name":"event_ts","type":"TIMESTAMP","mode":"REQUIRED"},
      {"name":"amount","type":"FLOAT","mode":"NULLABLE"},
      {"name":"transaction_type","type":"STRING","mode":"NULLABLE"},
      {"name":"channel","type":"STRING","mode":"NULLABLE"},
      {"name":"district","type":"STRING","mode":"NULLABLE"},
      {"name":"lat","type":"FLOAT","mode":"NULLABLE"},
      {"name":"lon","type":"FLOAT","mode":"NULLABLE"},
      {"name":"origin_balance","type":"FLOAT","mode":"NULLABLE"},
      {"name":"destination_balance","type":"FLOAT","mode":"NULLABLE"},
      {"name":"device_id","type":"STRING","mode":"NULLABLE"},
      {"name":"fraud_rule_flag","type":"BOOLEAN","mode":"NULLABLE"},
      {"name":"fraud_rule_reason","type":"STRING","mode":"NULLABLE"},
      {"name":"is_fraud_label","type":"INTEGER","mode":"NULLABLE"},
      {"name":"ingestion_ts","type":"TIMESTAMP","mode":"NULLABLE"}
    ]
   }

  with beam.Pipeline(options=options) as p:
    (
      p
      | "ReadFromPubSub" >> beam.io.ReadFromPubSub(subscription=known_args.input_subscription)
      | "ParseMessage" >> beam.ParDo(ParseMessage())
      | "ValidateAndEnrich" >> beam.ParDo(ValidateAndEnrich())
      | "WriteToBigQuery" >> WriteToBigQuery(
        table=known_args.output_table,
        schema=schema,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
      )
    )

if __name__ == "__main__":
   run()

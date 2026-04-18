import csv
import json
import os
import random
import time
from datetime import datetime, timedelta
from google.cloud import pubsub_v1

PROJECT_ID = os.environ["PROJECT_ID"]
TOPIC_TX = os.environ["TOPIC_TX"]
CSV_FILE = "data/raw/paysim.csv"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_TX)

districts = [
   "Distrito_Financiero_1", "Distrito_Financiero_2", "Distrito_Financiero_3",
   "Distrito_Financiero_4", "Distrito_Financiero_5", "Distrito_Financiero_6",
   "Distrito_Financiero_7", "Distrito_Financiero_8"
]
channels = ["mobile_app", "atm", "remote_advisor", "corresponsal", "web"]
devices = ["android", "ios", "web", "atm-terminal"]

base_time = datetime.utcnow()

def build_message(row, idx):
   event_ts = base_time + timedelta(seconds=idx)
   amount = float(row.get("amount", 0) or 0)
   tx_type = row.get("type", "TRANSFER")
   origin_old = float(row.get("oldbalanceOrg", 0) or 0)
   dest_new = float(row.get("newbalanceDest", 0) or 0)
   name_orig = row.get("nameOrig", f"CUST_{idx}")
   is_fraud = int(row.get("isFraud", 0) or 0)

   payload = {
      "transaction_id": f"TX_{idx}",
      "customer_id": name_orig,
      "event_ts": event_ts.isoformat() + "Z",
      "amount": amount,
      "transaction_type": tx_type,
      "channel": random.choice(channels),
      "district": random.choice(districts),
      "lat": round(-12.0 + random.random(), 6),
      "lon": round(-77.0 + random.random(), 6),
      "origin_balance": origin_old,
      "destination_balance": dest_new,
      "device_id": random.choice(devices),
      "is_fraud_label": is_fraud
   }
   return payload

def main():
   with open(CSV_FILE, newline="", encoding="utf-8") as f:
      reader = csv.DictReader(f)
      for idx, row in enumerate(reader, start=1):
         msg = build_message(row, idx)
         data = json.dumps(msg).encode("utf-8")
         future = publisher.publish(topic_path, data=data)
         print(f"Published {msg['transaction_id']} -> {future.result()}")
         time.sleep(0.5)

if __name__ == "__main__":
   main()

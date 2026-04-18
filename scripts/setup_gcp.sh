#!/bin/bash
set -e
source .env

gcloud config set project $PROJECT_ID

gcloud services enable \
 pubsub.googleapis.com \
 dataflow.googleapis.com \
 bigquery.googleapis.com \
 storage.googleapis.com \
 dataproc.googleapis.com \
 aiplatform.googleapis.com \
 dataplex.googleapis.com \
 dlp.googleapis.com \
 cloudkms.googleapis.com \
 run.googleapis.com \
 artifactregistry.googleapis.com \
 logging.googleapis.com \
 monitoring.googleapis.com

gcloud storage buckets create gs://$BUCKET_RAW --location=$REGION --uniform-bucket-level-access || true
gcloud storage buckets create gs://$BUCKET_CURATED --location=$REGION --uniform-bucket-level-access || true
gcloud storage buckets create gs://$BUCKET_TEMP --location=$REGION --uniform-bucket-level-access || true

bq --location=$BQ_LOCATION mk --dataset ${PROJECT_ID}:${DATASET_RAW} || true
bq --location=$BQ_LOCATION mk --dataset ${PROJECT_ID}:${DATASET_CURATED} || true
bq --location=$BQ_LOCATION mk --dataset ${PROJECT_ID}:${DATASET_MARTS} || true
bq --location=$BQ_LOCATION mk --dataset ${PROJECT_ID}:${DATASET_ML} || true

gcloud pubsub topics create $TOPIC_TX || true
gcloud pubsub subscriptions create $SUB_TX --topic=$TOPIC_TX || true

envsubst < sql/02_create_tables.sql | bq query --use_legacy_sql=false
envsubst < sql/03_views_kpis.sql | bq query --use_legacy_sql=false

echo "Setup base completado."

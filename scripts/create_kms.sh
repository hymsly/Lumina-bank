#!/bin/bash
set -e

gcloud kms keyrings create $KMS_KEYRING \
 --location=$REGION

gcloud kms keys create $KMS_KEY \
 --location=$REGION \
 --keyring=$KMS_KEYRING \
 --purpose=encryption

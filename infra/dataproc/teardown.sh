#!/usr/bin/env bash
# Deletes the cluster and bucket after the course. Usage: bash teardown.sh
set -euo pipefail
PROJECT_ID="bda-ensea-2026"
REGION="europe-west1"
gcloud config set project "$PROJECT_ID"
gcloud dataproc clusters delete bda-cluster --region="$REGION" --quiet
gcloud storage rm -r "gs://${PROJECT_ID}-bda"

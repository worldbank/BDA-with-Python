#!/usr/bin/env bash
# Sets up a shared Dataproc cluster for the Day 3 Hadoop labs.
# Usage: edit the settings below, then run: bash setup.sh
set -euo pipefail

# ====
# Settings
# ====
PROJECT_ID="bda-ensea-2026"          # your Google Cloud project
REGION="europe-west1"
ZONE="${REGION}-b"
CLUSTER="bda-cluster"
BUCKET="gs://${PROJECT_ID}-bda"
IMAGE="2.2-debian12"                 # check for a newer image: gcloud dataproc clusters create --help
PARTICIPANTS="participants.txt"      # one Google account email per participant, one per line
CDR_DIR="../../data/raw/simulated_cdrs"

# ====
# Project and APIs
# ====
gcloud config set project "$PROJECT_ID"
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com

# ====
# Bucket with data and lab scripts
# ====
gcloud storage buckets create "$BUCKET" --location="$REGION" || true
gcloud storage cp -r "$CDR_DIR" "$BUCKET/data/"
gcloud storage cp mapper.py reducer.py "$BUCKET/scripts/"

# ====
# Cluster (1 master + 4 workers, 24 vCPU in total, for up to 20 participants)
# ====
# Deletes itself after 2 hours idle or 12 hours in total.
gcloud dataproc clusters create "$CLUSTER" \
  --region="$REGION" --zone="$ZONE" --image-version="$IMAGE" \
  --master-machine-type=n2-highmem-8 --worker-machine-type=n2-standard-4 \
  --num-workers=4 --master-boot-disk-size=100 --worker-boot-disk-size=100 \
  --optional-components=JUPYTER --enable-component-gateway \
  --max-idle=2h --max-age=12h

# ====
# HDFS folders, one per participant: /user/<name>, from the part of the email before @
# ====
DIRS=$(grep -v '^\s*$' "$PARTICIPANTS" | cut -d@ -f1 | tr 'A-Z.-' 'a-z__' | tr -cd 'a-z0-9_\n' | sed 's|^|/user/|' | tr '\n' ' ')
gcloud compute ssh "${CLUSTER}-m" --zone="$ZONE" --command \
  "hdfs dfs -mkdir -p $DIRS && hdfs dfs -chmod -R 777 /user"

# ====
# Participant access: use the cluster and its web UIs, but not create clusters
# ====
gcloud iam roles create bdaParticipant --project="$PROJECT_ID" \
  --title="BDA participant" \
  --permissions=dataproc.clusters.get,dataproc.clusters.list,dataproc.clusters.use,resourcemanager.projects.get \
  || true
while read -r email; do
  [ -z "$email" ] && continue
  gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="user:${email}" --role="projects/${PROJECT_ID}/roles/bdaParticipant" --condition=None >/dev/null
  echo "Added ${email}"
done < "$PARTICIPANTS"

echo "Done. Web UIs: Console > Dataproc > ${CLUSTER} > Web interfaces"

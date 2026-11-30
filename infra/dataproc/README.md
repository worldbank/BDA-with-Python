# Dataproc cluster for the Day 3 Hadoop labs

One shared Google Cloud Dataproc cluster that participants use in pairs for HDFS, MapReduce, Hive and PySpark.

## Before running

1. Install the [gcloud CLI](https://cloud.google.com/sdk/docs/install) and run `gcloud auth login`.
2. Create a Google Cloud project with billing enabled, and set `PROJECT_ID` in `setup.sh` and `teardown.sh`.
3. Put one Google account email per participant, one per line, in `participants.txt`. Don't commit this file. Each participant's HDFS folder is `/user/<name>`, where `<name>` is the part of the email before `@`, lowercased, with dots and hyphens replaced by underscores.
4. Check the N2 CPU quota for the region (24 vCPU needed): Console > IAM & Admin > Quotas.

## Run

```bash
bash setup.sh      # about 5 minutes
bash teardown.sh   # after the course
```

The cluster deletes itself after 2 hours idle or 12 hours in total, so re-run the cluster step on the day if needed.

## Test the MapReduce job

Find the tower column in the CSV header: its name and its position (counting from 0), then from the master node or a JupyterLab terminal:

```bash
gcloud storage cp gs://<PROJECT_ID>-bda/scripts/*.py .
hdfs dfs -put synthetic-cdrs /user/<name>/cdrs
mapred streaming -files mapper.py,reducer.py -cmdenv TOWER_COL=<index> -cmdenv TOWER_NAME=<column name> \
  -mapper "python3 mapper.py" -reducer "python3 reducer.py" \
  -input /user/<name>/cdrs -output /user/<name>/calls_per_tower
hdfs dfs -cat /user/<name>/calls_per_tower/part-* | head
```

## Cost

About $1.50–2 per hour while the cluster runs (1 n2-highmem-8 master and 4 n2-standard-4 workers, plus the Dataproc fee). Set a budget alert at $50: Console > Billing > Budgets & alerts.

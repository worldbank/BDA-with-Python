#!/usr/bin/env python3
# Hadoop Streaming mapper: emits (tower, 1) for every call record.
# TOWER_COL: zero-based index of the tower column in the CSV.
# TOWER_NAME: that column's header name, so header lines are skipped.
import os
import sys

col = int(os.environ.get("TOWER_COL", "0"))
name = os.environ.get("TOWER_NAME", "")
for line in sys.stdin:
    fields = line.rstrip("\n").split(",")
    if len(fields) <= col or not fields[col] or fields[col] == name:
        continue  # skip header lines and broken records
    print(f"{fields[col]}\t1")

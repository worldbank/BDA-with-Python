#!/usr/bin/env python3
# Hadoop Streaming reducer: sums the counts for each tower.
# Input arrives sorted by key, so each tower's lines come together.
import sys

current, total = None, 0
for line in sys.stdin:
    tower, count = line.rstrip("\n").split("\t")
    if tower != current:
        if current is not None:
            print(f"{current}\t{total}")
        current, total = tower, 0
    total += int(count)
if current is not None:
    print(f"{current}\t{total}")

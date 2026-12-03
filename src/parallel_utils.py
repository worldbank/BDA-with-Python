"""
Functions used by the notebook
notebooks/02-functional-programming/intro-to-parallelism-in-python.ipynb.

Worker processes started by multiprocessing cannot see functions defined in
notebook cells, so the functions they run live in this file. The notebook
imports them, and each worker imports this file when it starts.
"""
from datetime import datetime
import time

import pandas as pd


# ============================================================
# SIMPLE TASKS
# ============================================================
def square(num):
    return num ** 2

def is_prime(num):
    """Check whether num is a prime number by trying every divisor up to its square root."""
    if num < 2:
        return False
    for divisor in range(2, int(num ** 0.5) + 1):
        if num % divisor == 0:
            return False
    return True

def wait_task(seconds):
    """Wait without using the CPU, like waiting for a download or a disk."""
    time.sleep(seconds)
    return seconds


def compute_task(n):
    """Keep the CPU busy with arithmetic."""
    total = 0
    for i in range(n):
        total += i * i
    return total


# ============================================================
# ACTIVITY LOG
# ============================================================
def time_of_day(activity_time):
    """
    Turn one ACTIVITY_TIME value into a time of day.

    Example: "13-APR-15 10.33.42.190000000 PM" gives "Evening".
    """
    # Keep "13-APR-15 10.33.42" and " PM": Python cannot read the 9 decimal places
    moment = datetime.strptime(activity_time[:18] + activity_time[-3:], "%d-%b-%y %I.%M.%S %p")
    if moment.hour < 6:
        return "Night"
    elif moment.hour < 12:
        return "Morning"
    elif moment.hour < 18:
        return "Afternoon"
    else:
        return "Evening"


def add_time_of_day(df):
    """Add a time_of_day column to a DataFrame of the activity log (or a piece of it)."""
    df = df.copy()
    df["time_of_day"] = df["ACTIVITY_TIME"].apply(time_of_day)
    return df


def count_by_status(df):
    """Count rows by STATUS: a fast pandas operation."""
    return df.groupby("STATUS").size()


# ============================================================
# HOUSEHOLD DATA (EXERCISE)
# ============================================================
def person_category(row):
    """
    Classify one person (one row) by age group and whether they read and write French.

    Example: a person aged 34 with lan_read_write_fr == 1 gives "15-64, reads French".
    """
    age = row["P08"]
    if pd.isna(age):
        return "Age unknown"
    if age < 15:
        age_group = "0-14"
    elif age < 65:
        age_group = "15-64"
    else:
        age_group = "65+"

    if row["lan_read_write_fr"] == 1:
        return age_group + ", reads French"
    else:
        return age_group + ", does not read French"


def add_person_category(df):
    """Add a category column to a DataFrame of household data (or a piece of it)."""
    df = df.copy()
    df["category"] = df.apply(person_category, axis=1)
    return df


def count_by_date_status(file_path):
    """Count activities by date and STATUS in one CSV file of the activity log."""
    df = pd.read_csv(file_path, usecols=["ACTIVITY_TIME", "STATUS"])
    df["date"] = pd.to_datetime(df["ACTIVITY_TIME"].str[:9], format="%d-%b-%y")
    return df.groupby(["date", "STATUS"]).size().reset_index(name="n_activities")

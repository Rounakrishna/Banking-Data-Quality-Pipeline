"""
Generates synthetic banking transaction data + reference master data,
with DELIBERATE data quality issues seeded in, so the pipeline has real
violations to catch:

  - null critical fields (cust_id / acct_no / txn_id / txn_date)
  - duplicate transactions (same business key repeated)
  - negative amounts on DEBIT/CREDIT rows
  - future-dated transactions
  - transactions against a CLOSED account
  - orphan transactions (acct_no not present in account_master)
  - mixed date formats (to test standardization)
  - raw PII (PAN, mobile, email) — masked downstream, not here

Uses only the standard library — no external dependencies needed just to
generate sample data.
"""

import csv
import os
import random
from datetime import datetime, timedelta

random.seed(42)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
REF_DIR = os.path.join(BASE_DIR, "data", "reference")
os.makedirs(RAW_DIR, exist_ok=True)
os.makedirs(REF_DIR, exist_ok=True)

N_CUSTOMERS = 40
N_ACCOUNTS = 50
N_TRANSACTIONS = 500

FIRST_NAMES = ["Rahul", "Priya", "Amit", "Sneha", "Vikram", "Anjali", "Rohan",
               "Neha", "Karan", "Divya", "Arjun", "Pooja", "Sanjay", "Kavya"]
LAST_NAMES = ["Sharma", "Verma", "Iyer", "Reddy", "Gupta", "Nair", "Singh",
              "Mehta", "Rao", "Bose"]

DATE_FORMATS = ["%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y"]  # mixed on purpose


def random_pan():
    letters = "".join(random.choices("ABCDEFGHIJKLMNOPQRSTUVWXYZ", k=5))
    digits = "".join(random.choices("0123456789", k=4))
    check = random.choice("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
    return f"{letters}{digits}{check}"


def random_mobile():
    return "9" + "".join(random.choices("0123456789", k=9))


# ---------------------------------------------------------------------------
# Customer master
# ---------------------------------------------------------------------------
customers = []
for i in range(1, N_CUSTOMERS + 1):
    cust_id = f"CUST{i:05d}"
    name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
    customers.append({
        "cust_id": cust_id,
        "cust_name": name,
        "pan_no": random_pan(),
        "mobile_no": random_mobile(),
        "email": f"{name.lower().replace(' ', '.')}@example.com",
    })

with open(os.path.join(REF_DIR, "customer_master.csv"), "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(customers[0].keys()))
    writer.writeheader()
    writer.writerows(customers)

# ---------------------------------------------------------------------------
# Account master (some accounts CLOSED/FROZEN on purpose)
# ---------------------------------------------------------------------------
accounts = []
statuses = ["ACTIVE"] * 8 + ["CLOSED", "FROZEN"]  # mostly active, some blocked
for i in range(1, N_ACCOUNTS + 1):
    acct_no = f"ACC{i:06d}"
    cust = random.choice(customers)
    accounts.append({
        "acct_no": acct_no,
        "cust_id": cust["cust_id"],
        "acct_status": random.choice(statuses),
    })

with open(os.path.join(REF_DIR, "account_master.csv"), "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(accounts[0].keys()))
    writer.writeheader()
    writer.writerows(accounts)

# ---------------------------------------------------------------------------
# Transactions (with seeded issues)
# ---------------------------------------------------------------------------
valid_acct_nos = [a["acct_no"] for a in accounts]
today = datetime(2026, 8, 26)

rows = []
for i in range(1, N_TRANSACTIONS + 1):
    acct = random.choice(accounts)
    cust_id = acct["cust_id"]
    acct_no = acct["acct_no"]
    txn_id = f"TXN{i:07d}"
    txn_type = random.choice(["DEBIT", "CREDIT"])
    amt = round(random.uniform(100, 50000), 2)
    txn_date = today - timedelta(days=random.randint(0, 90))
    date_str = txn_date.strftime(random.choice(DATE_FORMATS))

    row = {
        "cust_id": cust_id,
        "acct_no": acct_no,
        "txn_id": txn_id,
        "txn_type": txn_type,
        "txn_amt": amt,
        "txn_date": date_str,
    }
    rows.append(row)

# --- seed issues into a subset of rows -------------------------------------

# 1. Null critical fields (~3%)
for row in random.sample(rows, 15):
    field = random.choice(["cust_id", "acct_no", "txn_id"])
    row[field] = ""

# 2. Duplicate transactions (~2%) — exact business-key repeats
dupes = random.sample(rows, 10)
rows.extend([dict(r) for r in dupes])

# 3. Negative amounts on DEBIT/CREDIT (~2%)
for row in random.sample(rows, 10):
    row["txn_amt"] = -abs(row["txn_amt"])

# 4. Future-dated transactions (~2%)
for row in random.sample(rows, 10):
    future = today + timedelta(days=random.randint(1, 30))
    row["txn_date"] = future.strftime("%Y-%m-%d")

# 5. Orphan transactions — acct_no not in account_master (~2%)
for row in random.sample(rows, 10):
    row["acct_no"] = f"ACC9{random.randint(10000, 99999)}"  # doesn't exist

random.shuffle(rows)

with open(os.path.join(RAW_DIR, "transactions.csv"), "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["cust_id", "acct_no", "txn_id",
                                            "txn_type", "txn_amt", "txn_date"])
    writer.writeheader()
    writer.writerows(rows)

print(f"Generated {len(customers)} customers -> {REF_DIR}/customer_master.csv")
print(f"Generated {len(accounts)} accounts   -> {REF_DIR}/account_master.csv")
print(f"Generated {len(rows)} transactions   -> {RAW_DIR}/transactions.csv")
print("Seeded issues: nulls, duplicates, negative amounts, future dates, orphan accounts, mixed date formats")

"""Build AML platform source data from the REAL OFAC sanctions list.

  1. Parses the OFAC SDN CSV into a clean watchlist (name, type, program).
  2. Generates transactions, planting suspicious patterns INCLUDING payments to
     REAL sanctioned counterparties sampled from the OFAC list.

Outputs: transactions.jsonl, ofac_watchlist.jsonl, high_risk_countries.jsonl

Usage: python build_data.py --customers 8000 --days 5
"""
import argparse
import csv
import json
import random
import uuid
from datetime import datetime, timedelta, timezone

CHANNELS = ["cash", "wire", "e-transfer", "card", "transfer"]
COUNTRIES = ["CA", "US", "GB", "IN", "DE", "AE", "SG"]
HIGH_RISK = ["IR", "KP", "SY", "RU", "CU"]
NORMAL_NAMES = ["Acme Corp", "Maple Foods", "Northwind Ltd", "Jane Smith", "Bay Retail", "Tim Stores"]


def load_ofac(path):
    """Parse OFAC SDN csv (no header): col0=id, col1=name, col2=type, col3=program."""
    seen, entries = set(), []
    with open(path, newline="", encoding="latin-1") as f:
        for row in csv.reader(f):
            if len(row) < 4:
                continue
            name = row[1].strip().strip('"')
            stype = row[2].strip()
            prog = row[3].strip().strip('"')
            if not name or name == "-0-" or name in seen:
                continue
            seen.add(name)
            entries.append({
                "name": name,
                "sdn_type": (stype if stype and stype != "-0-" else "entity"),
                "program": (prog if prog and prog != "-0-" else None),
            })
    return entries


def base_txn(cust, ts, **over):
    rec = {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": cust,
        "txn_timestamp": ts.isoformat(),
        "amount": round(random.uniform(20, 4000), 2),
        "currency": "CAD",
        "channel": random.choice(CHANNELS),
        "direction": random.choice(["credit", "debit"]),
        "counterparty_name": random.choice(NORMAL_NAMES),
        "counterparty_country": random.choice(COUNTRIES),
        "customer_country": "CA",
    }
    rec.update(over)
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--customers", type=int, default=8000)
    ap.add_argument("--days", type=int, default=5)
    ap.add_argument("--ofac", default="sdn.csv")
    ap.add_argument("--out_dir", default=".")
    args = ap.parse_args()

    ofac = load_ofac(args.ofac)
    sanctioned_names = [e["name"] for e in ofac]
    print(f"Loaded {len(ofac)} real OFAC entries")

    now = datetime.now(timezone.utc)
    customers = [f"cust_{i:05d}" for i in range(1, args.customers + 1)]
    txns = []

    for _ in range(args.customers * 6):                       # normal background
        cust = random.choice(customers)
        ts = now - timedelta(days=random.randint(0, args.days - 1), seconds=random.randint(0, 86399))
        txns.append(base_txn(cust, ts))

    for cust in random.sample(customers, 12):                 # LCTR
        ts = now - timedelta(days=random.randint(0, args.days - 1))
        txns.append(base_txn(cust, ts, channel="cash", amount=round(random.uniform(10000, 25000), 2)))

    for cust in random.sample(customers, 10):                 # structuring
        day = now - timedelta(days=random.randint(0, args.days - 1))
        for _ in range(random.randint(4, 5)):
            ts = day - timedelta(seconds=random.randint(0, 86399))
            txns.append(base_txn(cust, ts, channel="cash", amount=round(random.uniform(8000, 9900), 2)))

    for cust in random.sample(customers, 15):                 # REAL sanctions hits
        ts = now - timedelta(days=random.randint(0, args.days - 1))
        txns.append(base_txn(cust, ts, channel="wire",
                             counterparty_name=random.choice(sanctioned_names),
                             amount=round(random.uniform(2000, 40000), 2)))

    for cust in random.sample(customers, 12):                 # high-risk geo
        ts = now - timedelta(days=random.randint(0, args.days - 1))
        txns.append(base_txn(cust, ts, channel="wire",
                             counterparty_country=random.choice(HIGH_RISK),
                             amount=round(random.uniform(3000, 15000), 2)))

    random.shuffle(txns)

    def dump(name, rows):
        with open(f"{args.out_dir}/{name}", "w") as f:
            for r in rows:
                f.write(json.dumps(r) + "\n")
        print(f"Wrote {len(rows):>6} -> {name}")

    dump("transactions.jsonl", txns)
    dump("ofac_watchlist.jsonl", ofac)
    dump("high_risk_countries.jsonl", [{"country_code": c} for c in HIGH_RISK])


if __name__ == "__main__":
    main()

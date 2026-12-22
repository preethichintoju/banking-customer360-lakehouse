"""Generate a synthetic banking dataset spread across three source systems.

Each person exists in the core banking system and, with some probability, in the
cards and loans systems too. Every system formats names, dates and phone numbers
differently, which is what the silver layer has to clean up before customers can
be matched. Nothing here is real customer data.

Batch 2 replays the same customers with address changes for a subset of them,
so the SCD Type 2 logic has something to track.
"""

from __future__ import annotations

import argparse
import csv
import random
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

FIRST_NAMES = [
    "Aarav", "Aditi", "Anil", "Anjali", "Arjun", "Deepa", "Divya", "Ganesh", "Harsha",
    "Kavya", "Kiran", "Lakshmi", "Mahesh", "Meera", "Naveen", "Neha", "Pooja", "Prakash",
    "Priya", "Rahul", "Ramesh", "Ravi", "Sai", "Sandeep", "Shreya", "Sneha", "Srinivas",
    "Suresh", "Swathi", "Teja", "Varun", "Vijay",
]
LAST_NAMES = [
    "Reddy", "Rao", "Sharma", "Kumar", "Naidu", "Iyer", "Patel", "Gupta", "Verma",
    "Chowdary", "Menon", "Pillai", "Joshi", "Nair", "Varma", "Goud",
]
STREETS = ["MG Road", "Station Road", "Temple Street", "Lake View Road", "Park Avenue", "Main Road"]
AREAS = ["Ameerpet", "Kukatpally", "Madhapur", "Banjara Hills", "Indiranagar", "Whitefield",
         "Andheri", "Powai", "Adyar", "T Nagar", "Koregaon Park", "Salt Lake"]
CITIES = ["Hyderabad", "Bengaluru", "Mumbai", "Chennai", "Pune", "Kolkata"]
EMAIL_DOMAINS = ["gmail.com", "yahoo.co.in", "outlook.com", "rediffmail.com"]

BATCH_1_TS = datetime(2026, 11, 30, 22, 0, 0)
BATCH_2_TS = datetime(2026, 12, 15, 22, 0, 0)


@dataclass(frozen=True)
class Person:
    first: str
    last: str
    dob: date
    mobile: str
    email: str
    address: str
    city: str


def _make_person(rng: random.Random, idx: int) -> Person:
    first = rng.choice(FIRST_NAMES)
    last = rng.choice(LAST_NAMES)
    dob = date(1960, 1, 1) + timedelta(days=rng.randint(0, 365 * 42))
    mobile = str(rng.choice([6, 7, 8, 9])) + "".join(str(rng.randint(0, 9)) for _ in range(9))
    email = f"{first.lower()}.{last.lower()}{idx}@{rng.choice(EMAIL_DOMAINS)}"
    area = rng.choice(AREAS)
    address = f"{rng.randint(1, 999)}, {rng.choice(STREETS)}, {area}"
    return Person(first, last, dob, mobile, email, address, rng.choice(CITIES))


def _moved(rng: random.Random, p: Person) -> Person:
    address = f"{rng.randint(1, 999)}, {rng.choice(STREETS)}, {rng.choice(AREAS)}"
    city = rng.choice([c for c in CITIES if c != p.city])
    return Person(p.first, p.last, p.dob, p.mobile, p.email, address, city)


def _ts(base: datetime, rng: random.Random) -> str:
    return (base - timedelta(minutes=rng.randint(0, 60 * 24 * 20))).strftime("%Y-%m-%d %H:%M:%S")


def generate_dataset(n_customers: int = 500, seed: int = 42, batch: int = 1) -> dict[str, list[dict]]:
    """Return rows for every source file, keyed by file name (without extension)."""
    if n_customers < 1:
        raise ValueError("n_customers must be at least 1")
    if batch not in (1, 2):
        raise ValueError("batch must be 1 or 2")

    rng = random.Random(seed)
    people = [_make_person(rng, i) for i in range(1, n_customers + 1)]
    in_cards = [rng.random() < 0.5 for _ in people]
    in_loans = [rng.random() < 0.3 for _ in people]
    movers = {i for i in range(n_customers) if rng.random() < 0.1}

    # Batch-specific randomness: same customers, different change timestamps.
    brng = random.Random(seed * 10 + batch)
    # An account keeps its type and opening date from one batch to the next.
    account_rng = random.Random(seed * 10)
    base_ts = BATCH_1_TS if batch == 1 else BATCH_2_TS
    if batch == 2:
        people = [_moved(brng, p) if i in movers else p for i, p in enumerate(people)]

    core, cards, loans, accounts, txns = [], [], [], [], []
    acc_seq, txn_seq = 0, 0

    def add_account(system: str, cust_id: str, acc_type: str) -> None:
        nonlocal acc_seq, txn_seq
        acc_seq += 1
        acc_id = f"ACC{acc_seq:07d}"
        balance = round(brng.uniform(-500000, 0) if "LOAN" in acc_type else brng.uniform(0, 250000), 2)
        opened = date(2015, 1, 1) + timedelta(days=account_rng.randint(0, 365 * 11))
        accounts.append({
            "account_id": acc_id, "source_system": system, "source_customer_id": cust_id,
            "account_type": acc_type, "balance": f"{balance:.2f}", "opened_date": opened.isoformat(),
        })
        for _ in range(brng.randint(0, 6)):
            txn_seq += 1
            txns.append({
                "txn_id": f"T{batch}{txn_seq:08d}", "account_id": acc_id,
                "txn_ts": _ts(base_ts, brng),
                "amount": f"{brng.uniform(100, 50000):.2f}",
                "txn_type": brng.choice(["DEBIT", "CREDIT"]),
                "channel": brng.choice(["UPI", "NETBANKING", "ATM", "BRANCH", "POS"]),
            })

    for i, p in enumerate(people):
        changed = batch == 2 and i in movers
        ts = _ts(base_ts, brng) if (batch == 1 or changed) else _ts(BATCH_1_TS, random.Random(seed + i))

        cust_no = f"CB{i + 1:06d}"
        core.append({
            "cust_no": cust_no, "full_name": f"{p.first} {p.last}", "dob": p.dob.isoformat(),
            "mobile": p.mobile, "email": p.email, "address": p.address, "city": p.city,
            "updated_at": ts,
        })
        add_account("CORE", cust_no, account_rng.choice(["SAVINGS", "SAVINGS", "CURRENT", "FIXED_DEPOSIT"]))

        if in_cards[i]:
            cid = f"CC{10000 + i}"
            cards.append({
                "card_cust_id": cid,
                "first_name": p.first.upper() if i % 3 == 0 else f" {p.first} ",
                "last_name": p.last.lower() if i % 4 == 0 else p.last,
                "birth_date": p.dob.strftime("%d-%m-%Y"),
                "phone": f"+91 {p.mobile[:5]} {p.mobile[5:]}",
                "email_id": p.email.upper() if i % 5 == 0 else p.email,
                "city": p.city.upper(), "updated_at": ts,
            })
            add_account("CARDS", cid, "CREDIT_CARD")

        if in_loans[i]:
            lid = f"LN-{5000 + i}"
            loans.append({
                "loan_cust_ref": lid, "customer_name": f"{p.first.upper()}  {p.last.upper()}",
                "date_of_birth": p.dob.strftime("%Y/%m/%d"),
                "contact_no": f"0{p.mobile[:5]}-{p.mobile[5:]}",
                "email": p.email, "address": p.address.upper(), "city": p.city, "updated_at": ts,
            })
            add_account("LOANS", lid, account_rng.choice(["HOME_LOAN", "PERSONAL_LOAN", "VEHICLE_LOAN"]))

    # A few stale duplicates in core banking, as happens after manual corrections.
    for i in sorted(rng.sample(range(n_customers), k=max(1, n_customers // 50))):
        stale = dict(core[i])
        stale["updated_at"] = (datetime.strptime(stale["updated_at"], "%Y-%m-%d %H:%M:%S")
                               - timedelta(days=400)).strftime("%Y-%m-%d %H:%M:%S")
        stale["address"] = "OLD ADDRESS - " + stale["address"]
        core.append(stale)

    return {
        "core_banking_customers": core,
        "cards_customers": cards,
        "loans_customers": loans,
        "accounts": accounts,
        "transactions": txns,
    }


def write_dataset(dataset: dict[str, list[dict]], out_dir: str | Path) -> list[Path]:
    """Write each table as a CSV with a header row. Returns the written paths."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    written = []
    for name, rows in dataset.items():
        path = out / f"{name}.csv"
        with path.open("w", newline="", encoding="utf-8") as f:
            if rows:
                writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                writer.writeheader()
                writer.writerows(rows)
        written.append(path)
    return written


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic banking source files")
    parser.add_argument("--out", default="data/raw")
    parser.add_argument("--customers", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--batch", type=int, default=1, choices=[1, 2])
    args = parser.parse_args(argv)
    paths = write_dataset(generate_dataset(args.customers, args.seed, args.batch), args.out)
    for p in paths:
        print(f"wrote {p}")


if __name__ == "__main__":
    main()

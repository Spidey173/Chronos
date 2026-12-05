"""
Chronos - Core Banking Mock Data Generator & High-Volume Synthetic Synthesizer.
Simulates daily extract feeds landed in the Bronze Layer.

Supports:
1. Standard Demo Batches:
   - Batch 1 (2024-01-01): Baseline state (C101 in Udupi, C102 in Mumbai, C103 in Delhi)
   - Batch 2 (2026-05-11): Relocation & State Change (C101 moves to Bangalore, C102 KYC verified)
2. Scaled Synthetic Dataset Generation:
   - Configurable customer volumes (default ~100k customers)
   - Configurable transaction volumes (default 1M transactions)
   - Multi-batch progression with realistic relocation and fraud anomaly rates.
"""

import argparse
import csv
import os
import random
from datetime import datetime, timedelta

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze")

CITIES = [
    ("Udupi", "Karnataka", "576101"),
    ("Bangalore", "Karnataka", "560001"),
    ("Mumbai", "Maharashtra", "400001"),
    ("Delhi", "Delhi", "110001"),
    ("Kolkata", "West Bengal", "700001"),
    ("Chennai", "Tamil Nadu", "600001"),
    ("Hyderabad", "Telangana", "500001"),
    ("Pune", "Maharashtra", "411001"),
]

FIRST_NAMES = [
    "Aarav",
    "Vivaan",
    "Aditya",
    "Vihaan",
    "Arjun",
    "Pruthvi",
    "Ananya",
    "Diya",
    "Isha",
    "Riya",
    "Pooja",
    "Rahul",
    "Sneha",
    "Vikram",
    "Rohan",
]
LAST_NAMES = [
    "Kumar",
    "Sharma",
    "Rao",
    "Patel",
    "Reddy",
    "Nair",
    "Verma",
    "Mehta",
    "Iyer",
    "Joshi",
    "Das",
    "Singh",
]
TXN_TYPES = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "POS_PURCHASE"]
CHANNELS = ["ATM", "UPI", "NET_BANKING", "CARD", "BRANCH"]


def ensure_dir(path):
    os.makedirs(path, exist_ok=True)


def write_csv(filepath, fieldnames, rows):
    with open(filepath, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"  [+] Created: {filepath} ({len(rows)} records)")


def generate_batch_1():
    batch_dir = os.path.join(BRONZE_DIR, "batch_2024_01_01")
    ensure_dir(batch_dir)
    print("\n--- Generating Batch 1: Initial State (2024-01-01) ---")

    customers = [
        {
            "customer_id": "C101",
            "first_name": "Pruthvi",
            "last_name": "Kumar",
            "email": "pruthvi.k@apexbank.in",
            "phone": "+91-9876543210",
            "date_of_birth": "1998-07-14",
            "kyc_status": "VERIFIED",
            "feed_timestamp": "2024-01-01 09:00:00",
        },
        {
            "customer_id": "C102",
            "first_name": "Ananya",
            "last_name": "Rao",
            "email": "ananya.rao@apexbank.in",
            "phone": "+91-9845012345",
            "date_of_birth": "1995-03-22",
            "kyc_status": "PENDING",
            "feed_timestamp": "2024-01-01 09:15:00",
        },
        {
            "customer_id": "C103",
            "first_name": "Rahul",
            "last_name": "Sharma",
            "email": "rahul.sharma@apexbank.in",
            "phone": "+91-9711098765",
            "date_of_birth": "1992-11-05",
            "kyc_status": "VERIFIED",
            "feed_timestamp": "2024-01-01 09:30:00",
        },
    ]
    write_csv(
        os.path.join(batch_dir, "raw_customers.csv"),
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "phone",
            "date_of_birth",
            "kyc_status",
            "feed_timestamp",
        ],
        customers,
    )

    addresses = [
        {
            "address_id": "A001",
            "customer_id": "C101",
            "address_type": "COMMUNICATION",
            "address_line_1": "12 Car Street, Near Temple",
            "city": "Udupi",
            "state": "Karnataka",
            "pincode": "576101",
            "country": "India",
            "effective_date": "2024-01-01 00:00:00",
        },
        {
            "address_id": "A001",
            "customer_id": "C101",
            "address_type": "PERMANENT",
            "address_line_1": "12 Car Street, Near Temple",
            "city": "Udupi",
            "state": "Karnataka",
            "pincode": "576101",
            "country": "India",
            "effective_date": "2024-01-01 00:00:00",
        },
        {
            "address_id": "A003",
            "customer_id": "C102",
            "address_type": "COMMUNICATION",
            "address_line_1": "404 Marine Drive, Nariman Point",
            "city": "Mumbai",
            "state": "Maharashtra",
            "pincode": "400021",
            "country": "India",
            "effective_date": "2024-01-01 00:00:00",
        },
        {
            "address_id": "A004",
            "customer_id": "C103",
            "address_type": "COMMUNICATION",
            "address_line_1": "78 Connaught Place",
            "city": "New Delhi",
            "state": "Delhi",
            "pincode": "110001",
            "country": "India",
            "effective_date": "2024-01-01 00:00:00",
        },
    ]
    write_csv(
        os.path.join(batch_dir, "raw_addresses.csv"),
        [
            "address_id",
            "customer_id",
            "address_type",
            "address_line_1",
            "city",
            "state",
            "pincode",
            "country",
            "effective_date",
        ],
        addresses,
    )

    accounts = [
        {
            "account_id": "ACC1001",
            "customer_id": "C101",
            "account_type": "SAVINGS",
            "account_status": "ACTIVE",
            "opened_date": "2024-01-01",
            "branch_code": "UDP-MAIN-01",
        },
        {
            "account_id": "ACC1002",
            "customer_id": "C102",
            "account_type": "CURRENT",
            "account_status": "ACTIVE",
            "opened_date": "2024-01-01",
            "branch_code": "MUM-NAR-01",
        },
        {
            "account_id": "ACC1003",
            "customer_id": "C103",
            "account_type": "SAVINGS",
            "account_status": "ACTIVE",
            "opened_date": "2024-01-01",
            "branch_code": "DEL-CP-01",
        },
    ]
    write_csv(
        os.path.join(batch_dir, "raw_accounts.csv"),
        [
            "account_id",
            "customer_id",
            "account_type",
            "account_status",
            "opened_date",
            "branch_code",
        ],
        accounts,
    )

    transactions = [
        {
            "transaction_id": "TXN20240215001",
            "account_id": "ACC1001",
            "customer_id": "C101",
            "txn_type": "DEPOSIT",
            "amount": "50000.00",
            "currency": "INR",
            "merchant_city": "Udupi",
            "channel": "BRANCH",
            "txn_timestamp": "2024-02-15 10:30:00",
        },
        {
            "transaction_id": "TXN20240620002",
            "account_id": "ACC1001",
            "customer_id": "C101",
            "txn_type": "WITHDRAWAL",
            "amount": "10000.00",
            "currency": "INR",
            "merchant_city": "Udupi",
            "channel": "ATM",
            "txn_timestamp": "2024-06-20 18:45:12",
        },
        {
            "transaction_id": "TXN20240810003",
            "account_id": "ACC1002",
            "customer_id": "C102",
            "txn_type": "POS_PURCHASE",
            "amount": "3499.00",
            "currency": "INR",
            "merchant_city": "Mumbai",
            "channel": "CARD",
            "txn_timestamp": "2024-08-10 14:12:00",
        },
    ]
    write_csv(
        os.path.join(batch_dir, "raw_transactions.csv"),
        [
            "transaction_id",
            "account_id",
            "customer_id",
            "txn_type",
            "amount",
            "currency",
            "merchant_city",
            "channel",
            "txn_timestamp",
        ],
        transactions,
    )


def generate_batch_2():
    batch_dir = os.path.join(BRONZE_DIR, "batch_2026_05_11")
    ensure_dir(batch_dir)
    print("\n--- Generating Batch 2: Updates & Relocation (2026-05-11) ---")

    customer_updates = [
        {
            "customer_id": "C102",
            "first_name": "Ananya",
            "last_name": "Rao",
            "email": "ananya.rao@apexbank.in",
            "phone": "+91-9845012345",
            "date_of_birth": "1995-03-22",
            "kyc_status": "VERIFIED",
            "feed_timestamp": "2026-05-11 11:00:00",
        }
    ]
    write_csv(
        os.path.join(batch_dir, "raw_customers.csv"),
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "phone",
            "date_of_birth",
            "kyc_status",
            "feed_timestamp",
        ],
        customer_updates,
    )

    address_updates = [
        {
            "address_id": "A002",
            "customer_id": "C101",
            "address_type": "COMMUNICATION",
            "address_line_1": "88 4th Cross, Koramangala 5th Block",
            "city": "Bangalore",
            "state": "Karnataka",
            "pincode": "560095",
            "country": "India",
            "effective_date": "2026-05-11 00:00:00",
        }
    ]
    write_csv(
        os.path.join(batch_dir, "raw_addresses.csv"),
        [
            "address_id",
            "customer_id",
            "address_type",
            "address_line_1",
            "city",
            "state",
            "pincode",
            "country",
            "effective_date",
        ],
        address_updates,
    )

    new_transactions = [
        {
            "transaction_id": "TXN20260515001",
            "account_id": "ACC1001",
            "customer_id": "C101",
            "txn_type": "POS_PURCHASE",
            "amount": "2500.00",
            "currency": "INR",
            "merchant_city": "Bangalore",
            "channel": "UPI",
            "txn_timestamp": "2026-05-15 13:20:00",
        },
        {
            "transaction_id": "TXN20260520999",
            "account_id": "ACC1001",
            "customer_id": "C101",
            "txn_type": "WITHDRAWAL",
            "amount": "80000.00",
            "currency": "INR",
            "merchant_city": "Kolkata",
            "channel": "ATM",
            "txn_timestamp": "2026-05-20 22:45:00",
        },
    ]
    write_csv(
        os.path.join(batch_dir, "raw_transactions.csv"),
        [
            "transaction_id",
            "account_id",
            "customer_id",
            "txn_type",
            "amount",
            "currency",
            "merchant_city",
            "channel",
            "txn_timestamp",
        ],
        new_transactions,
    )


def generate_synthetic_workload(
    num_customers: int = 100_000,
    num_transactions: int = 1_000_000,
    num_batches: int = 5,
    relocation_rate: float = 0.08,
    output_dir: str | None = None,
    seed: int = 42,
):
    """
    Generates a full synthetic banking workload spanning multiple chronological batches.
    Produces realistic customer demographics, accounts, SCD2 address transitions, and transactions.
    """
    random.seed(seed)
    target_base = output_dir or os.path.join(BRONZE_DIR, "synthetic")
    ensure_dir(target_base)

    print("\n======================================================================")
    print("  Generating Scaled Banking Workload")
    print(
        f"  Customers: {num_customers:,} | Transactions: {num_transactions:,} | Batches: {num_batches}"
    )
    print(f"  Target Directory: {target_base}")
    print("======================================================================")

    # Pre-generate unique address catalog
    address_catalog = []
    for i in range(1, max(1000, int(num_customers * 0.4))):
        city, state, pin = random.choice(CITIES)
        address_catalog.append(
            {
                "address_id": f"ADDR_{i:06d}",
                "address_line_1": f"{random.randint(1, 999)} Sector {random.randint(1, 30)}, Block {chr(65 + (i % 26))}",
                "city": city,
                "state": state,
                "pincode": pin,
                "country": "India",
            }
        )

    start_date = datetime(2024, 1, 1)
    batch_interval_days = 90

    # Master state structures
    customer_state = {}
    account_ids = []

    # 1. Base batch (Batch 0: Initial state)
    batch_0_name = f"batch_{start_date.strftime('%Y_%m_%d')}"
    batch_0_dir = os.path.join(target_base, batch_0_name)
    ensure_dir(batch_0_dir)

    base_customers = []
    base_addresses = []
    base_accounts = []

    for i in range(1, num_customers + 1):
        c_id = f"C{i:06d}"
        fn = random.choice(FIRST_NAMES)
        ln = random.choice(LAST_NAMES)
        email = f"{fn.lower()}.{ln.lower()}{i}@bank.in"
        phone = f"+91-98{random.randint(10000000, 99999999)}"
        dob = (
            f"{random.randint(1965, 2003)}-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}"
        )
        kyc_roll = random.random()
        if kyc_roll < 0.78:
            kyc = "VERIFIED"
        elif kyc_roll < 0.94:
            kyc = "PENDING"
        else:
            kyc = "REJECTED"
        ts_str = start_date.strftime("%Y-%m-%d %H:%M:%S")

        base_customers.append(
            {
                "customer_id": c_id,
                "first_name": fn,
                "last_name": ln,
                "email": email,
                "phone": phone,
                "date_of_birth": dob,
                "kyc_status": kyc,
                "feed_timestamp": ts_str,
            }
        )

        # Communication address
        addr = random.choice(address_catalog)
        customer_state[c_id] = {
            "comm_addr_id": addr["address_id"],
            "city": addr["city"],
            "kyc": kyc,
        }

        base_addresses.append(
            {
                "address_id": addr["address_id"],
                "customer_id": c_id,
                "address_type": "COMMUNICATION",
                "address_line_1": addr["address_line_1"],
                "city": addr["city"],
                "state": addr["state"],
                "pincode": addr["pincode"],
                "country": "India",
                "effective_date": ts_str,
            }
        )

        # Primary account + realistic multi-account customers (~35% hold 2 accounts, ~8% hold 3)
        acc_id = f"ACC{i:06d}_1"
        account_ids.append((acc_id, c_id))
        base_accounts.append(
            {
                "account_id": acc_id,
                "customer_id": c_id,
                "account_type": "SAVINGS" if i % 4 != 0 else "CURRENT",
                "account_status": "ACTIVE",
                "opened_date": start_date.strftime("%Y-%m-%d"),
                "branch_code": f"{addr['city'][:3].upper()}-BR01",
            }
        )
        extra_roll = random.random()
        if extra_roll < 0.35:
            acc_id_2 = f"ACC{i:06d}_2"
            account_ids.append((acc_id_2, c_id))
            base_accounts.append(
                {
                    "account_id": acc_id_2,
                    "customer_id": c_id,
                    "account_type": "CURRENT" if i % 4 != 0 else "FIXED_DEPOSIT",
                    "account_status": "ACTIVE",
                    "opened_date": start_date.strftime("%Y-%m-%d"),
                    "branch_code": f"{addr['city'][:3].upper()}-BR02",
                }
            )
        if extra_roll < 0.08:
            acc_id_3 = f"ACC{i:06d}_3"
            account_ids.append((acc_id_3, c_id))
            base_accounts.append(
                {
                    "account_id": acc_id_3,
                    "customer_id": c_id,
                    "account_type": "FIXED_DEPOSIT",
                    "account_status": "ACTIVE",
                    "opened_date": start_date.strftime("%Y-%m-%d"),
                    "branch_code": f"{addr['city'][:3].upper()}-BR03",
                }
            )

    write_csv(
        os.path.join(batch_0_dir, "raw_customers.csv"),
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "phone",
            "date_of_birth",
            "kyc_status",
            "feed_timestamp",
        ],
        base_customers,
    )
    write_csv(
        os.path.join(batch_0_dir, "raw_addresses.csv"),
        [
            "address_id",
            "customer_id",
            "address_type",
            "address_line_1",
            "city",
            "state",
            "pincode",
            "country",
            "effective_date",
        ],
        base_addresses,
    )
    write_csv(
        os.path.join(batch_0_dir, "raw_accounts.csv"),
        [
            "account_id",
            "customer_id",
            "account_type",
            "account_status",
            "opened_date",
            "branch_code",
        ],
        base_accounts,
    )

    def _sample_transaction(window_start: datetime, txn_num: int) -> dict:
        acc_id, c_id = random.choice(account_ids)
        c_info = customer_state[c_id]

        # Realistic banking transaction type and channel pairings
        type_roll = random.random()
        if type_roll < 0.28:
            ttype = "DEPOSIT"
            chan = random.choices(["BRANCH", "UPI", "NET_BANKING"], weights=[0.45, 0.35, 0.20])[0]
            amt = random.uniform(2500.0, 95000.0)
        elif type_roll < 0.52:
            ttype = "WITHDRAWAL"
            chan = random.choices(["ATM", "BRANCH"], weights=[0.82, 0.18])[0]
            amt = random.uniform(500.0, 35000.0)
        elif type_roll < 0.80:
            ttype = "POS_PURCHASE"
            chan = random.choices(["CARD", "UPI"], weights=[0.62, 0.38])[0]
            amt = random.uniform(150.0, 22000.0)
        else:
            ttype = "TRANSFER"
            chan = random.choices(["NET_BANKING", "UPI", "CARD"], weights=[0.50, 0.42, 0.08])[0]
            amt = random.uniform(1000.0, 60000.0)

        # Realistic hour-of-day distribution (higher anomaly rate late at night for ATM/POS CARD)
        day_offset = random.randint(0, batch_interval_days - 1)
        if chan == "ATM" or (ttype == "POS_PURCHASE" and chan == "CARD"):
            is_suspicious = random.random() < 0.065
        else:
            is_suspicious = random.random() < 0.03

        if is_suspicious:
            other_cities = [c[0] for c in CITIES if c[0] != c_info["city"]]
            txn_city = random.choice(other_cities)
            hour = random.choices(
                list(range(24)),
                weights=[6, 6, 7, 7, 5, 3, 2, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3, 3, 4, 4, 5, 6, 7, 7],
            )[0]
            amt *= random.uniform(1.1, 1.8)
        else:
            txn_city = c_info["city"]
            hour = random.choices(
                list(range(24)),
                weights=[1, 1, 1, 1, 1, 1, 2, 3, 5, 7, 8, 8, 8, 7, 7, 7, 7, 8, 8, 7, 6, 4, 3, 2],
            )[0]

        ts = window_start + timedelta(
            days=day_offset,
            hours=hour,
            minutes=random.randint(0, 59),
            seconds=random.randint(0, 59),
        )
        return {
            "transaction_id": f"TXN_{txn_num:08d}",
            "account_id": acc_id,
            "customer_id": c_id,
            "txn_type": ttype,
            "amount": f"{amt:.2f}",
            "currency": "INR",
            "merchant_city": txn_city,
            "channel": chan,
            "txn_timestamp": ts.strftime("%Y-%m-%d %H:%M:%S"),
        }

    # Distribute transactions across batches
    txns_per_batch = num_transactions // num_batches
    txn_id_counter = 1

    # Base batch transactions
    base_txns = []
    for _ in range(txns_per_batch):
        base_txns.append(_sample_transaction(start_date, txn_id_counter))
        txn_id_counter += 1

    write_csv(
        os.path.join(batch_0_dir, "raw_transactions.csv"),
        [
            "transaction_id",
            "account_id",
            "customer_id",
            "txn_type",
            "amount",
            "currency",
            "merchant_city",
            "channel",
            "txn_timestamp",
        ],
        base_txns,
    )

    # 2. Subsequent batches (Incremental changes & relocations)
    for b_idx in range(1, num_batches):
        cur_batch_date = start_date + timedelta(days=b_idx * batch_interval_days)
        b_name = f"batch_{cur_batch_date.strftime('%Y_%m_%d')}"
        b_dir = os.path.join(target_base, b_name)
        ensure_dir(b_dir)

        # Subset of customers relocate to a DIFFERENT city
        num_relocating = int(num_customers * relocation_rate)
        relocating_cids = random.sample(list(customer_state.keys()), num_relocating)

        b_addresses = []
        for c_id in relocating_cids:
            new_addr = random.choice(address_catalog)
            while (
                new_addr["address_id"] == customer_state[c_id]["comm_addr_id"]
                or new_addr["city"] == customer_state[c_id]["city"]
            ):
                new_addr = random.choice(address_catalog)

            customer_state[c_id]["comm_addr_id"] = new_addr["address_id"]
            customer_state[c_id]["city"] = new_addr["city"]

            b_addresses.append(
                {
                    "address_id": new_addr["address_id"],
                    "customer_id": c_id,
                    "address_type": "COMMUNICATION",
                    "address_line_1": new_addr["address_line_1"],
                    "city": new_addr["city"],
                    "state": new_addr["state"],
                    "pincode": new_addr["pincode"],
                    "country": "India",
                    "effective_date": cur_batch_date.strftime("%Y-%m-%d %H:%M:%S"),
                }
            )

        write_csv(
            os.path.join(b_dir, "raw_addresses.csv"),
            [
                "address_id",
                "customer_id",
                "address_type",
                "address_line_1",
                "city",
                "state",
                "pincode",
                "country",
                "effective_date",
            ],
            b_addresses,
        )

        # Incremental transactions
        b_txns = []
        for _ in range(txns_per_batch):
            b_txns.append(_sample_transaction(cur_batch_date, txn_id_counter))
            txn_id_counter += 1

        write_csv(
            os.path.join(b_dir, "raw_transactions.csv"),
            [
                "transaction_id",
                "account_id",
                "customer_id",
                "txn_type",
                "amount",
                "currency",
                "merchant_city",
                "channel",
                "txn_timestamp",
            ],
            b_txns,
        )

    print(
        f"\n[SUCCESS] Generated {num_batches} batches with total {txn_id_counter - 1:,} transactions in {target_base}.\n"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Chronos Core Banking Data Feeds Generator")
    parser.add_argument("--demo", action="store_true", help="Generate default small demo batches")
    parser.add_argument(
        "--customers", type=int, default=100_000, help="Number of synthetic customers"
    )
    parser.add_argument(
        "--transactions", type=int, default=1_000_000, help="Number of synthetic transactions"
    )
    parser.add_argument("--batches", type=int, default=5, help="Number of chronological batches")
    parser.add_argument(
        "--relocation-rate", type=float, default=0.08, help="Relocation fraction per batch"
    )
    args = parser.parse_args()

    if args.demo:
        generate_batch_1()
        generate_batch_2()
    else:
        generate_synthetic_workload(
            num_customers=args.customers,
            num_transactions=args.transactions,
            num_batches=args.batches,
            relocation_rate=args.relocation_rate,
        )

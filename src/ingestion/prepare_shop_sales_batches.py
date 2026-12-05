"""
Chronos Retail - Dirty CSV to Bronze Multi-Batch Pipeline Adapter
Reads data/raw/shop_sales_dirty_dataset.csv (12,150 raw retail order line records)
and deterministically cleans, validates, quarantines, and partitions records into
chronological quarterly Bronze batches under data/bronze/shop_sales/ using actual
parsed transaction dates.

Analytical Integrity Principles:
- Preserves authentic retail/e-commerce domain attributes (no arbitrary banking proxies).
- Parses multi-format dates (ISO YYYY-MM-DD, DD/MM/YYYY, MM-DD-YY, Mon DD, YYYY)
  and informal times ('noon', '8pm', '9:5 AM') while rejecting impossible calendar dates
  (e.g. 31/02/2025, 2025-13-40) and missing/malformed timestamps.
- Routes unparseable dates to 'batch_unparsed_quarantine' (never into a real quarter).
- Preserves raw timestamp and amount strings in quarantine outputs for full audit lineage.
- Omits unnecessary direct contact PII (email, phone) from analytical Gold outputs.
"""

import argparse
import csv
import os
import re
import shutil

import pandas as pd

from src.ingestion.date_utils import (
    MISSING_SENTINELS,
    assign_quarter_batch,
    parse_retail_timestamp,
)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_SOURCE_CSV = os.path.join(BASE_DIR, "data", "raw", "shop_sales_dirty_dataset.csv")
DEFAULT_OUT_DIR = os.path.join(BASE_DIR, "data", "bronze", "shop_sales")

CITY_CANONICAL = {
    "bengaluru": "Bengaluru",
    "bangalore": "Bengaluru",
    "mysuru": "Mysuru",
    "mysore": "Mysuru",
    "chennai": "Chennai",
    "pune": "Pune",
    "hyderabad": "Hyderabad",
}

STATE_CANONICAL = {
    "karnataka": "Karnataka",
    "maharashtra": "Maharashtra",
    "maharastra": "Maharashtra",
    "tamil nadu": "Tamil Nadu",
    "tamilnadu": "Tamil Nadu",
    "telangana": "Telangana",
    "telengana": "Telangana",
}

CITY_TO_STATE = {
    "Bengaluru": "Karnataka",
    "Mysuru": "Karnataka",
    "Pune": "Maharashtra",
    "Chennai": "Tamil Nadu",
    "Hyderabad": "Telangana",
}

PAYMENT_METHOD_CANONICAL = {
    "upi": "UPI",
    "cash": "Cash",
    "wallet": "Wallet",
    "credit card": "Credit Card",
    "cradit card": "Credit Card",
    "debit card": "Debit Card",
    "net banking": "Net Banking",
}

PAYMENT_STATUS_CANONICAL = {
    "paid": "Paid",
    "failed": "Failed",
    "pending": "Pending",
    "refunded": "Refunded",
    "partially refunded": "Partially Refunded",
    "part paid": "Partially Paid",
}

SALES_CHANNEL_CANONICAL = {
    "in-store": "In-Store",
    "in store": "In-Store",
    "store": "In-Store",
    "online": "Online",
    "e-commerce": "Online",
    "phone order": "Phone Order",
}

ORDER_STATUS_CANONICAL = {
    "completed": "Completed",
    "complete": "Completed",
    "cancelled": "Cancelled",
    "cancel": "Cancelled",
    "on hold": "On Hold",
    "returned": "Returned",
}

LOYALTY_CANONICAL = {
    "bronze": "Bronze",
    "silver": "Silver",
    "gold": "Gold",
    "platinum": "Platinum",
    "vip": "VIP",
    "none": "None",
}

CATEGORY_CANONICAL = {
    "grocery": "Grocery",
    "groccery": "Grocery",
    "electronics": "Electronics",
    "electrnics": "Electronics",
    "home & kitchen": "Home & Kitchen",
    "home and kitchen": "Home & Kitchen",
    "apparel": "Apparel",
    "personal care": "Personal Care",
    "stationery": "Stationery",
}


def _clean_text(val: str | None) -> str:
    if val is None or pd.isna(val):
        return ""
    s = str(val).strip()
    return "" if s.lower() in MISSING_SENTINELS else s


def clean_city(val: str | None) -> str:
    s = _clean_text(val)
    if not s:
        return "UNKNOWN"
    return CITY_CANONICAL.get(s.lower(), s.title())


def clean_state(val: str | None, fallback_city: str | None = None) -> str:
    s = _clean_text(val)
    if s:
        return STATE_CANONICAL.get(s.lower(), s.title())
    if fallback_city and fallback_city in CITY_TO_STATE:
        return CITY_TO_STATE[fallback_city]
    return "UNKNOWN"


def clean_numeric(val: str | None) -> float | None:
    """Cleans numeric strings including currency symbols (e.g. '₹2,680.14')."""
    s = _clean_text(val)
    if not s:
        return None
    cleaned = re.sub(r"[₹$,\s]", "", s)
    try:
        return float(cleaned)
    except ValueError:
        return None


def clean_return_flag(val: str | None) -> str:
    s = _clean_text(val).lower()
    if s in ("yes", "y", "true", "returned", "1"):
        return "Yes"
    if s in ("no", "n", "false", "0"):
        return "No"
    return "Unknown"


def _write_csv(filepath: str, fieldnames: list[str], rows: list[dict]) -> None:
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    with open(filepath, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def process_retail_dataset(
    source_csv: str = DEFAULT_SOURCE_CSV,
    output_dir: str = DEFAULT_OUT_DIR,
    *,
    strict_ambiguity: bool = False,
) -> dict:
    """
    Validates, cleans, quarantines, and partitions data/raw/shop_sales_dirty_dataset.csv
    into chronological Bronze batches under data/bronze/shop_sales/.

    Returns a dictionary of verified pipeline metrics and batch names.
    """
    if not os.path.isfile(source_csv):
        raise FileNotFoundError(f"Source CSV not found: {source_csv}")

    df = pd.read_csv(source_csv, dtype=str, keep_default_na=False)
    total_raw = len(df)

    # Clear prior output batches so stale directories never linger
    if os.path.exists(output_dir):
        shutil.rmtree(output_dir)
    os.makedirs(output_dir, exist_ok=True)

    seen_record_ids: set[str] = set()
    valid_rows_by_batch: dict[str, list[dict]] = {}
    quarantine_rows: list[dict] = []

    for row in df.itertuples(index=False):
        rec_id = _clean_text(row.RecordID)
        ord_id = _clean_text(row.OrderID)
        cid = _clean_text(row.CustomerID)
        raw_date = row.OrderDate.strip()
        raw_time = row.OrderTime.strip()
        raw_net = row.NetSales_INR.strip()
        raw_qty = row.Quantity.strip()

        ts_ok, ts_err, iso_ts, parsed_dt = parse_retail_timestamp(
            raw_date, raw_time, strict_ambiguity=strict_ambiguity
        )
        batch_name = assign_quarter_batch(parsed_dt)

        net_sales = clean_numeric(raw_net)
        qty_val = clean_numeric(raw_qty)
        gross_sales = clean_numeric(row.GrossSales_INR)
        unit_price = clean_numeric(row.UnitPrice_INR)
        cost_amt = clean_numeric(row.CostAmount_INR)
        profit_amt = clean_numeric(row.Profit_INR)
        disc_amt = clean_numeric(row.DiscountAmount_INR)
        tax_amt = clean_numeric(row.TaxAmount_INR)

        # Evaluate deterministic validation & quarantine rules
        rejection_reason = None
        if not rec_id:
            rejection_reason = "MISSING_RECORD_ID"
        elif rec_id in seen_record_ids:
            rejection_reason = "DUPLICATE_RECORD_ID"
        elif not ts_ok:
            rejection_reason = ts_err
        elif not cid:
            rejection_reason = "MISSING_CUSTOMER_ID"
        elif net_sales is None:
            rejection_reason = "NULL_OR_INVALID_NET_SALES"
        elif net_sales <= 0:
            rejection_reason = "NON_POSITIVE_NET_SALES"
        elif qty_val is None or qty_val <= 0:
            rejection_reason = "INVALID_QUANTITY"

        if rejection_reason is not None:
            quarantine_rows.append(
                {
                    "record_id": rec_id,
                    "order_id": ord_id,
                    "customer_id": cid,
                    "raw_order_date": raw_date,
                    "raw_order_time": raw_time,
                    "raw_net_sales_inr": raw_net,
                    "raw_quantity": raw_qty,
                    "assigned_batch": batch_name,
                    "rejection_reason": rejection_reason,
                }
            )
            continue

        seen_record_ids.add(rec_id)
        city = clean_city(row.City)
        state = clean_state(row.State, fallback_city=city)

        pm_clean = _clean_text(row.PaymentMethod)
        payment_method = PAYMENT_METHOD_CANONICAL.get(pm_clean.lower(), "Other/Unknown")

        ps_clean = _clean_text(row.PaymentStatus)
        payment_status = PAYMENT_STATUS_CANONICAL.get(ps_clean.lower(), "Unknown")

        sc_clean = _clean_text(row.SalesChannel)
        sales_channel = SALES_CHANNEL_CANONICAL.get(sc_clean.lower(), "Unknown")

        os_clean = _clean_text(row.OrderStatus)
        order_status = ORDER_STATUS_CANONICAL.get(os_clean.lower(), "Unknown")

        lt_clean = _clean_text(row.LoyaltyTier)
        loyalty_tier = LOYALTY_CANONICAL.get(lt_clean.lower(), "Unknown")

        cat_clean = _clean_text(row.Category)
        category = (
            CATEGORY_CANONICAL.get(cat_clean.lower(), cat_clean.title()) if cat_clean else "Unknown"
        )

        clean_rec = {
            "record_id": rec_id,
            "order_id": ord_id,
            "order_timestamp": iso_ts,
            "store_id": _clean_text(row.StoreID) or "UNKNOWN",
            "store_name": _clean_text(row.StoreName) or "UNKNOWN",
            "city": city,
            "state": state,
            "customer_id": cid,
            "loyalty_tier": loyalty_tier,
            "product_id": _clean_text(row.ProductID) or "UNKNOWN",
            "product_name": _clean_text(row.ProductName) or "UNKNOWN",
            "category": category,
            "brand": _clean_text(row.Brand) or "Unknown",
            "quantity": int(qty_val),
            "unit_price_inr": round(unit_price, 2) if unit_price is not None else "",
            "gross_sales_inr": round(gross_sales, 2) if gross_sales is not None else "",
            "discount_amount_inr": round(disc_amt, 2) if disc_amt is not None else 0.0,
            "tax_amount_inr": round(tax_amt, 2) if tax_amt is not None else 0.0,
            "net_sales_inr": round(net_sales, 2),
            "cost_amount_inr": round(cost_amt, 2) if cost_amt is not None else "",
            "profit_inr": round(profit_amt, 2) if profit_amt is not None else "",
            "payment_method": payment_method,
            "payment_status": payment_status,
            "sales_channel": sales_channel,
            "order_status": order_status,
            "return_flag": clean_return_flag(row.ReturnFlag),
            "source_batch": batch_name,
        }
        valid_rows_by_batch.setdefault(batch_name, []).append(clean_rec)

    # Write clean quarterly Bronze/Silver-ready batch files
    clean_fields = [
        "record_id",
        "order_id",
        "order_timestamp",
        "store_id",
        "store_name",
        "city",
        "state",
        "customer_id",
        "loyalty_tier",
        "product_id",
        "product_name",
        "category",
        "brand",
        "quantity",
        "unit_price_inr",
        "gross_sales_inr",
        "discount_amount_inr",
        "tax_amount_inr",
        "net_sales_inr",
        "cost_amount_inr",
        "profit_inr",
        "payment_method",
        "payment_status",
        "sales_channel",
        "order_status",
        "return_flag",
        "source_batch",
    ]
    sorted_batches = sorted(valid_rows_by_batch.keys())
    for b_name in sorted_batches:
        _write_csv(
            os.path.join(output_dir, b_name, "retail_orders_clean.csv"),
            clean_fields,
            valid_rows_by_batch[b_name],
        )

    quar_fields = [
        "record_id",
        "order_id",
        "customer_id",
        "raw_order_date",
        "raw_order_time",
        "raw_net_sales_inr",
        "raw_quantity",
        "assigned_batch",
        "rejection_reason",
    ]
    _write_csv(
        os.path.join(output_dir, "batch_unparsed_quarantine", "retail_orders_quarantine.csv"),
        quar_fields,
        quarantine_rows,
    )

    valid_total = sum(len(v) for v in valid_rows_by_batch.values())
    quar_total = len(quarantine_rows)
    assert valid_total + quar_total == total_raw, "Row-count reconciliation failed!"

    print(
        f"[SUCCESS] Processed {total_raw:,} raw retail rows -> "
        f"{valid_total:,} valid across {len(sorted_batches)} parsed batches + "
        f"{quar_total:,} quarantined (100% reconciled)."
    )
    return {
        "total_raw": total_raw,
        "valid_total": valid_total,
        "quarantined_total": quar_total,
        "batches": sorted_batches,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Clean, validate, quarantine, and batch shop_sales_dirty_dataset.csv"
    )
    parser.add_argument("--source-csv", default=DEFAULT_SOURCE_CSV, help="Path to source CSV")
    parser.add_argument("--out-dir", default=DEFAULT_OUT_DIR, help="Output batch directory")
    args = parser.parse_args()
    process_retail_dataset(source_csv=args.source_csv, output_dir=args.out_dir)

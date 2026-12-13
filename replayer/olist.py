"""Loads the four Olist files and derives the per-order attributes that travel on every event."""

from dataclasses import dataclass
from pathlib import Path

import pandas as pd

ORDERS_FILE = "olist_orders_dataset.csv"
ITEMS_FILE = "olist_order_items_dataset.csv"
PAYMENTS_FILE = "olist_order_payments_dataset.csv"
CUSTOMERS_FILE = "olist_customers_dataset.csv"

# The four timestamps that become events. order_estimated_delivery_date is a promise, not an event.
EVENT_TIMESTAMP_COLS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
]


@dataclass(frozen=True)
class OlistData:
    orders: pd.DataFrame
    items: pd.DataFrame
    payments: pd.DataFrame
    customers: pd.DataFrame


def load(dataset_dir: Path) -> OlistData:
    missing = [
        name
        for name in (ORDERS_FILE, ITEMS_FILE, PAYMENTS_FILE, CUSTOMERS_FILE)
        if not (dataset_dir / name).is_file()
    ]
    if missing:
        raise SystemExit(
            f"Olist files not found in {dataset_dir}: {', '.join(missing)}. "
            "Download the dataset from Kaggle (see README) and put the CSVs there."
        )

    # IDs as strings: unquoted hex IDs like "12e4..." would otherwise be parsed as floats.
    orders = pd.read_csv(
        dataset_dir / ORDERS_FILE,
        dtype={"order_id": str, "customer_id": str, "order_status": str},
        parse_dates=EVENT_TIMESTAMP_COLS,
        usecols=["order_id", "customer_id", "order_status", *EVENT_TIMESTAMP_COLS],
    )
    items = pd.read_csv(
        dataset_dir / ITEMS_FILE,
        dtype={"order_id": str},
        parse_dates=["shipping_limit_date"],
        usecols=["order_id", "shipping_limit_date"],
    )
    payments = pd.read_csv(
        dataset_dir / PAYMENTS_FILE, dtype={"order_id": str}, usecols=["order_id", "payment_value"]
    )
    customers = pd.read_csv(
        dataset_dir / CUSTOMERS_FILE,
        dtype={"customer_id": str, "customer_state": str},
        usecols=["customer_id", "customer_state"],
    )
    return OlistData(orders=orders, items=items, payments=payments, customers=customers)


def order_attributes(data: OlistData) -> pd.DataFrame:
    """One row per order: customer_state, order_value and the order-level shipping limit.

    shipping_limit is the EARLIEST shipping_limit_date across the order's items (decided 2026-12-14):
    if any seller misses their deadline, support wants to know. NaT for the 775 orders with no items.
    """
    shipping_limit = data.items.groupby("order_id")["shipping_limit_date"].min().rename("shipping_limit")
    order_value = data.payments.groupby("order_id")["payment_value"].sum().round(2).rename("order_value")

    attrs = data.orders[["order_id", "customer_id"]].merge(data.customers, on="customer_id", how="left")
    attrs = attrs.set_index("order_id")[["customer_state"]]
    # Left joins on purpose: an order with no items or no payment rows must still be replayed.
    return attrs.join(shipping_limit, how="left").join(order_value, how="left")

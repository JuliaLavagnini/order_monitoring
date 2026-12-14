# %% [markdown]
# # Olist exploration
#
# Profile the four Olist files before designing the replayer. Every section answers a
# question that a later design decision depends on. The numbers printed here are the
# ones that go into docs/progress.md and, later, the README.
#
# Runs as a plain script (`python notebooks/01_explore_olist.py`) or cell by cell in
# VS Code / Jupyter (the `# %%` markers are cells).

# %%
from pathlib import Path

import pandas as pd

DATA_DIR = Path(__file__).resolve().parent.parent / "dataset" if "__file__" in globals() else Path("../dataset")

TIMESTAMP_COLS = [
    "order_purchase_timestamp",       # -> ORDER_CREATED
    "order_approved_at",              # -> PAYMENT_COMPLETED
    "order_delivered_carrier_date",   # -> SHIPPED
    "order_delivered_customer_date",  # -> DELIVERED
    "order_estimated_delivery_date",  # promise to the customer, not an event
]

# IDs are read as strings on purpose. They are 32-character hex strings, and the files quote
# them inconsistently. An unquoted ID made only of digits and one "e" (for example
# "12e4...") would otherwise be parsed as a float in scientific notation.
orders = pd.read_csv(
    DATA_DIR / "olist_orders_dataset.csv",
    dtype={"order_id": str, "customer_id": str, "order_status": str},
    parse_dates=TIMESTAMP_COLS,
)
items = pd.read_csv(
    DATA_DIR / "olist_order_items_dataset.csv",
    dtype={"order_id": str, "product_id": str, "seller_id": str},
    parse_dates=["shipping_limit_date"],
)
payments = pd.read_csv(DATA_DIR / "olist_order_payments_dataset.csv", dtype={"order_id": str})
customers = pd.read_csv(
    DATA_DIR / "olist_customers_dataset.csv",
    dtype={"customer_id": str, "customer_unique_id": str, "customer_zip_code_prefix": str},
)


def section(title: str) -> None:
    print(f"\n=== {title} ===")


# %% [markdown]
# ## 1. Size, keys and date range

# %%
section("1. Size, keys and date range")
for name, df in [("orders", orders), ("items", items), ("payments", payments), ("customers", customers)]:
    print(f"{name:10s} rows={len(df):>7,}")
print("order_id unique in orders:", orders["order_id"].is_unique)
print("customer_id unique in customers:", customers["customer_id"].is_unique)
print("purchase range:", orders["order_purchase_timestamp"].min(), "to", orders["order_purchase_timestamp"].max())

# %% [markdown]
# ## 2. Status distribution

# %%
section("2. order_status distribution")
print(orders["order_status"].value_counts().to_string())

# %% [markdown]
# ## 3. Missing timestamps, overall and by status
#
# A missing timestamp means that event never happens in the replay. Cross-tabbing by status
# shows which statuses genuinely lack events and which rows look broken.

# %%
section("3a. null count per timestamp column")
print(orders[TIMESTAMP_COLS].isna().sum().to_string())

section("3b. null count per timestamp column, by status")
print(orders[TIMESTAMP_COLS[:4]].isna().groupby(orders["order_status"]).sum().to_string())

# %% [markdown]
# ## 4. Out-of-order timestamps
#
# Each pair should be in order (earlier <= later). Rows where it isn't are a data quality
# finding, and they matter for the replay: the event order on the compressed clock would
# not match the business order.

# %%
section("4. out-of-order timestamp pairs (only rows where both are present)")
PAIRS = [
    ("order_purchase_timestamp", "order_approved_at"),
    ("order_approved_at", "order_delivered_carrier_date"),
    ("order_delivered_carrier_date", "order_delivered_customer_date"),
    ("order_purchase_timestamp", "order_delivered_carrier_date"),
]
any_out_of_order = pd.Series(False, index=orders.index)
for earlier, later in PAIRS:
    bad = orders[earlier] > orders[later]  # NaT comparisons are False, so missing pairs are skipped
    any_out_of_order |= bad
    print(f"{earlier} > {later}: {bad.sum():,}")
print(f"orders with at least one out-of-order pair: {any_out_of_order.sum():,}")

# %% [markdown]
# ## 5. Items and sellers per order
#
# The SLA is the seller's `shipping_limit_date`. An order with several items can have
# several sellers and several deadlines, so we need to know how common that is.

# %%
section("5. items and sellers per order")
per_order = items.groupby("order_id").agg(
    n_items=("order_item_id", "count"),
    n_sellers=("seller_id", "nunique"),
    n_limits=("shipping_limit_date", "nunique"),
    first_limit=("shipping_limit_date", "min"),
    last_limit=("shipping_limit_date", "max"),
)
orders_without_items = ~orders["order_id"].isin(per_order.index)
print(f"orders with no items: {orders_without_items.sum():,}")
print("those orders by status:")
print(orders.loc[orders_without_items, "order_status"].value_counts().to_string())
print(f"orders with >1 item: {(per_order['n_items'] > 1).sum():,}")
print(f"orders with >1 seller: {(per_order['n_sellers'] > 1).sum():,}")
print(f"orders with >1 distinct shipping_limit_date: {(per_order['n_limits'] > 1).sum():,}")
several_limits = per_order[per_order["n_limits"] > 1]
spread = several_limits["last_limit"] - several_limits["first_limit"]
if len(spread):
    print("spread between earliest and latest limit, where they differ:")
    print(spread.describe().to_string())

# %% [markdown]
# ## 6. The SLA in the real data
#
# Order-level deadline = earliest `shipping_limit_date` across the order's items.
# Compare it with when the order was actually handed to the carrier.

# %%
section("6. shipping deadline vs actual hand-over")
o = orders.merge(per_order[["first_limit"]], left_on="order_id", right_index=True, how="left")

approved_to_limit = o["first_limit"] - o["order_approved_at"]
print("time from approval to earliest shipping limit:")
print(approved_to_limit.describe().to_string())
limit_before_approval = (approved_to_limit < pd.Timedelta(0)).sum()
print(f"limit earlier than approval (deadline already passed when paid): {limit_before_approval:,}")

shipped = o["order_delivered_carrier_date"].notna() & o["first_limit"].notna()
late = shipped & (o["order_delivered_carrier_date"] > o["first_limit"])
print(f"orders shipped with a deadline: {shipped.sum():,}")
print(f"of those, handed to carrier after the deadline: {late.sum():,} ({late.sum() / shipped.sum():.1%})")
lateness = (o.loc[late, "order_delivered_carrier_date"] - o.loc[late, "first_limit"])
print("how late, where late:")
print(lateness.describe().to_string())

# %% [markdown]
# ## 7. Candidates for genuinely stuck orders
#
# Paid (approved) but never handed to a carrier. Split by status, because some statuses
# (canceled, unavailable) explain why nothing shipped and others don't.

# %%
section("7. approved but never shipped, by status")
stuck_candidate = o["order_approved_at"].notna() & o["order_delivered_carrier_date"].isna()
print(f"total: {stuck_candidate.sum():,}")
print(o.loc[stuck_candidate, "order_status"].value_counts().to_string())

section("7b. shipped but no approval timestamp (SHIPPED with no PAYMENT_COMPLETED in the real data)")
shipped_no_payment = o["order_approved_at"].isna() & o["order_delivered_carrier_date"].notna()
print(f"total: {shipped_no_payment.sum():,}")
print(o.loc[shipped_no_payment, "order_status"].value_counts().to_string())

# %% [markdown]
# ## 8. Payments and customers
#
# `order_value` and `customer_state` are attributes on each event, so check the joins.

# %%
section("8. payments and customers")
pay_per_order = payments.groupby("order_id")["payment_value"].sum()
print(f"orders with no payment rows: {(~orders['order_id'].isin(pay_per_order.index)).sum():,}")
print(f"orders with >1 payment row: {(payments.groupby('order_id').size() > 1).sum():,}")
item_total = items.groupby("order_id")[["price", "freight_value"]].sum().sum(axis=1)
diff = (pay_per_order - item_total).dropna().abs()
print(f"orders where payment total differs from items+freight by more than 1.00: {(diff > 1).sum():,}")
unknown_customers = (~orders["customer_id"].isin(customers["customer_id"])).sum()
print(f"orders whose customer_id is missing from customers: {unknown_customers:,}")
print("orders by customer_state (top 5):")
print(orders.merge(customers, on="customer_id")["customer_state"].value_counts().head().to_string())

# %% [markdown]
# ## 9. Replay size
#
# One event per non-null timestamp (before any injected faults).

# %%
section("9. events the replay would emit (before faults)")
event_counts = orders[TIMESTAMP_COLS[:4]].notna().sum()
event_counts.index = ["ORDER_CREATED", "PAYMENT_COMPLETED", "SHIPPED", "DELIVERED"]
print(event_counts.to_string())
print(f"total: {event_counts.sum():,}")

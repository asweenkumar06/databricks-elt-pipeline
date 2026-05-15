"""
ELT Pipeline — Bronze → Silver → Gold
Mirrors Databricks PySpark / Spark SQL logic using Pandas for local/Streamlit execution.
In a real Databricks environment, each function maps 1:1 to a PySpark notebook.
"""

import pandas as pd
import numpy as np
import os
import time
from datetime import datetime

DATA_DIR = "data"


# ─────────────────────────────────────────────
# BRONZE LAYER — raw ingestion, no transforms
# ─────────────────────────────────────────────

def load_bronze():
    """Load raw CSV files — equivalent to Databricks Auto Loader / COPY INTO."""
    from data_generator import save_all
    paths = {
        "orders":    f"{DATA_DIR}/bronze_orders_raw.csv",
        "customers": f"{DATA_DIR}/bronze_customers_raw.csv",
        "products":  f"{DATA_DIR}/bronze_products_raw.csv",
    }
    if not all(os.path.exists(p) for p in paths.values()):
        save_all(DATA_DIR)

    orders    = pd.read_csv(paths["orders"])
    customers = pd.read_csv(paths["customers"])
    products  = pd.read_csv(paths["products"])

    # Bronze metadata
    bronze_meta = {
        "orders":    {"rows": len(orders),    "cols": len(orders.columns),    "loaded_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")},
        "customers": {"rows": len(customers), "cols": len(customers.columns), "loaded_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")},
        "products":  {"rows": len(products),  "cols": len(products.columns),  "loaded_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")},
    }
    return orders, customers, products, bronze_meta


# ─────────────────────────────────────────────
# DATA QUALITY CHECKS (Bronze → Silver gate)
# ─────────────────────────────────────────────

def run_dq_checks(orders):
    """
    Spark SQL equivalent:
        SELECT COUNT(*) FROM orders WHERE unit_price < 0
        SELECT COUNT(*) FROM orders WHERE order_id IS NULL
    """
    checks = []

    null_email   = orders["email"].isna().sum()
    null_phone   = orders["phone"].isna().sum()
    neg_price    = (orders["unit_price"] < 0).sum()
    dup_orders   = orders.duplicated(subset=["order_id"]).sum()
    future_dates = (pd.to_datetime(orders["order_date"], errors="coerce") > datetime.now()).sum()
    null_orders  = orders["order_id"].isna().sum()

    checks.append({"check": "Null email addresses",    "count": int(null_email),   "severity": "Warning",  "action": "Fill with unknown@email.com"})
    checks.append({"check": "Null phone numbers",      "count": int(null_phone),   "severity": "Warning",  "action": "Fill with 0000000000"})
    checks.append({"check": "Negative unit prices",    "count": int(neg_price),    "severity": "Critical", "action": "Drop rows"})
    checks.append({"check": "Duplicate order IDs",     "count": int(dup_orders),   "severity": "Critical", "action": "Deduplicate — keep first"})
    checks.append({"check": "Future order dates",      "count": int(future_dates), "severity": "Critical", "action": "Drop rows"})
    checks.append({"check": "Null order IDs",          "count": int(null_orders),  "severity": "Critical", "action": "Drop rows"})

    total_issues = null_email + null_phone + neg_price + dup_orders + future_dates + null_orders
    return pd.DataFrame(checks), int(total_issues)


# ─────────────────────────────────────────────
# SILVER LAYER — cleaned & transformed
# ─────────────────────────────────────────────

def transform_to_silver(orders, customers, products):
    """
    PySpark equivalent:
        df.dropDuplicates(["order_id"])
          .filter(col("unit_price") > 0)
          .withColumn("order_date", to_timestamp("order_date"))
          .fillna({"email": "unknown@email.com"})
    """
    t0 = time.time()

    # --- Orders Silver ---
    raw_count = len(orders)

    # 1. Drop duplicates
    orders_s = orders.drop_duplicates(subset=["order_id"])

    # 2. Drop negative prices
    orders_s = orders_s[orders_s["unit_price"] > 0]

    # 3. Drop future dates
    orders_s["order_date"] = pd.to_datetime(orders_s["order_date"], errors="coerce")
    orders_s = orders_s[orders_s["order_date"] <= datetime.now()]

    # 4. Fill nulls
    orders_s["email"] = orders_s["email"].fillna("unknown@email.com")
    orders_s["phone"] = orders_s["phone"].fillna("0000000000")

    # 5. Cast types
    orders_s["unit_price"]   = orders_s["unit_price"].astype(float)
    orders_s["quantity"]     = orders_s["quantity"].astype(int)
    orders_s["total_amount"] = (orders_s["unit_price"] * orders_s["quantity"]).round(2)

    # 6. Add derived columns (Spark SQL: CASE WHEN, date_trunc)
    orders_s["order_month"]  = orders_s["order_date"].dt.to_period("M").astype(str)
    orders_s["order_year"]   = orders_s["order_date"].dt.year
    orders_s["order_quarter"]= orders_s["order_date"].dt.quarter.apply(lambda x: f"Q{x}")
    orders_s["is_high_value"]= orders_s["total_amount"] > 5000

    # 7. Enrich with product category margin
    margin_map = {"Electronics": 0.15, "Clothing": 0.35, "Books": 0.40,
                  "Home & Kitchen": 0.25, "Sports": 0.30, "Toys": 0.28,
                  "Beauty": 0.45, "Automotive": 0.22}
    orders_s["margin_pct"]  = orders_s["category"].map(margin_map).fillna(0.20)
    orders_s["gross_profit"]= (orders_s["total_amount"] * orders_s["margin_pct"]).round(2)

    cleaned_count = len(orders_s)
    dropped       = raw_count - cleaned_count

    # --- Customers Silver ---
    customers_s = customers.drop_duplicates(subset=["customer_id"])
    customers_s["join_date"] = pd.to_datetime(customers_s["join_date"], errors="coerce")
    customers_s["days_since_join"] = (datetime.now() - customers_s["join_date"]).dt.days

    # --- Products Silver ---
    products_s = products[products["is_active"] == True].copy()
    products_s["price_band"] = pd.cut(
        products_s["base_price"],
        bins=[0, 500, 2000, 10000, 999999],
        labels=["Budget", "Mid-range", "Premium", "Luxury"]
    )

    elapsed = round(time.time() - t0, 2)
    silver_meta = {
        "orders":    {"raw_rows": raw_count,          "clean_rows": cleaned_count, "dropped": dropped},
        "customers": {"raw_rows": len(customers),     "clean_rows": len(customers_s), "dropped": len(customers) - len(customers_s)},
        "products":  {"raw_rows": len(products),      "clean_rows": len(products_s),  "dropped": len(products) - len(products_s)},
        "elapsed_sec": elapsed,
    }

    return orders_s, customers_s, products_s, silver_meta


# ─────────────────────────────────────────────
# GOLD LAYER — aggregated business KPIs
# ─────────────────────────────────────────────

def transform_to_gold(orders_s, customers_s, products_s):
    """
    Spark SQL equivalent:
        SELECT category, SUM(total_amount) AS revenue,
               COUNT(order_id) AS order_count,
               AVG(total_amount) AS avg_order_value
        FROM silver_orders
        GROUP BY category
    """
    t0 = time.time()

    # 1. Revenue by category
    gold_category = (
        orders_s.groupby("category")
        .agg(
            total_revenue=("total_amount", "sum"),
            total_orders=("order_id", "count"),
            avg_order_value=("total_amount", "mean"),
            total_profit=("gross_profit", "sum"),
            total_units=("quantity", "sum"),
        )
        .reset_index()
        .round(2)
        .sort_values("total_revenue", ascending=False)
    )
    gold_category["revenue_share_pct"] = (
        gold_category["total_revenue"] / gold_category["total_revenue"].sum() * 100
    ).round(1)

    # 2. Monthly revenue trend
    gold_monthly = (
        orders_s.groupby("order_month")
        .agg(
            revenue=("total_amount", "sum"),
            orders=("order_id", "count"),
            profit=("gross_profit", "sum"),
        )
        .reset_index()
        .sort_values("order_month")
        .round(2)
    )

    # 3. City-wise performance
    gold_city = (
        orders_s.groupby("city")
        .agg(
            revenue=("total_amount", "sum"),
            orders=("order_id", "count"),
            avg_order=("total_amount", "mean"),
            customers=("customer_id", "nunique"),
        )
        .reset_index()
        .round(2)
        .sort_values("revenue", ascending=False)
    )

    # 4. Payment method split
    gold_payment = (
        orders_s.groupby("payment_method")
        .agg(
            orders=("order_id", "count"),
            revenue=("total_amount", "sum"),
        )
        .reset_index()
        .round(2)
        .sort_values("revenue", ascending=False)
    )

    # 5. Order status funnel
    gold_status = (
        orders_s.groupby("order_status")
        .agg(orders=("order_id", "count"), revenue=("total_amount", "sum"))
        .reset_index()
        .round(2)
    )

    # 6. Top 10 customers by revenue (join Silver orders + customers)
    cust_revenue = (
        orders_s.groupby("customer_id")
        .agg(
            total_spent=("total_amount", "sum"),
            order_count=("order_id", "count"),
            avg_order=("total_amount", "mean"),
        )
        .reset_index()
        .sort_values("total_spent", ascending=False)
        .head(10)
        .round(2)
    )
    gold_top_customers = cust_revenue.merge(
        customers_s[["customer_id", "customer_name", "city", "loyalty_tier"]],
        on="customer_id", how="left"
    )

    # 7. Quarter-over-quarter summary
    gold_quarterly = (
        orders_s.groupby(["order_year", "order_quarter"])
        .agg(revenue=("total_amount", "sum"), orders=("order_id", "count"))
        .reset_index()
        .round(2)
    )
    gold_quarterly["period"] = gold_quarterly["order_year"].astype(str) + " " + gold_quarterly["order_quarter"]

    elapsed = round(time.time() - t0, 2)
    gold_meta = {
        "categories": len(gold_category),
        "months":     len(gold_monthly),
        "cities":     len(gold_city),
        "elapsed_sec": elapsed,
        "total_revenue": round(float(orders_s["total_amount"].sum()), 2),
        "total_orders":  len(orders_s),
        "total_profit":  round(float(orders_s["gross_profit"].sum()), 2),
    }

    return gold_category, gold_monthly, gold_city, gold_payment, gold_status, gold_top_customers, gold_quarterly, gold_meta


def run_full_pipeline():
    """Run complete Bronze → Silver → Gold pipeline. Called by Streamlit app."""
    orders_b, customers_b, products_b, bronze_meta = load_bronze()
    dq_df, dq_issues = run_dq_checks(orders_b)
    orders_s, customers_s, products_s, silver_meta = transform_to_silver(orders_b, customers_b, products_b)
    gold_category, gold_monthly, gold_city, gold_payment, gold_status, gold_top_customers, gold_quarterly, gold_meta = transform_to_gold(orders_s, customers_s, products_s)

    return {
        "bronze": {"orders": orders_b, "customers": customers_b, "products": products_b, "meta": bronze_meta},
        "dq":     {"report": dq_df, "total_issues": dq_issues},
        "silver": {"orders": orders_s, "customers": customers_s, "products": products_s, "meta": silver_meta},
        "gold":   {
            "category": gold_category, "monthly": gold_monthly,
            "city": gold_city, "payment": gold_payment,
            "status": gold_status, "top_customers": gold_top_customers,
            "quarterly": gold_quarterly, "meta": gold_meta,
        },
    }

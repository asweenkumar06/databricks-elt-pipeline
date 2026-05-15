import pandas as pd
import numpy as np
import os
import json
from datetime import datetime, timedelta

np.random.seed(42)

CATEGORIES = ["Electronics", "Clothing", "Books", "Home & Kitchen", "Sports", "Toys", "Beauty", "Automotive"]
CITIES = ["Jaipur", "Jodhpur", "Kota", "Udaipur", "Ajmer", "Bikaner", "Alwar", "Sikar", "Bhiwadi", "Chittorgarh"]
STATES = ["Rajasthan"] * 10
PAYMENT_METHODS = ["Credit Card", "Debit Card", "UPI", "Net Banking", "Cash on Delivery"]
STATUS_LIST = ["delivered", "shipped", "processing", "cancelled", "returned"]
STATUS_WEIGHTS = [0.65, 0.15, 0.08, 0.07, 0.05]

PRODUCT_NAMES = {
    "Electronics":    ["Smartphone X12", "Laptop Pro", "Wireless Earbuds", "Smart Watch", "Tablet Z9", "LED TV 42\"", "Bluetooth Speaker"],
    "Clothing":       ["Cotton Kurta", "Denim Jeans", "Formal Shirt", "Saree", "Sports T-Shirt", "Woolen Jacket"],
    "Books":          ["Data Science Handbook", "Python Crash Course", "Atomic Habits", "Rich Dad Poor Dad", "Clean Code"],
    "Home & Kitchen": ["Pressure Cooker", "Air Fryer", "Water Purifier", "Mixer Grinder", "Induction Cooktop"],
    "Sports":         ["Cricket Bat", "Football", "Yoga Mat", "Dumbbells Set", "Badminton Racket"],
    "Toys":           ["LEGO Set", "RC Car", "Board Game", "Puzzle 1000pc", "Action Figure"],
    "Beauty":         ["Face Serum", "Sunscreen SPF50", "Lipstick Set", "Hair Oil", "Moisturizer"],
    "Automotive":     ["Car Cover", "Dash Cam", "Seat Covers", "Car Vacuum", "Phone Mount"],
}

PRICE_RANGES = {
    "Electronics": (2000, 80000), "Clothing": (300, 5000), "Books": (200, 2000),
    "Home & Kitchen": (500, 15000), "Sports": (300, 8000), "Toys": (200, 5000),
    "Beauty": (150, 3000), "Automotive": (300, 10000),
}


def random_date(start_days_ago=365, end_days_ago=0):
    base = datetime.now() - timedelta(days=start_days_ago)
    delta = timedelta(days=np.random.randint(0, start_days_ago - end_days_ago))
    return (base + delta).strftime("%Y-%m-%d %H:%M:%S")


def generate_raw_orders(n=2000):
    """Bronze layer — raw, messy, as-is from source system."""
    rows = []
    for i in range(n):
        cat = np.random.choice(CATEGORIES)
        product = np.random.choice(PRODUCT_NAMES[cat])
        lo, hi = PRICE_RANGES[cat]
        price = round(np.random.uniform(lo, hi), 2)
        qty = int(np.random.choice([1, 1, 1, 2, 2, 3], p=[0.4, 0.2, 0.1, 0.15, 0.1, 0.05]))
        city = np.random.choice(CITIES)
        status = np.random.choice(STATUS_LIST, p=STATUS_WEIGHTS)

        # Inject data quality issues for realism
        inject_null_email   = np.random.random() < 0.06
        inject_null_phone   = np.random.random() < 0.04
        inject_dup          = np.random.random() < 0.03
        inject_bad_price    = np.random.random() < 0.02
        inject_future_date  = np.random.random() < 0.01

        order_date = "2099-01-01 00:00:00" if inject_future_date else random_date(365)
        actual_price = -abs(price) if inject_bad_price else price

        row = {
            "order_id":       f"ORD-{100000 + i}",
            "customer_id":    f"CUST-{np.random.randint(1000, 9999)}",
            "customer_name":  f"Customer_{np.random.randint(1000, 9999)}",
            "email":          None if inject_null_email else f"user{np.random.randint(100,999)}@email.com",
            "phone":          None if inject_null_phone else f"9{np.random.randint(100000000, 999999999)}",
            "product_name":   product,
            "category":       cat,
            "unit_price":     actual_price,
            "quantity":       qty,
            "total_amount":   round(actual_price * qty, 2),
            "payment_method": np.random.choice(PAYMENT_METHODS),
            "order_status":   status,
            "city":           city,
            "state":          "Rajasthan",
            "order_date":     order_date,
            "ingested_at":    datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        rows.append(row)
        if inject_dup:
            rows.append(row.copy())  # duplicate row

    return pd.DataFrame(rows)


def generate_customers(n=500):
    rows = []
    for i in range(n):
        city = np.random.choice(CITIES)
        join_date = random_date(730)
        rows.append({
            "customer_id":   f"CUST-{1000 + i}",
            "customer_name": f"Customer_{1000 + i}",
            "email":         f"user{1000+i}@email.com",
            "phone":         f"9{np.random.randint(100000000,999999999)}",
            "city":          city,
            "state":         "Rajasthan",
            "join_date":     join_date,
            "loyalty_tier":  np.random.choice(["Bronze", "Silver", "Gold", "Platinum"],
                                               p=[0.5, 0.3, 0.15, 0.05]),
        })
    return pd.DataFrame(rows)


def generate_products():
    rows = []
    pid = 1
    for cat, products in PRODUCT_NAMES.items():
        lo, hi = PRICE_RANGES[cat]
        for p in products:
            rows.append({
                "product_id":   f"PROD-{pid:04d}",
                "product_name": p,
                "category":     cat,
                "base_price":   round(np.random.uniform(lo, hi), 2),
                "stock_qty":    np.random.randint(10, 500),
                "supplier":     f"Supplier_{np.random.randint(1, 20)}",
                "is_active":    np.random.choice([True, True, True, False]),
            })
            pid += 1
    return pd.DataFrame(rows)


def save_all(out_dir="data"):
    os.makedirs(out_dir, exist_ok=True)
    orders   = generate_raw_orders(2000)
    customers = generate_customers(500)
    products  = generate_products()

    orders.to_csv(f"{out_dir}/bronze_orders_raw.csv",     index=False)
    customers.to_csv(f"{out_dir}/bronze_customers_raw.csv", index=False)
    products.to_csv(f"{out_dir}/bronze_products_raw.csv",   index=False)

    print(f"[data_generator] Bronze layer saved:")
    print(f"  orders:    {len(orders)} rows (incl. duplicates & nulls)")
    print(f"  customers: {len(customers)} rows")
    print(f"  products:  {len(products)} rows")
    return orders, customers, products


if __name__ == "__main__":
    save_all()

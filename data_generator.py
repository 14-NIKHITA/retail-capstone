# Databricks notebook source
# MAGIC %run ./config

# COMMAND ----------

import csv
import random
import json
import os
from datetime import datetime

random.seed(42)

# =============================
# CONFIG VALUES FROM YOUR CONFIG
# =============================

raw_path = PROJECT_CONFIG["storage"]["landing_path"]

run_date = datetime.now().strftime("%Y-%m-%d")
run_mode = PROJECT_CONFIG["run_mode"]

num_products = 100
num_customers = 500
num_orders = 1000
dirty_data_ratio = 0.05

orders_dir = PROJECT_CONFIG["sources"]["orders"]["landing_path"]
products_dir = PROJECT_CONFIG["sources"]["products"]["landing_path"]
customers_dir = PROJECT_CONFIG["sources"]["customers"]["landing_path"]
exchange_dir = PROJECT_CONFIG["sources"]["exchange_rates"]["landing_path"]

os.makedirs(orders_dir, exist_ok=True)
os.makedirs(products_dir, exist_ok=True)
os.makedirs(customers_dir, exist_ok=True)
os.makedirs(exchange_dir, exist_ok=True)

run_ts = run_date.replace("-", "")

# =============================
# MASTER DATA
# =============================

cities = [
    ("Chennai", "TN"),
    ("Bangalore", "KA"),
    ("Hyderabad", "TS"),
    ("Mumbai", "MH"),
    ("Delhi", "DL"),
    ("Pune", "MH"),
    ("Kochi", "KL")
]

categories = {
    "Electronics": ["Smartphones", "Laptops", "Headphones"],
    "Apparel": ["Mens Wear", "Womens Wear", "Footwear"],
    "Home": ["Cookware", "Furniture", "Appliances"],
    "Sports": ["Fitness", "Outdoor", "Team Sports"],
    "Grocery": ["Beverages", "Snacks", "Staples"]
}

brands = ["Zentra", "Northwind", "Bluepeak", "Veloria", "Crestline", "Pixelhive"]
store_codes = [f"ST{n:03d}" for n in range(1, 11)]

# =============================
# COMMON FUNCTIONS
# =============================

def maybe(probability):
    return random.random() < probability


def write_csv(rows, header, file_path):
    with open(file_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(header)
        writer.writerows(rows)

    print(f"written {len(rows)} rows to {file_path}")


def existing_ids(folder_path, id_column_index):
    ids = []

    if not os.path.exists(folder_path):
        return ids

    for file_name in os.listdir(folder_path):
        if file_name.endswith(".csv"):
            file_path = f"{folder_path}/{file_name}"

            with open(file_path, "r", encoding="utf-8") as file:
                reader = csv.reader(file)
                next(reader, None)

                for row in reader:
                    if len(row) > id_column_index and row[id_column_index]:
                        ids.append(row[id_column_index])

    return ids

# =============================
# PRODUCTS
# =============================

def generate_products():
    rows = []

    for product_id in range(1, num_products + 1):
        category = random.choice(list(categories.keys()))
        sub_category = random.choice(categories[category])
        brand = random.choice(brands)

        cost_price = round(random.uniform(50, 50000), 2)

        if maybe(dirty_data_ratio):
            category = category.lower()

        if maybe(dirty_data_ratio):
            brand = ""

        if maybe(dirty_data_ratio):
            cost_price = random.choice(["", "-100", f"${cost_price}"])

        rows.append([
            str(product_id),
            f"{brand} {sub_category} {product_id}",
            category,
            sub_category,
            brand,
            str(cost_price),
            run_date
        ])

    duplicate_count = max(1, int(num_products * 0.02))
    rows.extend(random.sample(rows, duplicate_count))

    file_path = f"{products_dir}/products_{run_ts}.csv"

    write_csv(
        rows,
        ["ProductID", "ProductName", "Category", "SubCategory", "Brand", "CostPrice", "SnapshotDate"],
        file_path
    )

# =============================
# CUSTOMERS
# =============================

def generate_customers_initial():
    rows = []

    for customer_id in range(1, num_customers + 1):
        city, state = random.choice(cities)

        first_name = f"FirstName{customer_id}"
        last_name = f"LastName{customer_id}"
        email = f"customer{customer_id}@example.com"
        phone = f"98765{random.randint(10000, 99999)}"

        if maybe(dirty_data_ratio):
            email = ""

        if maybe(dirty_data_ratio):
            phone = ""

        if maybe(dirty_data_ratio):
            city = ""

        if maybe(dirty_data_ratio):
            state = state.lower()

        rows.append([
            str(customer_id),
            first_name,
            last_name,
            email,
            phone,
            city,
            state,
            f"{run_date} 10:00:00"
        ])

    duplicate_count = max(1, int(num_customers * 0.01))
    rows.extend(random.sample(rows, duplicate_count))

    file_path = f"{customers_dir}/customers_full_{run_ts}.csv"

    write_csv(
        rows,
        ["CustomerID", "FirstName", "LastName", "Email", "Phone", "City", "State", "UpdatedAt"],
        file_path
    )


def generate_customers_incremental():
    existing_customer_ids = existing_ids(customers_dir, 0)

    if not existing_customer_ids:
        generate_customers_initial()
        return

    rows = []

    update_count = min(25, len(existing_customer_ids))
    update_ids = random.sample(existing_customer_ids, update_count)

    for customer_id in update_ids:
        city, state = random.choice(cities)

        rows.append([
            customer_id,
            f"FirstName{customer_id}",
            f"LastName{customer_id}",
            f"customer{customer_id}@example.com",
            f"98765{random.randint(10000, 99999)}",
            city,
            state,
            f"{run_date} 12:00:00"
        ])

    max_customer_id = max([int(x) for x in existing_customer_ids if str(x).isdigit()])

    for i in range(1, 16):
        customer_id = max_customer_id + i
        city, state = random.choice(cities)

        rows.append([
            str(customer_id),
            f"FirstName{customer_id}",
            f"LastName{customer_id}",
            f"customer{customer_id}@example.com",
            f"98765{random.randint(10000, 99999)}",
            city,
            state,
            f"{run_date} 12:00:00"
        ])

    file_path = f"{customers_dir}/customers_incremental_{run_ts}.csv"

    write_csv(
        rows,
        ["CustomerID", "FirstName", "LastName", "Email", "Phone", "City", "State", "UpdatedAt"],
        file_path
    )

# =============================
# ORDERS
# =============================

def generate_orders():
    product_ids = existing_ids(products_dir, 0)
    customer_ids = existing_ids(customers_dir, 0)

    if not product_ids:
        product_ids = [str(i) for i in range(1, num_products + 1)]

    if not customer_ids:
        customer_ids = [str(i) for i in range(1, num_customers + 1)]

    existing_order_ids = existing_ids(orders_dir, 0)

    start_order_id = max(
        [int(x) for x in existing_order_ids if str(x).isdigit()],
        default=100000
    ) + 1

    rows = []

    for i in range(num_orders):
        order_id = start_order_id + i
        customer_id = random.choice(customer_ids)
        product_id = random.choice(product_ids)
        quantity = random.randint(1, 8)
        unit_price = round(random.uniform(50, 50000), 2)
        store_code = random.choice(store_codes)

        if maybe(dirty_data_ratio):
            customer_id = str(int(max(customer_ids, key=int)) + random.randint(1000, 9999))

        if maybe(dirty_data_ratio):
            product_id = str(int(max(product_ids, key=int)) + random.randint(1000, 9999))

        if maybe(dirty_data_ratio):
            quantity = random.choice([0, -1, ""])

        if maybe(dirty_data_ratio):
            unit_price = random.choice(["", "-100"])

        if maybe(dirty_data_ratio):
            store_code = ""

        rows.append([
            str(order_id),
            str(customer_id),
            str(product_id),
            run_date,
            str(quantity),
            str(unit_price),
            store_code
        ])

    duplicate_count = max(1, int(num_orders * 0.02))
    rows.extend(random.sample(rows, duplicate_count))

    file_path = f"{orders_dir}/orders_{run_ts}.csv"

    write_csv(
        rows,
        ["OrderID", "CustomerID", "ProductID", "OrderDate", "Quantity", "UnitPrice", "StoreCode"],
        file_path
    )

# =============================
# EXCHANGE RATES JSON
# =============================

def generate_exchange_rates():
    payload = {
        "asOfDate": run_date,
        "base": {
            "currencyCode": "USD",
            "region": "Global"
        },
        "rateGroups": [
            {
                "region": "Asia",
                "rates": [
                    {"targetCurrency": "INR", "rate": 83.25},
                    {"targetCurrency": "JPY", "rate": 157.50},
                    {"targetCurrency": "SGD", "rate": 1.35}
                ]
            },
            {
                "region": "Europe",
                "rates": [
                    {"targetCurrency": "EUR", "rate": 0.92},
                    {"targetCurrency": "GBP", "rate": 0.79}
                ]
            },
            {
                "region": "MiddleEast",
                "rates": [
                    {"targetCurrency": "AED", "rate": 3.67}
                ]
            }
        ]
    }

    file_path = f"{exchange_dir}/exchange_rates_{run_ts}.json"

    with open(file_path, "w", encoding="utf-8") as file:
        json.dump(payload, file, indent=2)

    print(f"written json to {file_path}")

# =============================
# EXECUTION
# =============================

print("DATA GENERATOR STARTED")
print(f"Run Date : {run_date}")
print(f"Run Mode : {run_mode}")
print(f"Landing Path : {raw_path}")

if run_mode == "initial_seed":
    generate_products()
    generate_customers_initial()
    generate_orders()
    generate_exchange_rates()

elif run_mode == "daily_incremental":
    generate_customers_incremental()
    generate_orders()
    generate_exchange_rates()

else:
    raise ValueError("run_mode should be initial_seed or daily_incremental")

print("DATA GENERATION COMPLETED SUCCESSFULLY")
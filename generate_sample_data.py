"""
generate_sample_data.py
-----------------------
Run this script ONCE to create a sample orders CSV and upload it to your S3 bucket.
This simulates the raw data your e-commerce website would drop into S3 each night.

Usage:
    python generate_sample_data.py --bucket your-bucket-name --date 2024-01-15
"""

import argparse
import boto3
import csv
import io
import random
from datetime import datetime, timedelta

PRODUCTS = [
    ("PROD001", "Wireless Headphones", 89.99),
    ("PROD002", "USB-C Hub", 34.99),
    ("PROD003", "Mechanical Keyboard", 129.99),
    ("PROD004", "Webcam HD", 59.99),
    ("PROD005", "Monitor Stand", 45.00),
    ("PROD006", "Mouse Pad XL", 19.99),
    ("PROD007", "Laptop Stand", 39.99),
    ("PROD008", "LED Desk Lamp", 29.99),
    ("PROD009", "Cable Management Kit", 14.99),
    ("PROD010", "Screen Cleaner Kit", 9.99),
]

CUSTOMERS = [
    ("C001", "Alice Johnson"),
    ("C002", "Bob Smith"),
    ("C003", "Carol White"),
    ("C004", "David Brown"),
    ("C005", "Eve Davis"),
    ("C006", "Frank Miller"),
    ("C007", "Grace Wilson"),
    ("C008", "Henry Moore"),
    ("C009", "Iris Taylor"),
    ("C010", "Jack Anderson"),
    ("C011", "Karen Thomas"),
    ("C012", None),           # Simulates a missing customer name (dirty data)
    ("C013", "Mike Jackson"),
    ("C014", "Nancy White"),
]

STATUSES = ["completed", "completed", "completed", "pending", "refunded"]


def generate_orders(date_str: str, num_orders: int = 120) -> list[dict]:
    """Generate a list of fake orders for a given date."""
    random.seed(42)
    base_date = datetime.strptime(date_str, "%Y-%m-%d")
    orders = []

    for i in range(1, num_orders + 1):
        product = random.choice(PRODUCTS)
        customer = random.choice(CUSTOMERS)
        quantity = random.randint(1, 4)
        unit_price = product[2]

        # Introduce some dirty data for realism
        price_str = f"${unit_price:.2f}" if random.random() < 0.2 else str(unit_price)

        order_time = base_date + timedelta(
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59)
        )

        orders.append({
            "order_id": f"ORD-{date_str.replace('-', '')}-{i:04d}",
            "customer_id": customer[0],
            "customer_name": customer[1],          # May be None (dirty)
            "product_id": product[0],
            "product_name": product[1],
            "quantity": quantity,
            "unit_price": price_str,               # May have $ prefix (dirty)
            "order_status": random.choice(STATUSES),
            "order_timestamp": order_time.isoformat(),
        })

    # Add a duplicate row to simulate dirty data
    orders.append(orders[5].copy())

    return orders


def upload_to_s3(orders: list[dict], bucket: str, date_str: str):
    """Write orders to CSV in memory and upload to S3."""
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=orders[0].keys())
    writer.writeheader()
    writer.writerows(orders)

    s3 = boto3.client("s3")
    key = f"raw/orders/date={date_str}/orders.csv"
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=buffer.getvalue().encode("utf-8"),
        ContentType="text/csv",
    )
    print(f"✅ Uploaded {len(orders)} orders to s3://{bucket}/{key}")


def save_locally(orders: list[dict], date_str: str):
    """Save orders CSV locally for testing without S3."""
    filename = f"sample_orders_{date_str}.csv"
    with open(filename, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=orders[0].keys())
        writer.writeheader()
        writer.writerows(orders)
    print(f"✅ Saved {len(orders)} orders to {filename}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate sample e-commerce order data")
    parser.add_argument("--bucket", type=str, help="S3 bucket name (omit to save locally)")
    parser.add_argument("--date", type=str, default=datetime.today().strftime("%Y-%m-%d"),
                        help="Date for the orders (YYYY-MM-DD)")
    args = parser.parse_args()

    orders = generate_orders(args.date)
    print(f"Generated {len(orders)} orders for {args.date}")

    if args.bucket:
        upload_to_s3(orders, args.bucket, args.date)
    else:
        save_locally(orders, args.date)

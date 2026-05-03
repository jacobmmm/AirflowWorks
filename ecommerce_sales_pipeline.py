"""
ecommerce_sales_pipeline.py
----------------------------
Airflow DAG: E-Commerce Daily Sales Pipeline

This DAG runs every night and orchestrates the following tasks:

    Task 1 (fetch_from_s3)     : Download raw orders CSV from S3
    Task 2 (clean_data)        : Clean & validate data using Pandas
    Task 3 (analyse_data)      : Calculate business KPIs using Pandas
    Task 4 (load_to_redshift)  : Load cleaned orders + summary into Redshift
    Task 5 (verify_redshift)   : Query Redshift to confirm data landed correctly

Pipeline flow:
    fetch_from_s3 >> clean_data >> analyse_data >> load_to_redshift >> verify_redshift

Setup requirements:
    1. Airflow connections configured (see README.md):
          - aws_default        : AWS credentials for S3 access
          - redshift_default   : Redshift connection details
    2. Airflow Variables configured:
          - s3_bucket_name     : Name of your S3 bucket
          - redshift_schema    : Target Redshift schema (e.g. "ecommerce")
    3. Run redshift_setup.sql once to create target tables
    4. Run generate_sample_data.py to upload test data to S3
"""

import json
import logging
from datetime import datetime, timedelta

import pandas as pd
from io import StringIO

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook

# ---------------------------------------------------------------
# Logger
# ---------------------------------------------------------------
log = logging.getLogger(__name__)


# ---------------------------------------------------------------
# DAG-level configuration
# ---------------------------------------------------------------
S3_BUCKET       = Variable.get("s3_bucket_name", default_var="my-ecommerce-bucket")
REDSHIFT_SCHEMA = Variable.get("redshift_schema",  default_var="ecommerce")
ORDERS_TABLE    = f"{REDSHIFT_SCHEMA}.daily_orders"
SUMMARY_TABLE   = f"{REDSHIFT_SCHEMA}.daily_summary"

# S3 key template — uses Airflow's logical date for daily partitioning
# e.g. raw/orders/date=2024-01-15/orders.csv
S3_KEY_TEMPLATE = "raw/orders/date={date}/orders.csv"

# XCom keys used to pass data between tasks
XCOM_RAW_CSV       = "raw_csv_content"
XCOM_CLEANED_JSON  = "cleaned_orders_json"
XCOM_SUMMARY_JSON  = "summary_json"


# ---------------------------------------------------------------
# Default DAG arguments
# ---------------------------------------------------------------
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,                      # Each run is independent
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,                                  # Retry twice on failure
    "retry_delay": timedelta(minutes=5),           # Wait 5 mins between retries
}


# ================================================================
# TASK 1: Fetch raw CSV from S3
# ================================================================
def fetch_from_s3(ds: str, **context) -> str:
    """
    Downloads the raw orders CSV file from S3 for the current DAG run date.

    - Uses Airflow's S3Hook which reads credentials from the 'aws_default' connection
    - Passes the raw CSV content to the next task via XCom
    - ds is Airflow's built-in variable for the DAG run date (YYYY-MM-DD)
    """
    log.info(f"📥 Fetching raw orders for date: {ds}")

    s3_key = S3_KEY_TEMPLATE.format(date=ds)
    log.info(f"   S3 path: s3://{S3_BUCKET}/{s3_key}")

    # S3Hook connects using the 'aws_default' Airflow connection
    hook = S3Hook(aws_conn_id="aws_default")

    # Check the file actually exists before trying to read it
    if not hook.check_for_key(s3_key, bucket_name=S3_BUCKET):
        raise FileNotFoundError(
            f"❌ No orders file found at s3://{S3_BUCKET}/{s3_key}\n"
            f"   Run generate_sample_data.py --bucket {S3_BUCKET} --date {ds} to create it."
        )

    # Download file content as a string
    s3_object = hook.get_key(s3_key, bucket_name=S3_BUCKET)
    csv_content = s3_object.get()["Body"].read().decode("utf-8")

    row_count = csv_content.count("\n")  # Quick line count estimate
    log.info(f"✅ Downloaded ~{row_count} rows from S3")

    # Push raw CSV string to XCom so Task 2 can access it
    context["ti"].xcom_push(key=XCOM_RAW_CSV, value=csv_content)

    return f"Fetched {row_count} rows from s3://{S3_BUCKET}/{s3_key}"


# ================================================================
# TASK 2: Clean and validate the data using Pandas
# ================================================================
def clean_data(**context) -> str:
    """
    Reads the raw CSV from XCom, loads it into a Pandas DataFrame,
    and applies a series of cleaning and validation steps.

    Cleaning steps:
        1. Remove duplicate order rows
        2. Fill missing customer names with 'Unknown Customer'
        3. Strip dollar signs from unit_price and convert to float
        4. Drop rows where order_id or product_id is missing
        5. Calculate total_price = quantity * unit_price
        6. Parse order_timestamp into datetime and extract order_date
        7. Normalise order_status to lowercase

    Passes cleaned data as JSON to Task 3 via XCom.
    """
    log.info("🧹 Starting data cleaning...")

    # Pull raw CSV string from the previous task via XCom
    ti = context["ti"]
    csv_content = ti.xcom_pull(key=XCOM_RAW_CSV, task_ids="fetch_from_s3")

    # Load into Pandas DataFrame
    df = pd.read_csv(StringIO(csv_content))
    initial_rows = len(df)
    log.info(f"   Loaded {initial_rows} rows into DataFrame")
    log.info(f"   Columns: {list(df.columns)}")

    # ------ Step 1: Remove duplicates ------
    df = df.drop_duplicates(subset=["order_id"])
    dupes_removed = initial_rows - len(df)
    log.info(f"   Removed {dupes_removed} duplicate rows")

    # ------ Step 2: Fill missing customer names ------
    missing_names = df["customer_name"].isna().sum()
    df["customer_name"] = df["customer_name"].fillna("Unknown Customer")
    log.info(f"   Filled {missing_names} missing customer names")

    # ------ Step 3: Clean unit_price (strip $ and convert to float) ------
    df["unit_price"] = (
        df["unit_price"]
        .astype(str)
        .str.replace(r"[^\d.]", "", regex=True)  # Remove anything that isn't a digit or dot
        .astype(float)
    )
    log.info("   Cleaned unit_price column (removed $ symbols)")

    # ------ Step 4: Drop rows missing critical fields ------
    before_drop = len(df)
    df = df.dropna(subset=["order_id", "product_id"])
    dropped = before_drop - len(df)
    if dropped > 0:
        log.warning(f"   ⚠️  Dropped {dropped} rows with missing order_id or product_id")

    # ------ Step 5: Calculate total_price ------
    df["total_price"] = (df["quantity"] * df["unit_price"]).round(2)
    log.info("   Calculated total_price = quantity * unit_price")

    # ------ Step 6: Parse timestamps and extract order_date ------
    df["order_timestamp"] = pd.to_datetime(df["order_timestamp"])
    df["order_date"]      = df["order_timestamp"].dt.date.astype(str)
    log.info("   Parsed order_timestamp and extracted order_date")

    # ------ Step 7: Normalise order_status ------
    df["order_status"] = df["order_status"].str.strip().str.lower()

    final_rows = len(df)
    log.info(f"✅ Cleaning complete. {initial_rows} → {final_rows} rows")

    # Push cleaned DataFrame as JSON to XCom for Task 3
    ti.xcom_push(key=XCOM_CLEANED_JSON, value=df.to_json(orient="records", date_format="iso"))

    return f"Cleaned data: {initial_rows} → {final_rows} rows"


# ================================================================
# TASK 3: Analyse the data and calculate business KPIs
# ================================================================
def analyse_data(**context) -> str:
    """
    Reads the cleaned DataFrame from XCom and calculates daily business KPIs.

    Metrics calculated:
        - Total orders and breakdown by status
        - Total revenue and completed-only revenue
        - Average order value (completed orders only)
        - Number of unique customers
        - Best selling product by units sold

    Passes summary stats as JSON to Task 4 via XCom.
    """
    log.info("📊 Starting data analysis...")

    ti = context["ti"]
    cleaned_json = ti.xcom_pull(key=XCOM_CLEANED_JSON, task_ids="clean_data")
    df = pd.read_json(StringIO(cleaned_json), orient="records")

    # Convert order_date back to string (JSON serialisation can alter it)
    df["order_date"] = pd.to_datetime(df["order_date"]).dt.date.astype(str)

    # Use the most common date in this batch as the summary date
    summary_date = df["order_date"].mode()[0]
    log.info(f"   Analysing orders for date: {summary_date}")

    # ------ Order counts by status ------
    status_counts = df["order_status"].value_counts().to_dict()
    total_orders     = len(df)
    completed_orders = status_counts.get("completed", 0)
    pending_orders   = status_counts.get("pending", 0)
    refunded_orders  = status_counts.get("refunded", 0)

    log.info(f"   Total orders    : {total_orders}")
    log.info(f"   Completed       : {completed_orders}")
    log.info(f"   Pending         : {pending_orders}")
    log.info(f"   Refunded        : {refunded_orders}")

    # ------ Revenue calculations ------
    total_revenue     = round(df["total_price"].sum(), 2)
    completed_df      = df[df["order_status"] == "completed"]
    completed_revenue = round(completed_df["total_price"].sum(), 2)
    avg_order_value   = round(
        completed_df["total_price"].mean() if len(completed_df) > 0 else 0.0, 2
    )

    log.info(f"   Total revenue    : ${total_revenue:,.2f}")
    log.info(f"   Completed revenue: ${completed_revenue:,.2f}")
    log.info(f"   Avg order value  : ${avg_order_value:,.2f}")

    # ------ Unique customers ------
    unique_customers = df["customer_id"].nunique()
    log.info(f"   Unique customers : {unique_customers}")

    # ------ Best selling product by units ------
    product_sales     = df.groupby("product_name")["quantity"].sum()
    best_product      = product_sales.idxmax()
    best_product_units = int(product_sales.max())
    log.info(f"   Best seller      : {best_product} ({best_product_units} units)")

    # Assemble summary dictionary
    summary = {
        "summary_date":         summary_date,
        "total_orders":         total_orders,
        "completed_orders":     completed_orders,
        "pending_orders":       pending_orders,
        "refunded_orders":      refunded_orders,
        "total_revenue":        total_revenue,
        "completed_revenue":    completed_revenue,
        "average_order_value":  avg_order_value,
        "unique_customers":     unique_customers,
        "best_selling_product": best_product,
        "top_product_units":    best_product_units,
    }

    log.info(f"✅ Analysis complete: {json.dumps(summary, indent=2)}")

    # Push summary to XCom for Task 4
    ti.xcom_push(key=XCOM_SUMMARY_JSON, value=json.dumps(summary))

    return f"Analysis complete for {summary_date}: ${total_revenue:,.2f} revenue across {total_orders} orders"


# ================================================================
# TASK 4: Load cleaned data and summary into Redshift
# ================================================================
def load_to_redshift(**context) -> str:
    """
    Loads two datasets into Redshift:
        1. Cleaned individual orders → ecommerce.daily_orders
        2. Aggregated summary stats  → ecommerce.daily_summary

    Uses upsert logic (DELETE + INSERT) so the DAG can be safely re-run
    without creating duplicate rows.
    """
    log.info("🚀 Starting Redshift load...")

    ti = context["ti"]

    # Pull both datasets from XCom
    cleaned_json = ti.xcom_pull(key=XCOM_CLEANED_JSON, task_ids="clean_data")
    summary_json = ti.xcom_pull(key=XCOM_SUMMARY_JSON, task_ids="analyse_data")

    orders_df = pd.read_json(StringIO(cleaned_json), orient="records")
    summary   = json.loads(summary_json)
    load_date = summary["summary_date"]

    log.info(f"   Loading {len(orders_df)} order rows for {load_date}")

    # Connect to Redshift using the 'redshift_default' Airflow connection
    hook = RedshiftSQLHook(redshift_conn_id="redshift_default")

    # ---- Upsert daily_orders ----
    # Delete any existing rows for this date first (safe re-run)
    log.info(f"   Deleting existing rows in {ORDERS_TABLE} for {load_date}...")
    hook.run(f"DELETE FROM {ORDERS_TABLE} WHERE order_date = '{load_date}';")

    # Build INSERT statement from the DataFrame rows
    orders_df["order_timestamp"] = pd.to_datetime(orders_df["order_timestamp"])
    value_rows = []
    for _, row in orders_df.iterrows():
        value_rows.append(
            f"('{row['order_id']}', '{row['customer_id']}', "
            f"'{row['customer_name'].replace(chr(39), chr(39)*2)}', "  # Escape single quotes
            f"'{row['product_id']}', "
            f"'{row['product_name'].replace(chr(39), chr(39)*2)}', "
            f"{int(row['quantity'])}, {float(row['unit_price'])}, {float(row['total_price'])}, "
            f"'{row['order_status']}', '{row['order_timestamp']}', '{row['order_date']}')"
        )

    if value_rows:
        insert_orders_sql = f"""
            INSERT INTO {ORDERS_TABLE}
                (order_id, customer_id, customer_name, product_id, product_name,
                 quantity, unit_price, total_price, order_status, order_timestamp, order_date)
            VALUES {', '.join(value_rows)};
        """
        hook.run(insert_orders_sql)
        log.info(f"   ✅ Inserted {len(value_rows)} rows into {ORDERS_TABLE}")

    # ---- Upsert daily_summary ----
    log.info(f"   Deleting existing row in {SUMMARY_TABLE} for {load_date}...")
    hook.run(f"DELETE FROM {SUMMARY_TABLE} WHERE summary_date = '{load_date}';")

    insert_summary_sql = f"""
        INSERT INTO {SUMMARY_TABLE}
            (summary_date, total_orders, completed_orders, pending_orders, refunded_orders,
             total_revenue, completed_revenue, average_order_value, unique_customers,
             best_selling_product, top_product_units)
        VALUES (
            '{summary['summary_date']}',
            {summary['total_orders']},
            {summary['completed_orders']},
            {summary['pending_orders']},
            {summary['refunded_orders']},
            {summary['total_revenue']},
            {summary['completed_revenue']},
            {summary['average_order_value']},
            {summary['unique_customers']},
            '{summary['best_selling_product'].replace(chr(39), chr(39)*2)}',
            {summary['top_product_units']}
        );
    """
    hook.run(insert_summary_sql)
    log.info(f"   ✅ Inserted summary row into {SUMMARY_TABLE}")

    return f"Loaded {len(orders_df)} orders and 1 summary row for {load_date}"


# ================================================================
# TASK 5: Verify the data landed correctly in Redshift
# ================================================================
def verify_redshift(**context) -> str:
    """
    Runs verification queries against Redshift to confirm the data loaded correctly.

    Checks:
        1. Row count in daily_orders matches what we loaded
        2. Summary row exists in daily_summary
        3. Revenue in Redshift matches what we calculated in Task 3

    Raises an exception (failing the DAG) if any check fails.
    """
    log.info("🔍 Starting Redshift verification...")

    ti = context["ti"]
    summary_json = ti.xcom_pull(key=XCOM_SUMMARY_JSON, task_ids="analyse_data")
    summary      = json.loads(summary_json)
    load_date    = summary["summary_date"]

    hook = RedshiftSQLHook(redshift_conn_id="redshift_default")

    # ------ Check 1: Row count ------
    count_result = hook.get_first(
        f"SELECT COUNT(*) FROM {ORDERS_TABLE} WHERE order_date = '{load_date}';"
    )
    actual_count   = count_result[0]
    expected_count = summary["total_orders"]

    log.info(f"   Row count check  : expected={expected_count}, actual={actual_count}")
    if actual_count != expected_count:
        raise ValueError(
            f"❌ Row count mismatch in {ORDERS_TABLE}! "
            f"Expected {expected_count}, got {actual_count}"
        )
    log.info("   ✅ Row count check passed")

    # ------ Check 2: Summary row exists ------
    summary_result = hook.get_first(
        f"SELECT COUNT(*) FROM {SUMMARY_TABLE} WHERE summary_date = '{load_date}';"
    )
    if summary_result[0] != 1:
        raise ValueError(
            f"❌ Summary row missing in {SUMMARY_TABLE} for {load_date}!"
        )
    log.info("   ✅ Summary row exists")

    # ------ Check 3: Revenue matches ------
    revenue_result = hook.get_first(
        f"SELECT SUM(total_price) FROM {ORDERS_TABLE} WHERE order_date = '{load_date}';"
    )
    actual_revenue   = float(revenue_result[0])
    expected_revenue = float(summary["total_revenue"])

    log.info(f"   Revenue check    : expected=${expected_revenue:,.2f}, actual=${actual_revenue:,.2f}")
    if abs(actual_revenue - expected_revenue) > 0.01:  # Allow 1 cent tolerance for float rounding
        raise ValueError(
            f"❌ Revenue mismatch! Expected ${expected_revenue:,.2f}, got ${actual_revenue:,.2f}"
        )
    log.info("   ✅ Revenue check passed")

    log.info(f"✅ All verification checks passed for {load_date}")
    return (
        f"Verification passed for {load_date}: "
        f"{actual_count} orders, ${actual_revenue:,.2f} revenue"
    )


# ================================================================
# DAG Definition
# ================================================================
with DAG(
    dag_id="ecommerce_sales_pipeline",
    description="Daily pipeline: S3 raw orders → Pandas clean/analyse → Redshift load + verify",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 2 * * *",   # Runs at 2:00 AM every day
    catchup=False,                    # Don't backfill missed runs automatically
    tags=["ecommerce", "s3", "redshift", "pandas"],
    doc_md=__doc__,
) as dag:

    # ---- Task definitions ----

    t1_fetch = PythonOperator(
        task_id="fetch_from_s3",
        python_callable=fetch_from_s3,
        doc_md="Downloads raw orders CSV from S3 for the current run date.",
    )

    t2_clean = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
        doc_md="Cleans raw orders: deduplication, missing values, type conversion.",
    )

    t3_analyse = PythonOperator(
        task_id="analyse_data",
        python_callable=analyse_data,
        doc_md="Calculates daily KPIs: revenue, best seller, unique customers.",
    )

    t4_load = PythonOperator(
        task_id="load_to_redshift",
        python_callable=load_to_redshift,
        doc_md="Upserts cleaned orders and summary stats into Redshift tables.",
    )

    t5_verify = PythonOperator(
        task_id="verify_redshift",
        python_callable=verify_redshift,
        doc_md="Verifies row counts and revenue totals in Redshift match expectations.",
    )

    # ---- Task ordering ----
    # Each >> means "this task must complete before the next one starts"
    t1_fetch >> t2_clean >> t3_analyse >> t4_load >> t5_verify
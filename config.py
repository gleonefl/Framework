from pathlib import Path
from pyspark.sql import SparkSession

BASE_DIR = Path(__file__).resolve().parent
DATA_RAW_DIR = BASE_DIR / "data" / "raw"
DELTA_DIR = BASE_DIR / "delta"
OUTPUT_DIR = BASE_DIR / "output"

SOURCE_FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
}

BRONZE_PATHS = {
    "orders": DELTA_DIR / "bronze" / "orders",
    "order_items": DELTA_DIR / "bronze" / "order_items",
    "customers": DELTA_DIR / "bronze" / "customers",
    "products": DELTA_DIR / "bronze" / "products",
    "sellers": DELTA_DIR / "bronze" / "sellers",
    "payments": DELTA_DIR / "bronze" / "payments",
    "reviews": DELTA_DIR / "bronze" / "reviews",
}

SILVER_PATHS = {
    "orders_consolidated": DELTA_DIR / "silver" / "orders_consolidated",
    "payments_summary": DELTA_DIR / "silver" / "payments_summary",
}

GOLD_PATHS = {
    "customer_summary": DELTA_DIR / "gold" / "customer_summary",
    "product_summary": DELTA_DIR / "gold" / "product_summary",
    "seller_summary": DELTA_DIR / "gold" / "seller_summary",
}


def get_spark(app_name: str) -> SparkSession:
    active = SparkSession.getActiveSession()
    if active:
        return active

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )

    try:
        from delta import configure_spark_with_delta_pip

        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    except Exception:
        spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark

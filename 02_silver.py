from pyspark.sql.functions import (
    array_sort,
    col,
    collect_set,
    concat_ws,
    sum as Fsum,
    to_timestamp,
)

from config import BRONZE_PATHS, SILVER_PATHS, get_spark


TIMESTAMP_COLUMNS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "shipping_limit_date",
]

VALID_ORDER_STATUS = ["delivered", "shipped"]


def _cast_timestamps(df):
    for column_name in TIMESTAMP_COLUMNS:
        if column_name in df.columns:
            df = df.withColumn(column_name, to_timestamp(col(column_name)))
    return df


def run_silver() -> None:
    spark = get_spark("olist-silver")

    orders = spark.read.format("delta").load(str(BRONZE_PATHS["orders"]))
    order_items = spark.read.format("delta").load(str(BRONZE_PATHS["order_items"]))
    customers = spark.read.format("delta").load(str(BRONZE_PATHS["customers"]))
    products = spark.read.format("delta").load(str(BRONZE_PATHS["products"]))
    sellers = spark.read.format("delta").load(str(BRONZE_PATHS["sellers"]))
    payments = spark.read.format("delta").load(str(BRONZE_PATHS["payments"]))

    orders = _cast_timestamps(orders)
    order_items = _cast_timestamps(order_items)

    orders_clean = (
        orders.filter(col("order_id").isNotNull() & col("customer_id").isNotNull())
        .dropDuplicates(["order_id"])
        .filter(col("order_status").isin(VALID_ORDER_STATUS))
    )

    orders_consolidated = (
        orders_clean.alias("o")
        .join(order_items.alias("oi"), col("o.order_id") == col("oi.order_id"), "inner")
        .join(customers.alias("c"), col("o.customer_id") == col("c.customer_id"), "left")
        .join(products.alias("p"), col("oi.product_id") == col("p.product_id"), "left")
        .join(sellers.alias("s"), col("oi.seller_id") == col("s.seller_id"), "left")
        .select(
            col("o.*"),
            col("oi.order_item_id"),
            col("oi.product_id"),
            col("oi.seller_id"),
            col("oi.shipping_limit_date"),
            col("oi.price"),
            col("oi.freight_value"),
            col("c.customer_unique_id"),
            col("c.customer_zip_code_prefix"),
            col("c.customer_city"),
            col("c.customer_state"),
            col("p.product_category_name"),
            col("p.product_name_lenght"),
            col("p.product_description_lenght"),
            col("p.product_photos_qty"),
            col("p.product_weight_g"),
            col("p.product_length_cm"),
            col("p.product_height_cm"),
            col("p.product_width_cm"),
            col("s.seller_zip_code_prefix"),
            col("s.seller_city"),
            col("s.seller_state"),
        )
    )

    payments_summary = payments.groupBy("order_id").agg(
        Fsum("payment_value").alias("total_paid"),
        Fsum("payment_installments").alias("total_installments"),
        concat_ws(",", array_sort(collect_set("payment_type"))
        ).alias("payment_types"),
    )

    SILVER_PATHS["orders_consolidated"].parent.mkdir(parents=True, exist_ok=True)
    payments_summary_path = SILVER_PATHS["payments_summary"]

    orders_consolidated.write.format("delta").mode("overwrite").save(
        str(SILVER_PATHS["orders_consolidated"])
    )
    payments_summary.write.format("delta").mode("overwrite").save(str(payments_summary_path))


if __name__ == "__main__":
    run_silver()

from pyspark.sql.functions import (
    avg,
    col,
    coalesce,
    count,
    countDistinct,
    lit,
    sum as Fsum,
)

from config import BRONZE_PATHS, GOLD_PATHS, SILVER_PATHS, get_spark


def run_gold() -> None:
    spark = get_spark("olist-gold")

    orders_consolidated = spark.read.format("delta").load(
        str(SILVER_PATHS["orders_consolidated"])
    )
    reviews = spark.read.format("delta").load(str(BRONZE_PATHS["reviews"]))

    review_by_order = reviews.groupBy("order_id").agg(avg("review_score").alias("order_review_score"))

    order_customer_metrics = orders_consolidated.groupBy(
        "order_id", "customer_id", "customer_city", "customer_state"
    ).agg(Fsum(col("price") + col("freight_value")).alias("order_revenue"))

    customer_summary = (
        order_customer_metrics.alias("oc")
        .join(review_by_order.alias("r"), "order_id", "left")
        .groupBy("customer_id", "customer_city", "customer_state")
        .agg(
            countDistinct("order_id").alias("total_orders"),
            Fsum("order_revenue").alias("total_revenue"),
            avg("order_revenue").alias("avg_order_value"),
            avg("order_review_score").alias("avg_review_score"),
        )
    )

    product_summary = orders_consolidated.groupBy(
        coalesce(col("product_category_name"), lit("unknown")).alias("product_category_name")
    ).agg(
        count("product_id").alias("total_units_sold"),
        Fsum(col("price") + col("freight_value")).alias("total_revenue"),
        countDistinct("order_id").alias("total_orders"),
        avg("freight_value").alias("avg_freight_value"),
    )

    seller_order_metrics = orders_consolidated.groupBy(
        "seller_id", "seller_city", "seller_state", "order_id"
    ).agg(Fsum(col("price") + col("freight_value")).alias("order_revenue"))

    seller_summary = (
        seller_order_metrics.alias("so")
        .join(review_by_order.alias("r"), "order_id", "left")
        .groupBy("seller_id", "seller_city", "seller_state")
        .agg(
            countDistinct("order_id").alias("total_orders"),
            Fsum("order_revenue").alias("total_revenue"),
            avg("order_review_score").alias("avg_review_score"),
        )
    )

    for target in GOLD_PATHS.values():
        target.parent.mkdir(parents=True, exist_ok=True)

    customer_summary.write.format("delta").mode("overwrite").save(
        str(GOLD_PATHS["customer_summary"])
    )
    product_summary.write.format("delta").mode("overwrite").save(
        str(GOLD_PATHS["product_summary"])
    )
    seller_summary.write.format("delta").mode("overwrite").save(str(GOLD_PATHS["seller_summary"]))


if __name__ == "__main__":
    run_gold()

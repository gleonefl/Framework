from pyspark.sql.functions import col, desc, sum as Fsum

from config import GOLD_PATHS, OUTPUT_DIR, get_spark


def run_share_simulation() -> None:
    spark = get_spark("olist-share-simulation")

    customer_summary = spark.read.format("delta").load(str(GOLD_PATHS["customer_summary"]))
    product_summary = spark.read.format("delta").load(str(GOLD_PATHS["product_summary"]))
    seller_summary = spark.read.format("delta").load(str(GOLD_PATHS["seller_summary"]))

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    customer_summary.toPandas().to_csv(
        OUTPUT_DIR / "gold_customer_summary_export.csv", index=False
    )
    product_summary.toPandas().to_csv(
        OUTPUT_DIR / "gold_product_summary_export.csv", index=False
    )
    seller_summary.toPandas().to_csv(
        OUTPUT_DIR / "gold_seller_summary_export.csv", index=False
    )

    total_customers = customer_summary.selectExpr("count(distinct customer_id) as n").first()["n"]
    total_revenue = customer_summary.agg(Fsum("total_revenue").alias("revenue")).first()["revenue"]

    top3_categories = (
        product_summary.orderBy(desc("total_revenue"))
        .select("product_category_name", "total_revenue")
        .limit(3)
        .collect()
    )

    top_state = (
        customer_summary.groupBy("customer_state")
        .agg(Fsum("total_orders").alias("orders"))
        .orderBy(desc("orders"))
        .limit(1)
        .collect()
    )

    best_seller = (
        seller_summary.filter(col("total_orders") >= 10)
        .orderBy(desc("avg_review_score"), desc("total_orders"))
        .limit(1)
        .collect()
    )

    print("=" * 70)
    print("RESUMO EXECUTIVO - SIMULACAO DELTA SHARING")
    print("=" * 70)
    print(f"Total de clientes unicos atendidos: {total_customers}")
    print(f"Receita total consolidada: {float(total_revenue or 0):.2f}")

    print("Top 3 categorias por receita:")
    for idx, row in enumerate(top3_categories, start=1):
        print(f"  {idx}. {row['product_category_name']} -> {float(row['total_revenue'] or 0):.2f}")

    if top_state:
        print(
            f"Estado com maior volume de pedidos: {top_state[0]['customer_state']} ({int(top_state[0]['orders'])} pedidos)"
        )

    if best_seller:
        print(
            "Vendedor com melhor avaliacao media (min 10 pedidos): "
            f"{best_seller[0]['seller_id']} com nota media {float(best_seller[0]['avg_review_score'] or 0):.2f}"
        )


if __name__ == "__main__":
    run_share_simulation()

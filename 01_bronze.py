from pyspark.sql.functions import current_timestamp

from config import BRONZE_PATHS, DATA_RAW_DIR, SOURCE_FILES, get_spark


def run_bronze() -> None:
    spark = get_spark("olist-bronze")

    for table_name, csv_name in SOURCE_FILES.items():
        source_path = DATA_RAW_DIR / csv_name
        if not source_path.exists():
            print(f"[BRONZE][WARN] Arquivo nao encontrado: {source_path}")
            continue

        print(f"[BRONZE] Lendo {source_path}")
        df = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(source_path))
            .withColumn("ingestion_timestamp", current_timestamp())
        )

        target_path = BRONZE_PATHS[table_name]
        target_path.parent.mkdir(parents=True, exist_ok=True)

        print(f"[BRONZE] Gravando Delta em {target_path}")
        df.write.format("delta").mode("overwrite").save(str(target_path))


if __name__ == "__main__":
    run_bronze()

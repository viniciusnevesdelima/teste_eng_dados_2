"""
ETL de clientes (Bronze -> Silver) com Spark 2.3.x

What the script does:
1) Reads a CSV of customers.
2) Adjusts column names and normalizes customer names to UPPERCASE.
3) Parses update and birth dates.
4) Writes BRONZE to Parquet, partitioned by 'anomesdia'.
5) Deduplicates by customer, keeping only the record with the last update date.
6) Validates phone numbers ((NN)NNNNN-NNNN format) — invalid numbers are set to NULL.
7) Writes SILVER to Parquet, also partitioned by 'anomesdia'.

How to run (local/cluster example with file://):
/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf spark.hadoop.fs.defaultFS=file:/// \
  /workspace/1.ETL/script_local.py \
  --input_csv file:///data/clientes_sinteticos.csv \
  --bronze_path file:///data/out/bronze/tabela_cliente_landing \
  --silver_path file:///data/out/silver/tb_cliente \
  --process_date 20250810 \
  --id_col cod_cliente \
  --updated_at_col dt_atualizacao'
"""
import argparse
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

"""
Cria/obtém uma SparkSession com o nome da aplicação informado.
"""

PHONE_REGEX = r"^\(\d{2}\)\d{5}-\d{4}$"

def build_spark(app="etl_clientes_spark23_local"):
    return SparkSession.builder.appName(app).getOrCreate()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input_csv", required=True)          
    ap.add_argument("--bronze_path", required=True)        
    ap.add_argument("--silver_path", required=True)
    ap.add_argument("--process_date", default=datetime.now(timezone.utc).strftime("%Y%m%d"))
    ap.add_argument("--id_col", default="cod_cliente")
    ap.add_argument("--updated_at_col", default="dt_atualizacao")
    args = ap.parse_args()

    spark = build_spark()

    # 1) Read CSV (let Spark infer types minimally, but we'll fix dates)
    df = (spark.read
                .option("header", True)
                .csv(args.input_csv))

    # 2) Normalize column names
    if "telefone_cliente" in df.columns and "num_telefone_cliente" not in df.columns:
        df = df.withColumnRenamed("telefone_cliente", "num_telefone_cliente")

    # 3) Uppercase names
    if "nm_cliente" in df.columns:
        df = df.withColumn("nm_cliente", F.upper(F.col("nm_cliente")))

    # 4) Parse dates (robust to common formats)
    if args.updated_at_col in df.columns:
        df = df.withColumn(
            "dt_atualizacao_parsed",
            F.coalesce(
                F.to_date(F.col(args.updated_at_col), "yyyy-MM-dd"),
                F.to_date(F.col(args.updated_at_col), "dd/MM/yyyy"),
                F.to_date(F.col(args.updated_at_col), "yyyy/MM/dd")
            )
        )
    else:
        raise ValueError("Column '{}' missing from dataset.".format(args.updated_at_col))

    if "dt_nascimento_cliente" in df.columns:
        df = df.withColumn(
            "dt_nascimento_cliente",
            F.coalesce(
                F.to_date(F.col("dt_nascimento_cliente"), "yyyy-MM-dd"),
                F.to_date(F.col("dt_nascimento_cliente"), "dd/MM/yyyy"),
                F.to_date(F.col("dt_nascimento_cliente"), "yyyy/MM/dd")
            )
        )

    # 5) Add partition column
    df_bronze = df.withColumn("anomesdia", F.lit(args.process_date))

    # 6) Write Bronze
    (df_bronze.repartition("anomesdia")
              .write.mode("append").format("parquet")
              .partitionBy("anomesdia").save(args.bronze_path))

    # 7) Deduplicate by latest update per id
    if args.id_col not in df_bronze.columns:
        raise ValueError("Column '{}' missing from dataset.".format(args.id_col))
    if "dt_atualizacao_parsed" not in df_bronze.columns:
        raise ValueError("Column 'dt_atualizacao' was not parsed.")

    w = Window.partitionBy(args.id_col).orderBy(F.col("dt_atualizacao_parsed").desc(), F.monotonically_increasing_id())
    df_latest = (df_bronze
                    .withColumn("_rn", F.row_number().over(w))
                    .where(F.col("_rn") == 1)
                    .drop("_rn"))

    # 8) Validate phone
    if "num_telefone_cliente" in df_latest.columns:
        df_latest = df_latest.withColumn(
            "num_telefone_cliente",
            F.when(F.col("num_telefone_cliente").rlike(PHONE_REGEX), F.col("num_telefone_cliente"))
             .otherwise(F.lit(None).cast(T.StringType()))
        )

    # 9) Silver write (re-add partition to be safe)
    df_silver = df_latest.drop("anomesdia").withColumn("anomesdia", F.lit(args.process_date))
    (df_silver.repartition("anomesdia")
              .write.mode("append").format("parquet")
              .partitionBy("anomesdia").save(args.silver_path))

    print("ETL completed successfully.")

if __name__ == "__main__":
    main()
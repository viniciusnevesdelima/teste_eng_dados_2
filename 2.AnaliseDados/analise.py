# Minimal Spark job: reads customers CSV, computes:
# - Top 5 clients by distinct update timestamps
# - Average customer age (years)
# Writes a small text report.

import argparse
from pyspark.sql import SparkSession, functions as F

def spark():
    # Build a SparkSession; tune shuffle partitions if needed
    return (SparkSession.builder.appName("customer_analysis")
            .config("spark.sql.shuffle.partitions", "200")
            .getOrCreate())

def main():
    # CLI arguments
    p = argparse.ArgumentParser()
    p.add_argument("--input_csv", required=True)
    p.add_argument("--id_col", default="cod_cliente")
    p.add_argument("--updated_at_col", default="dt_atualizacao")
    p.add_argument("--birth_col", default="dt_nascimento_cliente")
    p.add_argument("--out_txt", default="analise.txt")
    args = p.parse_args()

    s = spark()
    # Read CSV with header and basic type inference
    df = s.read.option("header", True).csv(args.input_csv, inferSchema=True)

    # Cast date/time columns
    df = df.withColumn(args.updated_at_col, F.to_timestamp(F.col(args.updated_at_col))) \
           .withColumn(args.birth_col, F.to_date(F.col(args.birth_col)))
    
    # Top 5 customers by number of distinct update instants
    top5 = (df.groupBy(args.id_col)[args.updated_at_col]
              .agg(F.countDistinct(args.updated_at_col).alias("qtd_updates_distinct"))
              .orderBy(F.col("qtd_updates_distinct").desc(), F.col(args.id_col).asc())
              .limit(5))
    
    # Compute age (years) and its average
    df_age = (df.withColumn("idade", F.floor(F.months_between(F.current_date(), F.col(args.birth_col))/12.0))
                .select("idade").where(F.col("idade").isNotNull()))
    avg_age = df_age.agg(F.avg("idade")).collect()[0][0]

    with open(args.out_txt, "w", encoding="utf-8") as f:
        f.write("Top 5 clients by number of distinct updates:\n")
        for r in top5.collect():
            f.write(f"{r[args.id_col]}: {r['qtd_updates_distinct']}\n")
        f.write("\nAverage age of customers (years):\n")
        f.write(f"{avg_age:.2f}\n")

if __name__ == "__main__":
    main()
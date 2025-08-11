# Minimal DQ job:
# - Read Silver parquet
# - Run basic sanity checks
# - Write JSON report and set exit code (fail if score < 0.8)

import argparse, json, sys
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

PHONE_REGEX = r"^\(\d{2}\)\d{5}-\d{4}$"

def spark():
    return SparkSession.builder.appName("dq_clientes_silver_local").getOrCreate()

def run_checks(df, id_col, birth_col, phone_col, updated_at_col):
    results = {}
    total = df.count()
    results["row_count_gt_zero"] = {"ok": total > 0, "value": total}

    # ID completeness & uniqueness
    null_ids = df.filter(F.col(id_col).isNull()).count()
    distinct_ids = df.select(id_col).distinct().count()
    results["id_not_null"] = {"ok": null_ids == 0, "value": null_ids}
    results["id_unique"] = {"ok": distinct_ids == total, "value": "{}{}".format(distinct_ids, "/" + str(total))}
    
    # Phone format check (only when present)
    invalid_phone = df.filter((F.col(phone_col).isNotNull()) & (~F.col(phone_col).rlike(PHONE_REGEX))).count()
    results["phone_format"] = {"ok": invalid_phone == 0, "value": invalid_phone}

    # Age bounds
    idade = (df.withColumn("idade", F.floor(F.months_between(F.current_date(), F.to_date(F.col(birth_col)))/12.0))
               .select("idade").where(F.col("idade").isNotNull()))
    out_range = idade.filter((F.col("idade") < 0) | (F.col("idade") > 120)).count()
    results["age_range_0_120"] = {"ok": out_range == 0, "value": out_range}

    # Updated_at not in the future
    fut = df.filter(F.to_date(F.col(updated_at_col)) > F.current_date()).count()
    results["updated_at_not_future"] = {"ok": fut == 0, "value": fut}

    # Simple score: fraction of checks passing
    score = float(sum(1 for _,v in results.items() if v["ok"])) / float(len(results))
    return results, score

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--silver_path", required=True)  # file:///.../silver/tb_cliente
    p.add_argument("--id_col", default="cod_cliente")
    p.add_argument("--birth_col", default="dt_nascimento_cliente")
    p.add_argument("--phone_col", default="num_telefone_cliente")
    p.add_argument("--updated_at_col", default="dt_atualizacao_parsed")
    p.add_argument("--report_path", default="file:///data/out/dq_reports/tb_cliente_report.json")
    args = p.parse_args()

    s = spark()
    df = s.read.parquet(args.silver_path)

    results, score = run_checks(df, args.id_col, args.birth_col, args.phone_col, args.updated_at_col)
    report = {
        "path": args.silver_path,
        "score": round(score, 3),
        "checks": results,
        "generated_at": datetime.utcnow().isoformat()+"Z"
    }

    # Persist as a single-line JSON text file (compatible with file:// sinks)
    (s.createDataFrame([(json.dumps(report),)], ["json"])
       .coalesce(1).write.mode("overwrite").text(args.report_path))

    # Also print to stdout and set exit code (0 OK, 2 fail)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    sys.exit(0 if score >= 0.8 else 2)

if __name__ == "__main__":
    main()
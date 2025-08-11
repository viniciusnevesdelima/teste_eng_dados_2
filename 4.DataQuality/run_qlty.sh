docker compose exec jupyter-notebook bash -lc '
/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf spark.hadoop.fs.defaultFS=file:/// \
  /workspace/4.DataQuality/script_data_quality.py \
  --silver_path file:///data/out/silver/tb_cliente \
  --report_path file:///data/out/dq_reports/tb_cliente_20250810.json'
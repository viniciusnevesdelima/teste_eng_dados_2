docker compose exec jupyter-notebook bash -lc '
/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf spark.hadoop.fs.defaultFS=file:/// \
  /workspace/1.ETL/script_local.py \
  --input_csv file:///data/clientes_sinteticos.csv \
  --bronze_path file:///data/out/bronze/tabela_cliente_landing \
  --silver_path file:///data/out/silver/tb_cliente \
  --process_date 20250810 \
  --id_col cod_cliente \
  --updated_at_col dt_atualizacao'
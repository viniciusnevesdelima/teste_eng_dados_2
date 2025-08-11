# Pytest suite for ETL helpers:
# - dynamically import 1.ETL/script.py
# - test phone validation and "latest record per id" dedup logic

import pytest
from pyspark.sql import SparkSession, functions as F
from pathlib import Path
import importlib.util
import sys

# Load target module from file (avoids packaging the project just for tests)
SCRIPT_PATH = Path(__file__).resolve().parents[1] / "1.ETL" / "script.py"
spec = importlib.util.spec_from_file_location("etl_script", str(SCRIPT_PATH))
etl = importlib.util.module_from_spec(spec)
sys.modules["etl_script"] = etl
spec.loader.exec_module(etl)

@pytest.fixture(scope="session")
def spark():
    # One SparkSession reused across tests
    return (SparkSession.builder.master("local[2]").appName("tests").getOrCreate())

def test_validate_phone_ok(spark):
    # Valid phones kept; None allowed and preserved
    df = spark.createDataFrame(
        [("1", "(11)91234-5678"), ("2", None), ("3", "(99)99999-9999")],
        ["cod_cliente", "num_telefone_cliente"]
    )
    out = etl.validate_phone(df, "num_telefone_cliente")
    assert out.filter(out.num_telefone_cliente.isNotNull()).count() == 2

def test_validate_phone_bad(spark):
    # Invalid formats become null
    df = spark.createDataFrame(
        [("1", "11-91234-5678"), ("2", "(11)1234-5678")],
        ["cod_cliente", "num_telefone_cliente"]
    )
    out = etl.validate_phone(df, "num_telefone_cliente")
    assert out.filter(out.num_telefone_cliente.isNotNull()).count() == 0

def test_deduplicate_latest(spark):
    # Keep latest row per id using dt_atualizacao
    df = spark.createDataFrame(
        [("1","A","2024-01-01"),
         ("1","B","2024-06-01"),
         ("2","C","2024-05-01")],
        ["cod_cliente","nm_cliente","dt_atualizacao"]
    ).withColumn("dt_atualizacao", F.to_date("dt_atualizacao"))
    out = etl.deduplicate_latest(df, "cod_cliente", "dt_atualizacao")
    rows = { (r["cod_cliente"], r["nm_cliente"]) for r in out.collect() }
    assert rows == {("1","B"), ("2","C")}

def test_deduplicate_missing_cols(spark):
     # Missing timestamp column should raise
    df = spark.createDataFrame([("1","A")], ["cod_cliente","nm_cliente"])
    import pytest
    with pytest.raises(ValueError):
        etl.deduplicate_latest(df, "cod_cliente", "dt_atualizacao")
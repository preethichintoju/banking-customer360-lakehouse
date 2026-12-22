import time
from datetime import datetime

import pytest
from pyspark.sql import functions as F

from customer360.bronze import AUDIT_COLUMNS, add_audit_columns, ingest_all
from customer360.datagen import generate_dataset, write_dataset
from customer360.schemas import SOURCE_COLUMNS, raw_schema

INGESTED_AT = datetime(2026, 12, 1, 6, 0, 0)


@pytest.fixture(scope="module")
def raw_dir(tmp_path_factory):
    path = tmp_path_factory.mktemp("raw")
    write_dataset(generate_dataset(30, seed=9), path)
    return path


def test_raw_schema_is_all_strings():
    schema = raw_schema("cards_customers")
    assert [f.name for f in schema.fields] == SOURCE_COLUMNS["cards_customers"]
    assert {f.dataType.simpleString() for f in schema.fields} == {"string"}


def test_unknown_table_raises():
    with pytest.raises(KeyError):
        raw_schema("payments")


def test_ingest_all_reads_every_table_with_row_counts(spark, raw_dir):
    data = generate_dataset(30, seed=9)
    tables = ingest_all(spark, raw_dir, batch_id="b1", ingested_at=INGESTED_AT)
    assert set(tables) == set(SOURCE_COLUMNS)
    for name, df in tables.items():
        assert df.count() == len(data[name])


def test_ingest_all_adds_audit_columns(spark, raw_dir):
    cards = ingest_all(spark, raw_dir, batch_id="b1", ingested_at=INGESTED_AT)["cards_customers"]
    assert cards.columns[-len(AUDIT_COLUMNS):] == AUDIT_COLUMNS
    row = cards.select(*AUDIT_COLUMNS).first()
    assert row["_source_system"] == "CARDS"
    assert row["_batch_id"] == "b1"
    assert row["_ingested_at"] == INGESTED_AT
    assert row["_source_file"].endswith("cards_customers.csv")


def test_bronze_keeps_values_exactly_as_delivered(spark, raw_dir):
    loans = ingest_all(spark, raw_dir, batch_id="b1", ingested_at=INGESTED_AT)["loans_customers"]
    names = [r["customer_name"] for r in loans.select("customer_name").collect()]
    assert all("  " in n for n in names)  # the double space is still there


def test_missing_source_file_fails_fast(spark, tmp_path):
    with pytest.raises(FileNotFoundError):
        ingest_all(spark, tmp_path, batch_id="b1")


def test_add_audit_columns_without_file_metadata(spark):
    df = spark.createDataFrame([("A1", "ACC1", "1.0", "2026-01-01 00:00:00", "DEBIT", "UPI")],
                               SOURCE_COLUMNS["transactions"])
    out = add_audit_columns(df, "transactions", "b9", INGESTED_AT)
    assert out.first()["_source_file"] is None
    assert out.columns == SOURCE_COLUMNS["transactions"] + AUDIT_COLUMNS


def test_ingest_time_is_correct_when_the_machine_is_not_on_utc(spark, raw_dir, monkeypatch):
    with monkeypatch.context() as m:
        m.setenv("TZ", "Asia/Kolkata")
        time.tzset()
        df = ingest_all(spark, raw_dir, batch_id="b1")["accounts"]
        stored = df.select(F.unix_timestamp("_ingested_at")).first()[0]
    time.tzset()
    assert abs(stored - time.time()) < 300


def _write_core_file(folder, header, row):
    folder.mkdir(exist_ok=True)
    write_dataset(generate_dataset(5, seed=9), folder)
    (folder / "core_banking_customers.csv").write_text(f"{header}\n{row}\n")


def test_file_with_columns_in_a_different_order_is_rejected(spark, tmp_path):
    _write_core_file(tmp_path / "raw", "cust_no,full_name,dob,mobile,email,city,address,updated_at",
                     "CB1,Asha Rao,1990-01-01,9000000001,a@x.com,Pune,1 MG Road,2026-01-01 00:00:00")
    with pytest.raises(Exception, match="CSV header does not conform to the schema"):
        ingest_all(spark, tmp_path / "raw", batch_id="b1")["core_banking_customers"].collect()


def test_quotes_inside_a_value_do_not_shift_the_columns(spark, tmp_path):
    _write_core_file(tmp_path / "raw", "cust_no,full_name,dob,mobile,email,address,city,updated_at",
                     'CB1,Asha Rao,1990-01-01,9000000001,a@x.com,"12, ""Rose Villa"", MG Road",Pune,'
                     "2026-01-01 00:00:00")
    row = ingest_all(spark, tmp_path / "raw", batch_id="b1")["core_banking_customers"].first()
    assert row["address"] == '12, "Rose Villa", MG Road'
    assert row["city"] == "Pune"

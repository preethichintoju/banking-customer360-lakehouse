"""End-to-end runs on generated data: two daily batches, then a broken feed."""

from datetime import date

import pytest

from customer360.datagen import generate_dataset, write_dataset
from customer360.pipeline import main, run_pipeline
from customer360.quality import DataQualityError
from customer360.storage import LocalParquetStore

SALT = "pipeline-test-salt"
DAY1 = date(2026, 12, 1)
DAY2 = date(2026, 12, 16)
N = 120


@pytest.fixture(scope="module")
def two_runs(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("e2e")
    raw1, raw2, out = base / "raw1", base / "raw2", base / "out"
    write_dataset(generate_dataset(N, seed=21, batch=1), raw1)
    write_dataset(generate_dataset(N, seed=21, batch=2), raw2)
    store = LocalParquetStore(spark, out)

    run_pipeline(spark, store, str(raw1), DAY1, SALT)
    after_day1 = {
        "xref": {(r["source_system"], r["source_customer_id"]): r["common_customer_id"]
                 for r in store.read("silver", "customer_xref").collect()},
        "dim_rows": store.read("gold", "dim_customer").count(),
    }
    run_pipeline(spark, store, str(raw2), DAY2, SALT)
    return store, after_day1


def test_one_common_id_per_person(two_runs):
    store, _ = two_runs
    assert store.read("silver", "customers_masked").count() == N


def test_ids_are_stable_between_runs(two_runs):
    store, after_day1 = two_runs
    day2 = {(r["source_system"], r["source_customer_id"]): r["common_customer_id"]
            for r in store.read("silver", "customer_xref").collect()}
    assert day2 == after_day1["xref"]


def test_second_batch_adds_history_for_customers_who_moved(two_runs):
    store, after_day1 = two_runs
    dim = store.read("gold", "dim_customer")
    assert after_day1["dim_rows"] == N
    closed = dim.filter("NOT is_current")
    assert 0 < closed.count() < N
    assert closed.filter(f"effective_to = DATE'{date(2026, 12, 15)}'").count() == closed.count()
    assert dim.filter("is_current").count() == N


def test_customer_360_has_one_row_per_customer_with_accounts(two_runs):
    store, _ = two_runs
    c360 = store.read("gold", "customer_360")
    assert c360.count() == N
    assert c360.filter("num_accounts = 0").count() == 0
    assert c360.select("as_of_date").distinct().first()[0] == DAY2


def test_quality_results_are_appended_per_run(two_runs):
    store, _ = two_runs
    dq = store.read("gold", "dq_results")
    assert {r["run_date"] for r in dq.select("run_date").distinct().collect()} == {DAY1, DAY2}
    assert dq.filter("severity = 'error' AND NOT passed").count() == 0


def test_gold_tables_contain_no_raw_pii(two_runs):
    store, _ = two_runs
    raw = generate_dataset(N, seed=21, batch=2)["core_banking_customers"]
    gold_text = " ".join(
        str(v) for r in store.read("gold", "customer_360").collect() for v in r.asDict().values()
    )
    for person in raw[:20]:
        assert person["mobile"] not in gold_text
        assert person["email"] not in gold_text
        assert person["full_name"].upper() not in gold_text


def test_pipeline_stops_when_transactions_point_to_unknown_accounts(spark, tmp_path):
    data = generate_dataset(30, seed=5)
    data["transactions"][0]["account_id"] = "ACC_DOES_NOT_EXIST"
    write_dataset(data, tmp_path / "raw")
    store = LocalParquetStore(spark, tmp_path / "out")
    with pytest.raises(DataQualityError, match="silver.transactions"):
        run_pipeline(spark, store, str(tmp_path / "raw"), DAY1, SALT)


def test_cli_requires_a_salt(monkeypatch):
    monkeypatch.delenv("CUSTOMER360_SALT", raising=False)
    with pytest.raises(SystemExit):
        main(["--raw", "x", "--out", "y", "--run-date", "2026-12-01"])


def test_activity_covers_transactions_from_earlier_batches(two_runs):
    store, _ = two_runs
    sent = sum(len(generate_dataset(N, seed=21, batch=b)["transactions"]) for b in (1, 2))
    assert store.read("silver", "transactions").count() == sent
    counted = store.read("gold", "customer_360").agg({"txn_count_90d": "sum"}).first()[0]
    assert counted == sent  # both batches fall inside the 90 days


def test_old_transactions_of_a_closed_account_do_not_fail_the_run(spark, tmp_path):
    day1, day2 = generate_dataset(30, seed=5, batch=1), generate_dataset(30, seed=5, batch=2)
    closed = day1["transactions"][0]["account_id"]
    day2["accounts"] = [a for a in day2["accounts"] if a["account_id"] != closed]
    day2["transactions"] = [t for t in day2["transactions"] if t["account_id"] != closed]
    write_dataset(day1, tmp_path / "raw1")
    write_dataset(day2, tmp_path / "raw2")
    store = LocalParquetStore(spark, tmp_path / "out")
    run_pipeline(spark, store, str(tmp_path / "raw1"), DAY1, SALT)
    run_pipeline(spark, store, str(tmp_path / "raw2"), DAY2, SALT)

    # Payments made before the account was closed still count, its balance does not.
    c360 = store.read("gold", "customer_360").agg({"txn_count_90d": "sum", "num_accounts": "sum"}).first()
    assert c360["sum(txn_count_90d)"] == len(day1["transactions"]) + len(day2["transactions"])
    assert c360["sum(num_accounts)"] == len(day2["accounts"])


def _run_with(spark, tmp_path, data):
    write_dataset(data, tmp_path / "raw")
    store = LocalParquetStore(spark, tmp_path / "out")
    run_pipeline(spark, store, str(tmp_path / "raw"), DAY1, SALT)
    return store


def test_unreadable_birth_dates_stop_the_run_before_ids_are_assigned(spark, tmp_path):
    data = generate_dataset(30, seed=5)
    for row in data["loans_customers"]:
        row["date_of_birth"] = "31-12-1990"  # the loans system changed its date format
    with pytest.raises(DataQualityError, match="dob, LOANS"):
        _run_with(spark, tmp_path, data)
    assert not LocalParquetStore(spark, tmp_path / "out").exists("silver", "customer_xref")


def test_unreadable_amounts_stop_the_run(spark, tmp_path):
    data = generate_dataset(30, seed=5)
    for row in data["transactions"]:
        row["amount"] = "1.000,50"
    with pytest.raises(DataQualityError, match="amount"):
        _run_with(spark, tmp_path, data)


@pytest.mark.parametrize("table, column", [("core_banking_customers", "cust_no"),
                                           ("accounts", "account_id"), ("transactions", "txn_id")])
def test_corrected_file_loads_after_a_run_with_a_blank_key(spark, tmp_path, table, column):
    data = generate_dataset(30, seed=5)
    key = data[table][0][column]
    data[table][0][column] = ""
    with pytest.raises(DataQualityError, match="not_null"):
        _run_with(spark, tmp_path, data)
    data[table][0][column] = key
    store = _run_with(spark, tmp_path, data)
    assert store.read("silver", "transactions").count() == len(data["transactions"])


@pytest.mark.parametrize("table", ["cards_customers", "accounts"])
def test_empty_snapshot_file_stops_the_run(spark, tmp_path, table):
    data = generate_dataset(30, seed=5)
    data[table] = []
    with pytest.raises(DataQualityError, match="not_empty"):
        _run_with(spark, tmp_path, data)


@pytest.mark.parametrize("table, column", [("loans_customers", "contact_no"), ("accounts", "opened_date")])
def test_unreadable_column_stops_the_run(spark, tmp_path, table, column):
    data = generate_dataset(30, seed=5)
    for row in data[table]:
        row[column] = "?"
    with pytest.raises(DataQualityError, match="null"):
        _run_with(spark, tmp_path, data)


def test_a_few_bad_values_do_not_stop_the_run(spark, tmp_path):
    data = generate_dataset(60, seed=5)
    data["accounts"][0]["balance"] = "N/A"
    for row in data["core_banking_customers"][:30]:
        row["email"] = ""  # missing is allowed, unreadable is not
    _run_with(spark, tmp_path, data)


def test_a_single_bad_birth_date_does_not_stop_the_run(spark, tmp_path):
    data = generate_dataset(60, seed=5)
    data["core_banking_customers"][0]["dob"] = "unknown"
    _run_with(spark, tmp_path, data)


def test_source_and_target_counts_are_compared(two_runs):
    store, _ = two_runs
    dq = store.read("gold", "dq_results").filter("check = 'row_count_equal' AND passed")
    assert {r["table"] for r in dq.collect()} == {
        "silver.customers_clean", "silver.accounts", "silver.transactions", "gold.customer_360",
    }

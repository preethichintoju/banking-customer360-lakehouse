import csv

import pytest

from customer360.datagen import generate_dataset, write_dataset


def test_same_seed_gives_same_data():
    assert generate_dataset(50, seed=7) == generate_dataset(50, seed=7)


def test_different_seed_gives_different_data():
    assert generate_dataset(50, seed=7) != generate_dataset(50, seed=8)


def test_every_person_is_in_core_banking():
    data = generate_dataset(100, seed=1)
    unique_core_ids = {r["cust_no"] for r in data["core_banking_customers"]}
    assert len(unique_core_ids) == 100


def test_core_banking_contains_stale_duplicates():
    data = generate_dataset(100, seed=1)
    assert len(data["core_banking_customers"]) > 100


def test_every_account_points_to_an_existing_source_customer():
    data = generate_dataset(80, seed=3)
    ids = {
        "CORE": {r["cust_no"] for r in data["core_banking_customers"]},
        "CARDS": {r["card_cust_id"] for r in data["cards_customers"]},
        "LOANS": {r["loan_cust_ref"] for r in data["loans_customers"]},
    }
    for acc in data["accounts"]:
        assert acc["source_customer_id"] in ids[acc["source_system"]]


def test_transactions_reference_known_accounts():
    data = generate_dataset(80, seed=3)
    account_ids = {a["account_id"] for a in data["accounts"]}
    assert all(t["account_id"] in account_ids for t in data["transactions"])


def test_loan_balances_are_negative_and_others_positive():
    data = generate_dataset(200, seed=5)
    for acc in data["accounts"]:
        balance = float(acc["balance"])
        if "LOAN" in acc["account_type"]:
            assert balance <= 0
        else:
            assert balance >= 0


def test_batch_two_moves_some_customers_but_keeps_ids():
    b1 = generate_dataset(200, seed=11, batch=1)["core_banking_customers"][:200]
    b2 = generate_dataset(200, seed=11, batch=2)["core_banking_customers"][:200]
    assert [r["cust_no"] for r in b1] == [r["cust_no"] for r in b2]
    moved = [a for a, b in zip(b1, b2, strict=True) if a["address"] != b["address"]]
    assert 0 < len(moved) < 60
    for a, b in zip(b1, b2, strict=True):
        if a["address"] != b["address"]:
            assert b["city"] != a["city"]
            assert b["updated_at"] > a["updated_at"]


def test_invalid_arguments_are_rejected():
    with pytest.raises(ValueError):
        generate_dataset(0)
    with pytest.raises(ValueError):
        generate_dataset(10, batch=3)


def test_write_dataset_creates_csv_files_with_headers(tmp_path):
    paths = write_dataset(generate_dataset(10, seed=2), tmp_path)
    assert {p.name for p in paths} == {
        "core_banking_customers.csv", "cards_customers.csv", "loans_customers.csv",
        "accounts.csv", "transactions.csv",
    }
    with (tmp_path / "core_banking_customers.csv").open() as f:
        header = next(csv.reader(f))
    assert header[0] == "cust_no"


def test_accounts_keep_their_type_and_opening_date_between_batches():
    b1, b2 = (generate_dataset(200, seed=11, batch=b)["accounts"] for b in (1, 2))
    fixed = ["account_id", "source_customer_id", "account_type", "opened_date"]
    assert [[a[c] for c in fixed] for a in b1] == [[a[c] for c in fixed] for a in b2]

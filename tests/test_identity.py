import hashlib
from datetime import date, datetime

from customer360.identity import add_match_key, assign_common_ids, build_golden_record

SCHEMA = (
    "source_system string, source_customer_id string, full_name string, dob date, mobile string,"
    " email string, address string, city string, updated_at timestamp"
)
D = date(1990, 1, 1)
SALT = "test-salt-1234"


def _customers(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def _ids(xref):
    return {(r["source_system"], r["source_customer_id"]): r["common_customer_id"] for r in xref.collect()}


def test_same_name_and_dob_across_systems_get_one_id(spark):
    df = _customers(spark, [
        ("CORE", "CB1", "ASHA RAO", D, None, None, None, None, None),
        ("CARDS", "CC1", "ASHA RAO", D, None, None, None, None, None),
        ("LOANS", "LN-1", "ASHA RAO", D, None, None, None, None, None),
    ])
    ids = _ids(assign_common_ids(df, SALT))
    assert len(set(ids.values())) == 1


def test_different_dob_means_different_customers(spark):
    df = _customers(spark, [
        ("CORE", "CB1", "ASHA RAO", D, None, None, None, None, None),
        ("CORE", "CB2", "ASHA RAO", date(1992, 5, 5), None, None, None, None, None),
    ])
    ids = _ids(assign_common_ids(df, SALT))
    assert ids[("CORE", "CB1")] != ids[("CORE", "CB2")]


def test_records_without_dob_are_never_merged(spark):
    df = _customers(spark, [
        ("CORE", "CB1", "ASHA RAO", None, None, None, None, None, None),
        ("CARDS", "CC1", "ASHA RAO", None, None, None, None, None, None),
    ])
    keyed = add_match_key(df, SALT).collect()
    assert keyed[0]["match_key"] != keyed[1]["match_key"]
    assert len(set(_ids(assign_common_ids(df, SALT)).values())) == 2


def test_ids_have_expected_format_and_start_at_one(spark):
    df = _customers(spark, [("CORE", "CB1", "ASHA RAO", D, None, None, None, None, None)])
    assert _ids(assign_common_ids(df, SALT))[("CORE", "CB1")] == "C360-00000001"


def test_numbering_is_deterministic(spark):
    rows = [("CORE", f"CB{i}", f"NAME {i}", D, None, None, None, None, None) for i in range(20)]
    assert _ids(assign_common_ids(_customers(spark, rows), SALT)) == _ids(
        assign_common_ids(_customers(spark, list(reversed(rows))), SALT)
    )


def test_existing_customers_keep_their_id_and_new_ones_continue_numbering(spark):
    run1 = _customers(spark, [
        ("CORE", "CB1", "ASHA RAO", D, None, None, None, None, None),
        ("CORE", "CB2", "RAVI RAO", D, None, None, None, None, None),
    ])
    xref1 = assign_common_ids(run1, SALT)
    first = _ids(xref1)

    run2 = _customers(spark, [
        ("CORE", "CB1", "ASHA RAO", D, None, None, None, None, None),
        ("CORE", "CB2", "RAVI RAO", D, None, None, None, None, None),
        ("CARDS", "CC9", "RAVI RAO", D, None, None, None, None, None),  # known person, new system
        ("CORE", "CB3", "NEHA RAO", D, None, None, None, None, None),   # brand new person
    ])
    second = _ids(assign_common_ids(run2, SALT, previous_xref=xref1))

    assert second[("CORE", "CB1")] == first[("CORE", "CB1")]
    assert second[("CARDS", "CC9")] == first[("CORE", "CB2")]
    assert second[("CORE", "CB3")] == "C360-00000003"


def test_golden_record_takes_latest_non_null_value_per_attribute(spark):
    df = _customers(spark, [
        ("CORE", "CB1", "ASHA RAO", D, "9000000001", "old@x.com", "1, MG ROAD", "Pune",
         datetime(2026, 1, 1)),
        ("CARDS", "CC1", "ASHA RAO", D, "9000000009", "new@x.com", None, "Mumbai",
         datetime(2026, 6, 1)),
    ])
    golden = build_golden_record(df, assign_common_ids(df, SALT)).first()
    assert golden["email"] == "new@x.com"        # newest wins
    assert golden["city"] == "Mumbai"
    assert golden["address"] == "1, MG ROAD"     # cards has no address, so core's is kept
    assert golden["source_systems"] == ["CARDS", "CORE"]
    assert golden["source_record_count"] == 2
    assert golden["last_updated_at"] == datetime(2026, 6, 1)


def test_golden_record_tie_goes_to_core_banking(spark):
    ts = datetime(2026, 1, 1)
    df = _customers(spark, [
        ("CARDS", "CC1", "ASHA RAO", D, None, "cards@x.com", None, None, ts),
        ("CORE", "CB1", "ASHA RAO", D, None, "core@x.com", None, None, ts),
    ])
    assert build_golden_record(df, assign_common_ids(df, SALT)).first()["email"] == "core@x.com"


def test_golden_record_has_one_row_per_customer(spark):
    rows = [("CORE", f"CB{i}", f"NAME {i % 5}", D, None, None, None, None, datetime(2026, 1, 1))
            for i in range(15)]
    df = _customers(spark, rows)
    assert build_golden_record(df, assign_common_ids(df, SALT)).count() == 5


def test_match_key_cannot_be_rebuilt_without_the_salt(spark):
    df = _customers(spark, [("CORE", "CB1", "ASHA RAO", D, None, None, None, None, None)])
    key = add_match_key(df, SALT).first()["match_key"]
    assert key != hashlib.sha256(b"ASHA RAO|1990-01-01").hexdigest()
    assert key != add_match_key(df, "another-salt-99").first()["match_key"]


def _person(system, source_id, name, dob=D):
    return (system, source_id, name, dob, None, None, None, None, None)


def test_id_of_a_customer_missing_from_a_run_is_never_given_to_someone_else(spark):
    asha, ravi = _person("CORE", "CB1", "ASHA RAO"), _person("CORE", "CB2", "RAVI RAO")
    xref1 = assign_common_ids(_customers(spark, [asha, ravi]), SALT)
    first = _ids(xref1)
    last = max(first, key=first.get)
    stays = asha if last == ("CORE", "CB2") else ravi

    xref2 = assign_common_ids(_customers(spark, [stays]), SALT, previous_xref=xref1)
    run3 = _customers(spark, [stays, _person("CORE", "CB3", "NEHA RAO")])
    third = _ids(assign_common_ids(run3, SALT, previous_xref=xref2))

    assert third[("CORE", "CB3")] == "C360-00000003"
    assert third[last] == first[last]


def test_correcting_a_name_keeps_the_customer_id(spark):
    xref1 = assign_common_ids(_customers(spark, [_person("CORE", "CB1", "ASHA RAO")]), SALT)
    run2 = _customers(spark, [
        _person("CORE", "CB1", "ASHA REDDY"),
        _person("CARDS", "CC1", "ASHA REDDY"),  # new record that matches the corrected name
    ])
    ids = _ids(assign_common_ids(run2, SALT, previous_xref=xref1))
    assert ids == {("CORE", "CB1"): "C360-00000001", ("CARDS", "CC1"): "C360-00000001"}


def test_two_people_merged_by_mistake_are_split_when_one_is_corrected(spark):
    other_dob = date(1992, 5, 5)
    run1 = _customers(spark, [_person("CORE", "CB1", "ASHA RAO"), _person("CORE", "CB2", "ASHA RAO")])
    xref1 = assign_common_ids(run1, SALT)
    run2 = _customers(spark, [
        _person("CORE", "CB1", "ASHA RAO"), _person("CORE", "CB2", "ASHA RAO", other_dob),
    ])
    ids = _ids(assign_common_ids(run2, SALT, previous_xref=xref1))
    assert ids == {("CORE", "CB1"): "C360-00000001", ("CORE", "CB2"): "C360-00000002"}


def test_unreadable_birth_date_for_one_day_does_not_split_the_customer(spark):
    good = _customers(spark, [_person("CORE", "CB1", "ASHA RAO"), _person("CARDS", "CC1", "ASHA RAO")])
    bad = _customers(spark, [_person("CORE", "CB1", "ASHA RAO", None), _person("CARDS", "CC1", "ASHA RAO")])
    xref1 = assign_common_ids(good, SALT)
    xref2 = assign_common_ids(bad, SALT, previous_xref=xref1)
    xref3 = assign_common_ids(good, SALT, previous_xref=xref2)
    assert _ids(xref2) == _ids(xref3) == _ids(xref1)


def test_corrected_customer_keeps_the_id_when_their_other_record_has_left_the_feed(spark):
    run1 = _customers(spark, [_person("CORE", "CB1", "ASHA RAO"), _person("CARDS", "CC1", "ASHA RAO")])
    run2 = _customers(spark, [_person("CORE", "CB1", "ASHA REDDY")])
    xref2 = assign_common_ids(run2, SALT, previous_xref=assign_common_ids(run1, SALT))
    assert set(_ids(xref2).values()) == {"C360-00000001"}

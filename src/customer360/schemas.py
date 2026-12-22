"""Raw source schemas.

Bronze keeps every column as a string, exactly as delivered. Parsing and typing
happen in silver, so a bad value never stops the raw load.
"""

from __future__ import annotations

from pyspark.sql.types import StringType, StructField, StructType

SOURCE_COLUMNS: dict[str, list[str]] = {
    "core_banking_customers": [
        "cust_no", "full_name", "dob", "mobile", "email", "address", "city", "updated_at",
    ],
    "cards_customers": [
        "card_cust_id", "first_name", "last_name", "birth_date", "phone", "email_id", "city",
        "updated_at",
    ],
    "loans_customers": [
        "loan_cust_ref", "customer_name", "date_of_birth", "contact_no", "email", "address",
        "city", "updated_at",
    ],
    "accounts": [
        "account_id", "source_system", "source_customer_id", "account_type", "balance",
        "opened_date",
    ],
    "transactions": ["txn_id", "account_id", "txn_ts", "amount", "txn_type", "channel"],
}

SOURCE_SYSTEM: dict[str, str] = {
    "core_banking_customers": "CORE",
    "cards_customers": "CARDS",
    "loans_customers": "LOANS",
    "accounts": "CORE",
    "transactions": "CORE",
}


def raw_schema(table: str) -> StructType:
    if table not in SOURCE_COLUMNS:
        raise KeyError(f"Unknown source table: {table}")
    return StructType([StructField(c, StringType(), True) for c in SOURCE_COLUMNS[table]])

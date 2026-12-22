"""Silver layer, step 3: mask PII before anything reaches gold.

- name, email, address -> salted SHA-256 tokens. The same input always gives the
  same token, so masked tables can still be joined, but without the salt a token
  can't be looked up from a list of known names.
- mobile -> last four digits only (XXXXXX3210), enough for a call-centre check.
- date of birth -> birth year.

The salt must come from a secret store (Databricks secret scope or an
environment variable), never from code.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

MIN_SALT_LENGTH = 8
MASKED_EMAIL_DOMAIN = "masked.example"
MASKED_MOBILE_PATTERN = r"^X{6}[0-9]{4}$"
TOKEN_LENGTH = 12

PII_COLUMNS = ["full_name", "dob", "mobile", "email", "address"]


def validate_salt(salt: str | None) -> str:
    if not salt or len(salt) < MIN_SALT_LENGTH:
        raise ValueError(f"Masking salt must be at least {MIN_SALT_LENGTH} characters")
    return salt


def _col(c: Column | str) -> Column:
    return F.col(c) if isinstance(c, str) else c


def hash_token(col: Column | str, salt: str, prefix: str) -> Column:
    c = _col(col)
    digest = F.sha2(F.concat(F.lit(salt), F.lit("|"), c.cast("string")), 256)
    return F.when(c.isNotNull(), F.concat(F.lit(prefix), F.upper(F.substring(digest, 1, TOKEN_LENGTH))))


def mask_mobile(col: Column | str) -> Column:
    c = _col(col)
    return F.when(F.length(c) == 10, F.concat(F.lit("XXXXXX"), F.substring(c, 7, 4)))


def mask_email(col: Column | str, salt: str) -> Column:
    c = _col(col)
    digest = F.sha2(F.concat(F.lit(salt), F.lit("|"), F.lower(c)), 256)
    local = F.concat(F.lit("user_"), F.substring(digest, 1, 10))
    return F.when(c.isNotNull(), F.concat(local, F.lit("@" + MASKED_EMAIL_DOMAIN)))


def mask_customers(golden: DataFrame, salt: str) -> DataFrame:
    """Replace every PII column of the golden record with its masked form."""
    salt = validate_salt(salt)
    masked = (
        golden.withColumn("name_token", hash_token("full_name", salt, "N_"))
        .withColumn("mobile_masked", mask_mobile("mobile"))
        .withColumn("email_masked", mask_email("email", salt))
        .withColumn("address_token", hash_token("address", salt, "A_"))
        .withColumn("birth_year", F.year("dob"))
    )
    return masked.drop(*PII_COLUMNS)

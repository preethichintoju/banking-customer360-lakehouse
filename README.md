# Banking Customer 360 Lakehouse

A PySpark pipeline that builds a single view of each bank customer from three
source systems (core banking, cards and loans), masks personal data, keeps
address history with SCD Type 2 and checks data quality on every run. It runs
locally on Parquet and on Databricks with Unity Catalog and Delta Lake.

I built this to move the kind of work I did on Informatica PowerCenter at a bank
(common customer IDs across systems, PII masking for test environments) onto a
modern lakehouse stack. All data is synthetic. I used AI tools (Claude) for design
discussion, code drafts, reviews and tests.

![CI](https://github.com/preethichintoju/banking-customer360-lakehouse/actions/workflows/ci.yml/badge.svg)

## What it does

```mermaid
flowchart LR
    subgraph Sources
        A[Core banking<br/>customers]
        B[Cards<br/>customers]
        C[Loans<br/>customers]
        D[Accounts]
        E[Transactions]
    end
    subgraph Bronze
        F[Raw tables<br/>strings + audit columns]
    end
    subgraph Silver
        G[Standardise] --> H[Match customers<br/>common ID] --> I[Golden record] --> J[Mask PII]
    end
    subgraph Gold
        K[dim_customer<br/>SCD Type 2]
        L[customer_360]
        M[city_summary]
    end
    N{{Data quality checks}}
    A & B & C & D & E --> F --> G
    J --> K --> L --> M
    K & L & J --> N
```

| Layer | Tables | What happens |
|---|---|---|
| Bronze | one per source file | The latest batch of files is loaded as-is (all strings) with source system, file path, batch id and load time. |
| Silver | `customers_clean`, `customer_xref`, `customers_masked`, `accounts`, `transactions` | Names, phone numbers, emails and dates are cleaned per source; the same person is matched across systems and given a stable `C360-xxxxxxxx` id; a golden record keeps the latest value of each attribute; PII is masked. Transactions build up over time; customers and accounts are full snapshots, and accounts that disappear are kept as closed. |
| Gold | `dim_customer`, `customer_360`, `city_summary`, `dq_results` | Customer dimension with address/contact history, one row per customer with deposits, loans, card dues and 90-day activity, and a city summary. |

### Matching customers across systems

Each system stores the same person differently:

| System | Name | Date of birth | Mobile |
|---|---|---|---|
| Core banking | `Priya Sharma` | `1994-08-15` | `9876543210` |
| Cards | `PRIYA` / ` sharma ` | `15-08-1994` | `+91 98765 43210` |
| Loans | `PRIYA  SHARMA` | `1994/08/15` | `098765-43210` |

After cleaning, records with the same name and date of birth get the same
common id. Records missing either value are never merged.

Ids are permanent:

- A customer keeps the same id if their name or date of birth is corrected, and an
  id is never given to someone else, even if its customer is missing from a feed.
- If only some of a customer's records are corrected, those are split off, because
  mixing up two bank customers is worse than having one of them twice.
- Two ids that end up with the same name and date of birth are not merged
  automatically. A quality check lists them as a warning for a manual look.

### PII masking

| Column | Masked as | Example |
|---|---|---|
| Name | salted SHA-256 token | `N_4B85C79C86F7` |
| Email | salted token at a fake domain | `user_0baf93799a@masked.example` |
| Address | salted SHA-256 token | `A_D47BE1D4B6CB` |
| Mobile | last four digits | `XXXXXX0471` |
| Date of birth | birth year | `1994` |

Tokens are deterministic, so masked tables can still be joined and address
changes can still be detected for SCD2, but without the salt a token can't be
looked up from a list of known names. The key used to match customers is salted for
the same reason. `silver.customers_clean` and the bronze tables do hold raw values, so
in a real bank only the pipeline should have access to them. A data quality check confirms that no raw
value appears in the masked table.

### SCD Type 2

`address_token`, `city`, `mobile_masked` and `email_masked` are tracked. When
one changes, the current row is closed the day before the new version starts:

| common_customer_id | city | effective_from | effective_to | is_current |
|---|---|---|---|---|
| C360-00000001 | Bengaluru | 2026-12-01 | 2026-12-15 | false |
| C360-00000001 | Mumbai | 2026-12-16 | | true |

If a customer changes twice on the same day, that day's version is corrected in place.
A change dated before the current version is rejected, so history can't be damaged by
loading files in the wrong order.

There are two implementations of the same rules in [`scd2.py`](src/customer360/scd2.py):
`apply_scd2()` uses plain DataFrames (local runs and unit tests) and
`merge_scd2_delta()` uses a single Delta `MERGE` on Databricks, so only changed
rows are touched. Tests run both on the same loads and check they agree.

### Data quality

Checks run at two points, and each lists all its failures at once.

Before a batch is added to any table that keeps history:

- customer and account files are not empty, and keys are not blank
- at most 5% unreadable values per source (names, dates, contact details, amounts)

Ids, address history and transactions are permanent, so a broken feed is stopped here.
After gold is built, these are checked again with the rest, and all results are saved in
`gold.dq_results`:

- source-to-target row counts from bronze to silver
- uniqueness on keys
- masked mobile format, and no raw PII values in the masked table
- referential integrity (transactions → accounts, accounts → customers)
- exactly one current row per customer and valid effective dates in the dimension

Accounts that can't be linked to a customer and possible duplicate customers are logged
as warnings instead of stopping the run.

## Results on the sample data

500 customers, two daily batches (`make data` then `make run`):

| | Rows |
|---|---|
| Source customer records (core + cards + loans) | 510 + 245 + 150 |
| Records in the crosswalk after de-duplication | 895 |
| Customers after matching | 500 (177 in one system, 251 in two, 72 in three) |
| `dim_customer` after batch 2 | 551 (51 customers moved) |
| Transactions kept from both batches | 5,451 |
| Data quality checks | 29 passed |

A local run of all four stages on this data takes about 10 seconds.

## Running it locally

Needs Python 3.10+ and Java 11 or 17 (for Spark).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

make test          # unit + end-to-end tests
make lint

# generate two batches of sample data and run the pipeline on each
export CUSTOMER360_SALT="any-local-secret"
python -m customer360.datagen --out data/raw/batch1 --customers 500 --batch 1
python -m customer360.datagen --out data/raw/batch2 --customers 500 --batch 2
python -m customer360.pipeline --raw data/raw/batch1 --out data/output --run-date 2026-12-01
python -m customer360.pipeline --raw data/raw/batch2 --out data/output --run-date 2026-12-16
```

Output is written as Parquet under `data/output/{bronze,silver,gold}/`.

## Running it on Databricks

Works on Databricks Free Edition (serverless).

1. Add this repo as a Git folder in the workspace.
2. Create a secret scope with the masking salt, e.g. with the Databricks CLI:
   ```bash
   databricks secrets create-scope customer360
   databricks secrets put-secret customer360 masking_salt
   ```
3. Run `notebooks/00_generate_sample_data` once. It writes two batches to
   `/Volumes/workspace/bronze/raw/`.
4. Run notebooks `01_bronze` → `04_data_quality`, or create a job from
   [`resources/customer360_job.json`](resources/customer360_job.json) (if you
   forked this repo, update `git_url`). Set `raw_dir` to `.../batch2` and a later `run_date` for the
   second load to see SCD2 history.

Tables are created as `workspace.bronze.*`, `workspace.silver.*` and
`workspace.gold.*`. On Databricks the dimension is updated with the Delta MERGE.

## Tests

```
tests/
  test_datagen.py       generator is deterministic, keys line up, batch 2 moves customers
  test_bronze.py        raw schema, audit columns, missing files fail fast
  test_standardize.py   name/mobile/email/date cleaning, bad values become null
  test_identity.py      matching, stable ids across runs, golden record survivorship
  test_masking.py       formats, no raw values left, deterministic tokens, salt required
  test_scd2.py          new/changed/unchanged/missing customers, multi-load history
  test_scd2_delta.py    Delta MERGE gives the same result as the DataFrame version
  test_gold.py          account roll-up, loans vs deposits, 90-day window, zero-fill
  test_quality.py       each check passes and fails when it should
  test_pipeline.py      two batches end to end, stable ids, broken feed stops the run
  test_pipeline_delta.py  the same two batches on Delta tables give the same result
```

The Delta tests need the `delta-spark` jars from Maven Central, so they are
skipped unless `CUSTOMER360_DELTA=1` is set (`pip install -e ".[dev,delta]"`).
GitHub Actions runs them on every push.

## Project layout

```
src/customer360/
  datagen.py        synthetic source files
  schemas.py        raw source columns
  bronze.py         raw ingestion + audit columns
  standardize.py    per-source cleaning into one customer shape
  identity.py       match keys, common ids, golden record
  masking.py        PII masking
  scd2.py           SCD Type 2 (DataFrame and Delta MERGE)
  gold.py           Customer 360 and city summary
  quality.py        data quality checks
  storage.py        local Parquet or Unity Catalog tables
  pipeline.py       stage functions and CLI
notebooks/          Databricks notebooks (thin wrappers around the package)
resources/          Databricks job definition
```

## Design notes

- **Bronze keeps everything as strings.** A malformed date in one row shouldn't
  stop the raw load; typing happens in silver where bad values become null.
- **`try_to_timestamp` / `try_cast` instead of `to_date` / `cast`.** Databricks
  serverless runs with ANSI mode on, where a bad value would fail the whole job.
- **Matching on name + date of birth only.** Phone numbers and emails change
  more often than people think; date of birth doesn't. Records without a date of
  birth are kept separate rather than risk merging two different people.
- **Customers missing from a snapshot are not deleted** from the dimension. A
  partial feed shouldn't close a customer's history.
- **Card balances are not deposits.** Loans arrive as negative balances but the cards
  system sends the amount owed as a positive number, so gold goes by account type.
- **Notebooks hold no logic.** Everything is in the package so it can be unit
  tested without a cluster.

## Possible next steps

- Fuzzy name matching (Jaro-Winkler) for misspelt names
- Auto Loader for incremental file arrival instead of full snapshots
- A Lakeflow Declarative Pipelines version using expectations for the quality rules
- A Databricks SQL dashboard on `customer_360`

## Tech

Python, PySpark 3.5, Spark SQL, Delta Lake, Databricks (Unity Catalog, Jobs),
pytest, ruff, GitHub Actions.

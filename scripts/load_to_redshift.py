"""Load raw Chicago crime CSVs from S3 into Redshift through a validation gate.

Flow
1. COPY every file under s3://<bucket>/raw/ into chicago_raw.crimes_incoming.
2. Validate the incoming table: row count, duplicate ids, null rates, and
   shrinkage compared with what is currently in production.
3. Only if every check passes, replace the contents of chicago_raw.crimes with the
   incoming rows in a single transaction. Otherwise exit non-zero and leave the
   production table untouched.

Required environment variables:
    REDSHIFT_HOST, REDSHIFT_USER, REDSHIFT_PASSWORD,
    REDSHIFT_IAM_ROLE_ARN (role attached to the workgroup with S3 read access),
    S3_BUCKET
Optional: REDSHIFT_DB (default dev), REDSHIFT_PORT (default 5439),
          AWS_DEFAULT_REGION (default us-east-1)
"""
import logging
import os
import re
import sys

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
log = logging.getLogger("load_gate")

PROD = "chicago_raw.crimes"
INCOMING = "chicago_raw.crimes_incoming"

MIN_ROWS = 1000
MAX_SHRINK = 0.10  # reject a load that has >10% fewer rows than production
# Maximum allowed share of NULLs per column (same limits as the Airflow check).
NULL_LIMITS = {"id": 0.001, "date": 0.001, "primary_type": 0.001, "district": 0.01}

REQUIRED_ENV = [
    "REDSHIFT_HOST",
    "REDSHIFT_USER",
    "REDSHIFT_PASSWORD",
    "REDSHIFT_IAM_ROLE_ARN",
    "S3_BUCKET",
]

BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.\-]{1,61}[a-z0-9]$")
ROLE_RE = re.compile(r"^arn:aws:iam::\d{12}:role/[\w+=,.@/\-]+$")
REGION_RE = re.compile(r"^[a-z0-9\-]+$")


def copy_sql(bucket: str, role_arn: str, region: str) -> str:
    """Build the COPY statement, refusing values that are not plain bucket/ARN/region strings."""
    if not BUCKET_RE.match(bucket):
        raise ValueError("S3_BUCKET is not a valid bucket name")
    if not ROLE_RE.match(role_arn):
        raise ValueError("REDSHIFT_IAM_ROLE_ARN is not a valid IAM role ARN")
    if not REGION_RE.match(region):
        raise ValueError("AWS_DEFAULT_REGION is not a valid region")
    return (
        f"COPY {INCOMING} FROM 's3://{bucket}/raw/' "
        f"IAM_ROLE '{role_arn}' "
        f"CSV IGNOREHEADER 1 BLANKSASNULL EMPTYASNULL REGION '{region}'"
    )


def evaluate_checks(stats: dict, prod_rows: int) -> list:
    """Return a list of failure messages; an empty list means the load may be promoted.

    stats = {"total": int, "distinct_ids": int, "nulls": {column: null_count}}
    """
    total = stats["total"]
    if total < MIN_ROWS:
        return [f"only {total} rows loaded, expected at least {MIN_ROWS}"]

    failures = []
    duplicates = (total - stats["nulls"]["id"]) - stats["distinct_ids"]
    if duplicates > 0:
        failures.append(f"{duplicates} duplicate id values ({total} rows, {stats['distinct_ids']} distinct ids)")

    for column, limit in NULL_LIMITS.items():
        rate = stats["nulls"][column] / total
        if rate > limit:
            failures.append(f"null rate for {column} is {rate:.4%}, limit is {limit:.2%}")

    if prod_rows and total < prod_rows * (1 - MAX_SHRINK):
        failures.append(f"{total} rows is more than {MAX_SHRINK:.0%} below the {prod_rows} rows in production")

    return failures


def collect_stats(cur) -> dict:
    null_exprs = ", ".join(f'SUM(CASE WHEN "{c}" IS NULL THEN 1 ELSE 0 END)' for c in NULL_LIMITS)
    cur.execute(f"SELECT COUNT(*), COUNT(DISTINCT id), {null_exprs} FROM {INCOMING}")
    row = cur.fetchone()
    return {
        "total": int(row[0]),
        "distinct_ids": int(row[1]),
        "nulls": {c: int(row[2 + i] or 0) for i, c in enumerate(NULL_LIMITS)},
    }


def promote(conn) -> None:
    """Replace production with the incoming rows atomically."""
    conn.autocommit = False
    cur = conn.cursor()
    try:
        cur.execute(f"DELETE FROM {PROD}")
        cur.execute(f"INSERT INTO {PROD} SELECT * FROM {INCOMING}")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True


def connect():
    import redshift_connector  # imported here so the checks can be unit-tested without it

    return redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.getenv("REDSHIFT_PORT", "5439")),
        database=os.getenv("REDSHIFT_DB", "dev"),
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
    )


def main() -> int:
    missing = [v for v in REQUIRED_ENV if not os.getenv(v)]
    if missing:
        log.error("Missing environment variables: %s", ", ".join(missing))
        return 2

    sql = copy_sql(
        os.environ["S3_BUCKET"],
        os.environ["REDSHIFT_IAM_ROLE_ARN"],
        os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    )

    conn = connect()
    conn.autocommit = True
    cur = conn.cursor()

    cur.execute(f"CREATE TABLE IF NOT EXISTS {INCOMING} (LIKE {PROD})")
    cur.execute(f"TRUNCATE TABLE {INCOMING}")
    log.info("Loading s3://%s/raw/ into %s", os.environ["S3_BUCKET"], INCOMING)
    cur.execute(sql)

    stats = collect_stats(cur)
    cur.execute(f"SELECT COUNT(*) FROM {PROD}")
    prod_rows = int(cur.fetchone()[0])
    log.info("Incoming: %s rows, %s distinct ids. Production currently has %s rows.",
             stats["total"], stats["distinct_ids"], prod_rows)

    failures = evaluate_checks(stats, prod_rows)
    if failures:
        for failure in failures:
            log.error("GATE FAILED: %s", failure)
        log.error("Production table %s was NOT changed. Inspect %s.", PROD, INCOMING)
        return 1

    promote(conn)
    log.info("Gate passed. %s now has %s rows.", PROD, stats["total"])

    cur = conn.cursor()
    cur.execute(f"ANALYZE {PROD}")
    cur.execute(f"TRUNCATE TABLE {INCOMING}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

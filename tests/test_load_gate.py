import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import load_to_redshift as gate  # noqa: E402

BUCKET = "my-bucket"
ROLE = "arn:aws:iam::123456789012:role/redshift-s3-role"


def good_stats(total=2_600_000):
    return {"total": total, "distinct_ids": total, "nulls": {"id": 0, "date": 0, "primary_type": 0, "district": 32}}


def test_clean_load_passes():
    assert gate.evaluate_checks(good_stats(), prod_rows=2_600_000) == []


def test_first_load_into_empty_production_passes():
    assert gate.evaluate_checks(good_stats(), prod_rows=0) == []


def test_double_load_is_rejected():
    stats = good_stats(5_200_000)
    stats["distinct_ids"] = 2_600_000
    failures = gate.evaluate_checks(stats, prod_rows=2_600_000)
    assert any("duplicate id" in f for f in failures)


def test_too_few_rows_is_rejected():
    assert gate.evaluate_checks(good_stats(10), prod_rows=0)


def test_null_primary_type_is_rejected():
    stats = good_stats(100_000)
    stats["nulls"]["primary_type"] = 500
    assert any("primary_type" in f for f in gate.evaluate_checks(stats, prod_rows=0))


def test_known_district_nulls_are_tolerated():
    stats = good_stats(2_600_000)
    stats["nulls"]["district"] = 26_000  # exactly 1%
    assert gate.evaluate_checks(stats, prod_rows=0) == []


def test_large_shrink_is_rejected_but_small_shrink_is_not():
    assert any("below" in f for f in gate.evaluate_checks(good_stats(2_000_000), prod_rows=2_600_000))
    assert gate.evaluate_checks(good_stats(2_500_000), prod_rows=2_600_000) == []


def test_copy_sql_rejects_unsafe_values():
    with pytest.raises(ValueError):
        gate.copy_sql("bucket'; DROP TABLE x;--", ROLE, "us-east-1")
    with pytest.raises(ValueError):
        gate.copy_sql(BUCKET, "not-an-arn", "us-east-1")
    with pytest.raises(ValueError):
        gate.copy_sql(BUCKET, ROLE, "us east 1")
    assert "s3://my-bucket/raw/" in gate.copy_sql(BUCKET, ROLE, "us-east-1")


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._result = None

    def execute(self, sql):
        self.conn.log.append(sql)
        if sql.startswith("SELECT COUNT(*), COUNT(DISTINCT id)"):
            n = self.conn.incoming
            self._result = (n, self.conn.distinct, 0, 0, 0, 0)
        elif sql.startswith("SELECT COUNT(*) FROM chicago_raw.crimes"):
            self._result = (self.conn.prod,)

    def fetchone(self):
        return self._result


class FakeConn:
    def __init__(self, incoming, distinct, prod):
        self.incoming, self.distinct, self.prod = incoming, distinct, prod
        self.log = []
        self.autocommit = False

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.log.append("COMMIT")

    def rollback(self):
        self.log.append("ROLLBACK")


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("REDSHIFT_HOST", "h")
    monkeypatch.setenv("REDSHIFT_USER", "u")
    monkeypatch.setenv("REDSHIFT_PASSWORD", "p")
    monkeypatch.setenv("REDSHIFT_IAM_ROLE_ARN", ROLE)
    monkeypatch.setenv("S3_BUCKET", BUCKET)


def run_main(monkeypatch, conn):
    monkeypatch.setattr(gate, "connect", lambda: conn)
    return gate.main()


def test_main_promotes_when_gate_passes(monkeypatch, env):
    conn = FakeConn(incoming=2_600_000, distinct=2_600_000, prod=2_600_000)
    assert run_main(monkeypatch, conn) == 0
    deletes = [i for i, s in enumerate(conn.log) if s.startswith("DELETE FROM chicago_raw.crimes")]
    inserts = [i for i, s in enumerate(conn.log) if s.startswith("INSERT INTO chicago_raw.crimes")]
    commit = conn.log.index("COMMIT")
    assert deletes and inserts and deletes[0] < inserts[0] < commit
    assert any(s.startswith("COPY chicago_raw.crimes_incoming") for s in conn.log)


def test_main_never_touches_production_when_gate_fails(monkeypatch, env):
    conn = FakeConn(incoming=5_200_000, distinct=2_600_000, prod=2_600_000)  # the double load
    assert run_main(monkeypatch, conn) == 1
    assert not any(s.startswith(("DELETE", "INSERT")) for s in conn.log)
    assert "COMMIT" not in conn.log


def test_main_reports_missing_environment(monkeypatch):
    for name in gate.REQUIRED_ENV:
        monkeypatch.delenv(name, raising=False)
    assert gate.main() == 2

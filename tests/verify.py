"""Validate the public results or compare them with a fresh Fabric export."""
import csv
import sqlite3
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
FIELDS = "month_end district service priority intake closures open_count aged vintage".split()


def read_rows(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return sorted(tuple(r[k] for k in FIELDS) for r in csv.DictReader(f))


def check(path):
    rows = read_rows(path)
    assert len(rows) == 4800 and rows == read_rows(DATA / "nb311_gold.csv")
    db = sqlite3.connect(":memory:")
    db.execute("""CREATE TABLE nb311_gold (
        month_end TEXT, district TEXT, service TEXT, priority TEXT,
        intake INTEGER, closures INTEGER, open_count INTEGER, aged INTEGER, vintage TEXT,
        PRIMARY KEY(month_end, district, service, priority, vintage))""")
    db.executemany("INSERT INTO nb311_gold VALUES (?,?,?,?,?,?,?,?,?)", rows)
    assert db.execute("""SELECT vintage, COUNT(DISTINCT month_end), COUNT(*)
        FROM nb311_gold GROUP BY vintage ORDER BY vintage""").fetchall() == [
        ("A", 12, 960), ("B", 24, 1920), ("C", 24, 1920)]
    # The warehouse script uses T-SQL dates. Adapt only those expressions and schema for SQLite.
    sql = (ROOT / "sql/Review.sql").read_text(encoding="utf-8").replace("dbo.", "")
    sql = sql.replace("CAST('20260301' AS date)", "'20260301'").replace("CAST(NULL AS date)", "NULL")
    sql = sql.replace("DATEDIFF(day,opened,'20260331')", "age_days(opened)")
    db.create_function("age_days", 1, lambda d: (date(2026, 3, 31) - date.fromisoformat(d)).days)
    rankings, balance_errors, totals, duplicates, boundary_errors = [
        db.execute(q).fetchall() for q in sql.split(";") if q.strip()]
    assert not (balance_errors or duplicates or boundary_errors)
    assert len(rankings) == 40 and rankings[0] == ("Eastbank", "Roads", 1621, 1239, -382, 1, 83, 1951, 63.51, 1)
    with (DATA / "Ranking.csv").open(newline="") as f:
        assert list(csv.reader(f))[1:] == [list(map(str, row)) for row in rankings]
    assert totals[0][2:] == totals[1][2:]
    assert totals[-2][2:] == (46630, 46535, 19250, 4029, 175)
    assert totals[-1][2:] == (46630, 50535, 15250, 3119, 145)
    monthly = db.execute("""SELECT month_end, SUM(intake), SUM(closures),
        SUM(open_count), SUM(aged), SUM(CASE WHEN priority='P1' THEN aged ELSE 0 END)
        FROM nb311_gold WHERE vintage='C' GROUP BY month_end ORDER BY month_end""").fetchall()
    with (DATA / "monthly.csv").open(newline="") as f:
        controls = list(csv.DictReader(f))
    assert len(monthly) == len(controls) == 24
    requests = 0
    for row, ref in zip(monthly, controls):
        requests += row[1]
        assert requests == int(ref["requests"])
        assert list(map(str, row)) == [ref[k] for k in "month_end intake closures open aged urgent_aged".split()]
    assert requests == 1_000_000
    db.close()
    print("PASS | 24 months | 40 teams | 1,000,000 requests | 15,250 open | 3,119 aged")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without Python optimization to enable assertions.")
    check(Path(sys.argv[1]) if len(sys.argv) > 1 else DATA / "nb311_gold.csv")

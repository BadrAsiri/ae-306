"""Qafila margin mart, end to end: your capstone pipeline.

    cd labs
    uv run python capstone/pipeline.py                  # the whole pipeline, November batch fixed
    uv run python capstone/pipeline.py --batch broken   # the contract must block: the mart is not refreshed
    uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild one month only

Each step below names the lab whose code it reuses. The run writes labs/artifacts/capstone/run_report.json
(row counts, test results and run time per step). The brief and the rubric are in capstone/README.md.
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

LABS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(LABS))

import qafila as Q  # noqa: E402
import contract_gate as G  # noqa: E402

OUT = Q.ARTIFACTS / "capstone"
DB = OUT / "qafila.duckdb"
ANALYST_DB = OUT / "analyst.duckdb"
ICEBERG = OUT / "iceberg"
CONTRACT = LABS / "contracts" / "supplier_prices.odcs.yaml"
REGISTER = Path(__file__).resolve().parent / "classification_register.csv"
RUN_ID = uuid.uuid4().hex[:8]
REPORT: dict = {"run_id": RUN_ID, "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "steps": [], "row_counts": {}, "tests": {}}


def step(fn):
    """Run a step, time it, and record it in the report; a step not built yet is reported, not fatal."""
    def run(*args, **kwargs):
        t = time.perf_counter()
        try:
            result = fn(*args, **kwargs)
            status = "done"
        except NotImplementedError as e:
            result, status = None, f"not built yet ({e})"
        REPORT["steps"].append({"step": fn.__name__, "status": status, "seconds": round(time.perf_counter() - t, 2)})
        print(f"{fn.__name__:24s} {status} in {REPORT['steps'][-1]['seconds']} s")
        return result
    return run


def one(con, sql: str, params=None):
    return con.execute(sql, params or []).fetchall()[0][0]


@step
def land_raw():
    """Raw layer: the nightly extracts as they arrived (supplied)."""
    OUT.mkdir(parents=True, exist_ok=True)
    con = Q.warehouse(DB, history=False)
    con.execute("CREATE OR REPLACE VIEW products AS SELECT * FROM raw.products")
    con.close()


# ------------------------------------------------------------------------------------------------- ingestion
PRICE_COLS = ["price_id", "product_id", "supplier_name", "cost", "currency", "unit", "valid_from", "updated_at", "incoterm"]


def get_with_retry(url: str, params: dict, max_retries: int = 3) -> dict:
    """One page. A 429 waits Retry-After and asks again; a 503 or a dropped connection is retried with backoff."""
    import requests
    attempt = 0
    while True:
        try:
            r = requests.get(url, params=params, timeout=10)
        except requests.ConnectionError:
            r = None
        if r is not None and r.status_code == 429:
            REPORT["api"]["throttled"] += 1
            time.sleep(float(r.headers.get("Retry-After", "1")))
            continue
        if r is None or r.status_code >= 500:
            attempt += 1
            if attempt > max_retries:
                raise RuntimeError(f"supplier API still failing after {max_retries} retries")
            REPORT["api"]["retries"] += 1
            time.sleep(0.2 * 2 ** (attempt - 1))
            continue
        r.raise_for_status()
        return r.json()


def fetch_since(base_url: str, since: str) -> list[dict]:
    """Follow the pages from updated_since until next_cursor is null (Lab 2.1)."""
    records, params = [], {"updated_since": since}
    while True:
        page = get_with_retry(f"{base_url}/prices", params)
        records += page["data"]
        if not page["next_cursor"]:
            return records
        params = {"cursor": page["next_cursor"]}


def load_prices(con, base_url: str) -> int:
    """Rows and cursor in one transaction: the key (price_id, updated_at) makes a repeat insert nothing."""
    row = con.execute("SELECT cursor FROM raw._load_state WHERE source = 'supplier_prices'").fetchall()
    since = row[0][0] if row else ""
    new = fetch_since(base_url, since)
    before = one(con, "SELECT count(*) FROM raw.supplier_prices")
    con.execute("BEGIN TRANSACTION")
    if new:
        con.executemany(f"INSERT OR IGNORE INTO raw.supplier_prices ({', '.join(PRICE_COLS)}) "
                        f"VALUES ({', '.join('?' * len(PRICE_COLS))})", [[r.get(c) for c in PRICE_COLS] for r in new])
        con.execute("INSERT OR REPLACE INTO raw._load_state VALUES ('supplier_prices', ?, now())",
                    [max(r["updated_at"] for r in new)])
    con.execute("COMMIT")
    return one(con, "SELECT count(*) FROM raw.supplier_prices") - before


@step
def ingest_supplier_api() -> int:
    """Incremental, idempotent load of the supplier price API: a key per version and a stored cursor (Lab 2.1)."""
    REPORT["api"] = {"retries": 0, "throttled": 0}
    api = Q.SupplierAPI(release=2, fail_first=2)        # the source answers 503 to its first two requests
    try:
        with Q.connect(DB) as con:
            con.execute("""CREATE TABLE IF NOT EXISTS raw.supplier_prices (
                price_id VARCHAR, product_id VARCHAR, supplier_name VARCHAR, cost VARCHAR, currency VARCHAR,
                unit VARCHAR, valid_from DATE, updated_at TIMESTAMPTZ, incoterm VARCHAR,
                loaded_at TIMESTAMPTZ DEFAULT now(), PRIMARY KEY (price_id, updated_at))""")
            con.execute("CREATE TABLE IF NOT EXISTS raw._load_state (source VARCHAR PRIMARY KEY, cursor VARCHAR, updated TIMESTAMPTZ)")
            inserted = load_prices(con, api.url)
            again = load_prices(con, api.url)          # an immediate re-run: must add nothing
    finally:
        api.stop()
    REPORT["api"].update({"inserted": inserted, "inserted_on_rerun": again, "requests": api.requests})
    REPORT["tests"]["api_rerun_adds_nothing"] = again == 0
    print(f"    API: {inserted} new versions, re-run added {again}, {REPORT['api']['retries']} retries, "
          f"{REPORT['api']['throttled']} times throttled")
    return inserted


SUPPLIER_COLS = ["supplier_id", "name_en", "name_ar", "country", "currency", "payment_terms_days", "contact_name",
                 "contact_email", "iban", "contract_ref"]


@step
def ingest_supplier_changes() -> int:
    """Apply the change feed by log position and keep supplier history as a type 2 table (Lab 2.3)."""
    s = Q.posix(Q.RAW / "suppliers")
    cols = ", ".join(SUPPLIER_COLS)
    with Q.connect(DB) as con:
        con.execute(f"CREATE OR REPLACE TABLE raw.supplier_snapshot AS SELECT * FROM read_csv('{s}/suppliers_2026-08-01.csv')")
        con.execute(f"""CREATE OR REPLACE TABLE raw.supplier_changes AS
            SELECT row_number() OVER () AS arrival, op, before, after, source.lsn AS lsn,
                   make_timestamptz(source.ts_ms * 1000) AS changed_at
            FROM read_json('{s}/supplier_changes.jsonl', format = 'newline_delimited')""")
        # one row per log position: redeliveries are identical, any copy may stay
        con.execute("""CREATE OR REPLACE VIEW raw.supplier_events AS
            SELECT DISTINCT ON (lsn) coalesce(after.supplier_id, before.supplier_id) AS supplier_id, * EXCLUDE (arrival)
            FROM raw.supplier_changes ORDER BY lsn, arrival""")

        # current state: latest change per supplier by lsn, merged into the snapshot
        con.execute(f"""CREATE OR REPLACE TABLE raw.suppliers AS SELECT {cols} FROM raw.supplier_snapshot""")
        con.execute("""CREATE OR REPLACE TABLE raw._supplier_latest AS
            SELECT supplier_id AS sid, op, after.* FROM raw.supplier_events
            QUALIFY row_number() OVER (PARTITION BY supplier_id ORDER BY lsn DESC) = 1""")
        con.execute(f"""MERGE INTO raw.suppliers AS t USING raw._supplier_latest AS s ON t.supplier_id = s.sid
            WHEN MATCHED AND s.op = 'd' THEN DELETE
            WHEN MATCHED THEN UPDATE SET {', '.join(f'{c} = s.{c}' for c in SUPPLIER_COLS[1:])}
            WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT ({cols}) VALUES ({', '.join('s.' + c for c in SUPPLIER_COLS)})""")

        # history: every version, valid_from inclusive, valid_to exclusive (NULL = current)
        con.execute(f"""CREATE OR REPLACE TABLE raw.supplier_history AS
            WITH versions AS (
              SELECT {cols}, TIMESTAMPTZ '2026-08-01 00:00:00+03' AS valid_from, 0 AS lsn, false AS is_delete
              FROM raw.supplier_snapshot
              UNION ALL
              SELECT {', '.join('after.' + c for c in SUPPLIER_COLS)}, changed_at, lsn, false
              FROM raw.supplier_events WHERE op IN ('c', 'u')
              UNION ALL
              SELECT supplier_id, {', '.join(['NULL'] * (len(SUPPLIER_COLS) - 1))}, changed_at, lsn, true
              FROM raw.supplier_events WHERE op = 'd'),
            ranged AS (
              SELECT *, lead(valid_from) OVER (PARTITION BY supplier_id ORDER BY lsn) AS valid_to FROM versions)
            SELECT {cols}, valid_from, valid_to FROM ranged WHERE NOT is_delete ORDER BY supplier_id, valid_from""")

        feed = one(con, "SELECT count(*) FROM raw.supplier_changes")
        dupes = feed - one(con, "SELECT count(DISTINCT lsn) FROM raw.supplier_changes")
        truth = f"read_csv('{s}/suppliers_2026-10-31.csv')"
        diff = one(con, f"SELECT count(*) FROM (SELECT * FROM raw.suppliers EXCEPT SELECT * FROM {truth})") + \
            one(con, f"SELECT count(*) FROM (SELECT * FROM {truth} EXCEPT SELECT * FROM raw.suppliers)")
        overlaps = one(con, """SELECT count(*) FROM raw.supplier_history a JOIN raw.supplier_history b USING (supplier_id)
            WHERE a.valid_from < b.valid_from
              AND coalesce(a.valid_to, TIMESTAMPTZ '9999-12-31 00:00:00+00') > b.valid_from""")
        current = one(con, "SELECT count(*) FROM raw.supplier_history WHERE valid_to IS NULL")
        versions = one(con, "SELECT count(*) FROM raw.supplier_history")
        suppliers = one(con, "SELECT count(*) FROM raw.suppliers")
    REPORT["supplier_feed"] = {"events": feed, "redelivered": dupes, "versions": versions, "current": current}
    REPORT["tests"]["suppliers_reconcile_with_source"] = diff == 0
    REPORT["tests"]["supplier_history_no_overlap"] = overlaps == 0
    REPORT["tests"]["supplier_history_one_current_per_supplier"] = current == suppliers
    print(f"    feed: {feed} events ({dupes} redelivered) -> {versions} versions, {current} current, {overlaps} overlaps")
    return versions


# ------------------------------------------------------------------------------------------------- the gate
@step
def contract_gate(batch_file: str) -> bool:
    """Land the November batch and run the ODCS contract; True when the refresh may go on (Lab 3.3)."""
    contract = G.load(CONTRACT)
    path = Q.posix(Q.RAW / "supplier_api" / batch_file)
    with Q.connect(DB) as con:
        con.execute(f"CREATE OR REPLACE TABLE raw.supplier_batch AS SELECT * FROM read_json('{path}', format = 'newline_delimited')")
        results = G.run(con, contract, "raw.supplier_batch")
        failed = [r["id"] for r in results if not r["passed"]]
        rows = one(con, "SELECT count(*) FROM raw.supplier_batch")
        if not failed:
            # the batch passed: its versions join the raw history under the same key as the API load
            con.execute(f"""INSERT OR IGNORE INTO raw.supplier_prices ({', '.join(PRICE_COLS)})
                            SELECT {', '.join(PRICE_COLS)} FROM raw.supplier_batch""")
    REPORT["contract"] = {"batch": batch_file, "rows": rows, "checks": len(results), "failed": failed,
                          "results": [{k: r[k] for k in ("id", "value", "passed", "error")} for r in results]}
    REPORT["contract_failed_checks"] = failed
    print(f"    contract on {batch_file}: {len(results) - len(failed)} of {len(results)} checks passed"
          + (f", failed: {failed}" if failed else ""))
    return not failed


# ------------------------------------------------------------------------------------------------- the model
def build_monthly(con, months: list[str]) -> None:
    """The monthly mart, one partition per month: delete the month, insert it again, stamp the run that built it."""
    con.execute("""CREATE TABLE IF NOT EXISTS mart.margin_by_month (month VARCHAR PRIMARY KEY, revenue DECIMAL(18, 2),
        cost DECIMAL(18, 2), margin DECIMAL(18, 2), margin_pct DECIMAL(6, 2), freight DECIMAL(18, 2),
        built_by VARCHAR, built_at TIMESTAMPTZ)""")
    for m in months:
        con.execute("DELETE FROM mart.margin_by_month WHERE month = ?", [m])
        con.execute("""INSERT INTO mart.margin_by_month
            SELECT ?, round(sum(revenue), 2), round(sum(cost), 2), round(sum(revenue) - sum(cost), 2),
                   round(100 * (sum(revenue) - sum(cost)) / sum(revenue), 2), round(sum(freight), 2), ?, now()
            FROM mart.fct_order_line WHERE strftime(order_date, '%Y-%m') = ?""", [m, RUN_ID, m])


def mart_fingerprint() -> dict | None:
    if not DB.exists():
        return None
    with Q.connect(DB) as con:
        if not one(con, "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'mart' AND table_name = 'margin_by_month'"):
            return None
        rows = con.execute("SELECT month, margin, built_by FROM mart.margin_by_month ORDER BY month").fetchall()
    return {m: {"margin": float(v), "built_by": b} for m, v, b in rows}


@step
def build_models(monthly: bool = True) -> dict:
    """Staging, dimensions, the fact at order-line grain and the monthly mart (Labs 3.1 and 3.2)."""
    with Q.connect(DB) as con:
        built = Q.build_models(con)                    # labs/models/*.sql, in dependency order
        months = [r[0] for r in con.execute("SELECT DISTINCT strftime(order_date, '%Y-%m') FROM mart.fct_order_line ORDER BY 1").fetchall()]
        if monthly:
            build_monthly(con, months)
        counts = {t: one(con, f"SELECT count(*) FROM {t}") for t in built}
    print(f"    built {len(built)} models; fact rows {counts['mart.fct_order_line']:,}"
          + ("" if monthly else "; monthly mart left for the backfill"))
    return counts


@step
def backfill(month: str) -> int:
    """After a fix, rebuild one month of the monthly mart and leave the other months as they were (Lab 3.4)."""
    before = mart_fingerprint() or {}
    with Q.connect(DB) as con:
        build_monthly(con, [month])
    after = mart_fingerprint()
    others_untouched = all(after[m]["built_by"] == before[m]["built_by"] for m in before if m != month)
    REPORT["backfill"] = {"month": month, "before": before, "after": after}
    REPORT["tests"]["backfill_rebuilt_one_month_only"] = after[month]["built_by"] == RUN_ID and others_untouched and bool(before)
    print(f"    backfill {month}: rebuilt by run {RUN_ID}; other months untouched: {others_untouched}")
    return 1


# ------------------------------------------------------------------------------------------------- tests
FINANCE_QUESTIONS = {
    "q1_monthly": "SELECT strftime(order_date, '%Y-%m') AS month, {M} {BASE} GROUP BY 1",
    "q2_type_city": "SELECT customer_type, city, {M} {BASE} GROUP BY 1, 2",
    "q3_country_at_order": "SELECT coalesce(s.country, 'Unknown') AS country, {M} {BASE} GROUP BY 1",
    "q4_category_month": "SELECT category, strftime(order_date, '%Y-%m') AS month, {M} {BASE} GROUP BY 1, 2",
    "q5_city_after_freight": "SELECT city, {M}, round(sum(freight), 2) AS freight, "
                             "round(sum(revenue) - sum(cost) - sum(freight), 2) AS margin_after_freight {BASE} GROUP BY 1",
}
BASE = """FROM mart.fct_order_line f JOIN mart.dim_customer c USING (customer_id) JOIN mart.dim_product p USING (product_id)
          LEFT JOIN mart.dim_supplier s USING (supplier_key)"""
M = "round(sum(revenue), 2) AS revenue, round(sum(cost), 2) AS cost, round(sum(revenue) - sum(cost), 2) AS margin"


@step
def run_tests() -> dict:
    """Grain, keys, relationships and the reconciliation with finance's five answers (Lab 3.1)."""
    t = REPORT["tests"]
    with Q.connect(DB) as con:
        # grain: one row per line of a confirmed order, each once
        expected = one(con, """SELECT count(*) FROM (SELECT DISTINCT l.order_id, l.line_no FROM raw.order_lines l
                               JOIN raw.orders o USING (order_id) WHERE o.status = 'confirmed')""")
        rows = one(con, "SELECT count(*) FROM mart.fct_order_line")
        t["fact_grain_unique"] = one(con, "SELECT count(*) FROM (SELECT order_id, line_no FROM mart.fct_order_line GROUP BY ALL HAVING count(*) > 1)") == 0
        t["fact_one_row_per_confirmed_line"] = rows == expected
        # keys of the dimensions
        t["dim_customer_key_unique"] = one(con, "SELECT count(*) - count(DISTINCT customer_id) FROM mart.dim_customer") == 0
        t["dim_product_key_unique"] = one(con, "SELECT count(*) - count(DISTINCT product_id) FROM mart.dim_product") == 0
        t["dim_supplier_key_unique"] = one(con, "SELECT count(*) - count(DISTINCT supplier_key) FROM mart.dim_supplier") == 0
        # relationships: every line finds its customer (the unknown member included), product and supplier version
        t["fact_customer_found"] = one(con, "SELECT count(*) FROM mart.fct_order_line LEFT JOIN mart.dim_customer c USING (customer_id) WHERE c.customer_id IS NULL") == 0
        t["fact_product_found"] = one(con, "SELECT count(*) FROM mart.fct_order_line LEFT JOIN mart.dim_product p USING (product_id) WHERE p.product_id IS NULL") == 0
        t["fact_supplier_version_found"] = one(con, "SELECT count(*) FROM mart.fct_order_line WHERE supplier_key IS NULL") == 0
        t["fact_cost_found"] = one(con, "SELECT count(*) FROM mart.fct_order_line WHERE cost IS NULL OR cost <= 0") == 0
        # freight: allocated once, never multiplied by the lines of an order
        billed = float(one(con, "SELECT sum(freight_sar) FROM stg.shipments WHERE order_id IN (SELECT order_id FROM stg.orders WHERE status = 'confirmed')"))
        allocated = float(one(con, "SELECT sum(freight) FROM mart.fct_order_line"))
        t["freight_counted_once"] = abs(billed - allocated) < 1
        # reconciliation with finance's five answers, within one riyal
        ref = Q.reference("finance_answers")
        recon = {}
        for q, sql in FINANCE_QUESTIONS.items():
            mine = con.sql(sql.format(M=M, BASE=BASE)).df()
            want = ref[q]
            keys = [k for k in want[0] if k not in ("revenue", "cost", "margin", "margin_pct", "freight", "margin_after_freight")]
            mine_by_key = {tuple(str(r[k]) for k in keys): r for r in mine.to_dict("records")}
            worst, missing = 0.0, 0
            for w in want:
                m = mine_by_key.get(tuple(str(w[k]) for k in keys))
                if m is None:
                    missing += 1
                    continue
                for v in ("revenue", "cost", "margin"):
                    worst = max(worst, abs(float(m[v]) - float(w[v])))
            recon[q] = {"groups": len(want), "found": len(want) - missing, "extra": len(mine) - len(want) + missing,
                        "largest_difference_sar": round(worst, 2)}
            t[f"finance_{q}"] = missing == 0 and len(mine) == len(want) and worst < 1
        # the monthly mart equals the fact
        t["monthly_mart_equals_fact"] = one(con, """SELECT count(*) FROM mart.margin_by_month m
            JOIN (SELECT strftime(order_date, '%Y-%m') AS month, round(sum(revenue) - sum(cost), 2) AS margin
                  FROM mart.fct_order_line GROUP BY 1) f USING (month) WHERE abs(m.margin - f.margin) >= 0.01""") == 0
        monthly = con.sql("SELECT month, revenue, cost, margin, margin_pct, freight, built_by FROM mart.margin_by_month ORDER BY month").df()
    REPORT["fact"] = {"rows": rows, "expected_lines": expected, "freight_billed": round(billed, 2), "freight_allocated": round(allocated, 2)}
    REPORT["finance_reconciliation"] = recon
    REPORT["monthly_mart"] = json.loads(monthly.to_json(orient="records"))
    return t


# ------------------------------------------------------------------------------------------------- Iceberg
@step
def write_iceberg() -> int:
    """The mart as an Iceberg table partitioned by month of the order date (Lab 4.1)."""
    import pyarrow as pa
    import pyarrow.compute as pc
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.transforms import MonthTransform

    with Q.connect(DB) as con:
        mart = Q.mart_table(con)
    mart = mart.cast(pa.schema([pa.field(f.name, pa.float64() if pa.types.is_decimal(f.type) else f.type) for f in mart.schema]))
    ICEBERG.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog("qafila", uri=f"sqlite:///{Q.posix(ICEBERG)}/catalog.db", warehouse=Q.posix(ICEBERG))
    catalog.create_namespace_if_not_exists("mart")
    if catalog.table_exists("mart.margin_lines"):
        catalog.purge_table("mart.margin_lines")       # each run rebuilds the table from the mart it just built

    # snapshot 1: August and September, written before finance asked for freight
    first = mart.filter(pc.less(mart["month"], "2026-10")).drop_columns(["freight"])
    table = catalog.create_table("mart.margin_lines", schema=first.schema)
    with table.update_spec() as spec:
        spec.add_field("order_date", MonthTransform(), "order_month")
    table.append(first)
    first_snapshot = table.current_snapshot().snapshot_id
    # schema change: freight added in metadata only, then October appended (snapshot 2)
    with table.update_schema() as update:
        update.union_by_name(mart.schema)
    table.append(mart.filter(pc.greater_equal(mart["month"], "2026-10")))
    table = catalog.load_table("mart.margin_lines")
    current_snapshot = table.current_snapshot().snapshot_id

    import duckdb
    duck = duckdb.connect()
    q = "SELECT month, round(sum(revenue) - sum(cost), 2) AS margin FROM {src} GROUP BY 1 ORDER BY 1"
    lines = table.scan().to_arrow()
    by_pyiceberg = duck.sql(q.format(src="lines")).fetchall()
    old = table.scan(snapshot_id=first_snapshot).to_arrow()
    earlier = duck.sql(q.format(src="old")).fetchall()
    second_engine = "duckdb iceberg_scan"
    try:
        duck.execute("INSTALL iceberg")
        duck.execute("LOAD iceberg")
        meta = table.metadata_location.split("://", 1)[-1]
        if len(meta) > 2 and meta[0] == "/" and meta[2] == ":":
            meta = meta[1:]                            # Windows: drop the slash before the drive letter
        by_second = duck.execute(q.format(src=f"iceberg_scan('{meta}')")).fetchall()
    except Exception:  # noqa: BLE001 - no network for the DuckDB extension: read with Polars instead
        import polars as pl
        second_engine = "polars scan_iceberg (DuckDB's iceberg extension could not be installed)"
        df = pl.scan_iceberg(table).group_by("month").agg((pl.col("revenue").sum() - pl.col("cost").sum()).round(2).alias("margin")).sort("month").collect()
        by_second = [tuple(r) for r in df.iter_rows()]
    files = table.inspect.files().to_pandas()
    REPORT["iceberg"] = {"table": "mart.margin_lines", "rows": lines.num_rows, "partition_spec": str(table.spec()),
                         "data_files": len(files), "snapshots": [first_snapshot, current_snapshot],
                         "second_engine": second_engine, "margin_by_month_current": by_pyiceberg,
                         "margin_by_month_first_snapshot": earlier}
    REPORT["tests"]["iceberg_rows_equal_fact"] = lines.num_rows == mart.num_rows
    REPORT["tests"]["iceberg_two_engines_agree"] = [(m, round(v, 2)) for m, v in by_pyiceberg] == [(m, round(v, 2)) for m, v in by_second]
    REPORT["tests"]["iceberg_earlier_snapshot_has_no_october"] = [m for m, _ in earlier] == ["2026-08", "2026-09"]
    print(f"    iceberg: {lines.num_rows:,} rows in {len(files)} files, 2 snapshots, second engine: {second_engine.split(' (')[0]}")
    return lines.num_rows


# ------------------------------------------------------------------------------------------------- governance
PHONE = re.compile(r"\+9665\d{8}")
EMAIL = re.compile(r"[A-Za-z0-9._-]+@[A-Za-z0-9.-]+")
LEVELS = ["Top Secret", "Secret", "Restricted", "Public"]


@step
def govern() -> dict:
    """Minimise, mask for the analyst role in its own database, and test access (Lab 4.4)."""
    import duckdb
    register = list(csv.DictReader(REGISTER.open(encoding="utf-8")))
    t = REPORT["tests"]
    with Q.connect(DB) as con:
        fields = [f"customers.{c}" for c in con.table("raw.customers").columns] + \
                 [f"suppliers.{c}" for c in con.table("raw.suppliers").columns]
        t["register_covers_every_field"] = {r["field"] for r in register} == set(fields)
        t["register_levels_are_national"] = all(r["level"] in LEVELS for r in register)
        t["register_no_personal_field_public"] = all(not (r["personal"] == "yes" and r["level"] == "Public") for r in register)
        # minimisation: the mart's customer dimension holds only what the five questions need
        con.execute("""CREATE OR REPLACE TABLE mart.dim_customer_min AS
            SELECT customer_id, customer_type, city FROM mart.dim_customer""")
        if ANALYST_DB.exists():
            ANALYST_DB.unlink()
        con.execute(f"ATTACH '{Q.posix(ANALYST_DB)}' AS analyst")
        con.execute(r"""CREATE TABLE analyst.customers AS
            SELECT customer_id, name, customer_type, city,
                   regexp_replace(contact_name, '(\w)\w*', '\1.', 'g') AS contact_name,
                   left(mobile, 4) || repeat('*', length(mobile) - 6) || right(mobile, 2) AS mobile,
                   regexp_replace(email, '^[^@]+', '***') AS email
            FROM raw.customers""")
        con.execute(r"""CREATE TABLE analyst.suppliers AS
            SELECT supplier_id, name_en, name_ar, country, currency,
                   regexp_replace(contact_name, '(\w)\w*', '\1.', 'g') AS contact_name,
                   regexp_replace(contact_email, '^[^@]+', '***') AS contact_email
            FROM raw.suppliers""")
        con.execute("""CREATE TABLE analyst.margin_lines AS
            SELECT f.order_id, f.line_no, f.order_date, c.customer_type, c.city, p.category,
                   coalesce(s.country, 'Unknown') AS supplier_country, f.qty_pieces, f.revenue, f.cost, f.freight
            FROM mart.fct_order_line f JOIN mart.dim_customer_min c USING (customer_id)
            JOIN mart.dim_product p USING (product_id) LEFT JOIN mart.dim_supplier s USING (supplier_key)""")
        con.execute("DETACH analyst")

    def all_values(c) -> list[str]:
        out = []
        for s, tb in c.execute("SELECT table_schema, table_name FROM information_schema.tables").fetchall():
            for row in c.execute(f'SELECT * FROM "{s}"."{tb}"').fetchall():
                out += [str(v) for v in row if v is not None]
        return out

    analyst = duckdb.connect(str(ANALYST_DB), read_only=True)
    try:
        try:
            analyst.execute("SELECT * FROM raw.customers LIMIT 1").fetchall()
            t["analyst_cannot_read_raw_customers"] = False
        except duckdb.Error:
            t["analyst_cannot_read_raw_customers"] = True
        values = all_values(analyst)
        t["analyst_sees_no_full_mobile"] = not any(PHONE.search(v) for v in values)
        t["analyst_sees_no_iban"] = not any(re.fullmatch(r"SA\d{22}", v) for v in values)
        t["analyst_sees_no_full_email"] = not [v for v in values if EMAIL.search(v) and not v.startswith("***")]
        q5 = {r["city"]: r["margin"] for r in Q.reference("finance_answers")["q5_city_after_freight"]}
        mine = dict(analyst.execute("SELECT city, round(sum(revenue) - sum(cost), 2) FROM margin_lines GROUP BY 1").fetchall())
        t["analyst_can_still_answer_margin_by_city"] = set(mine) == set(q5) and all(abs(float(mine[c]) - q5[c]) < 1 for c in q5)
        tables = [r[0] for r in analyst.execute("SELECT table_name FROM information_schema.tables ORDER BY 1").fetchall()]
    finally:
        analyst.close()
    REPORT["governance"] = {"fields_classified": len(register),
                            "personal_fields": [r["field"] for r in register if r["personal"] == "yes"],
                            "analyst_tables": tables}
    return REPORT["governance"]


# ------------------------------------------------------------------------------------------------- report
def report(path: Path | None = None):
    with Q.connect(DB) as con:
        for (schema, table) in con.execute("SELECT table_schema, table_name FROM information_schema.tables "
                                            "WHERE table_schema IN ('raw', 'stg', 'mart') ORDER BY 1, 2").fetchall():
            REPORT["row_counts"][f"{schema}.{table}"] = con.execute(f"SELECT count(*) FROM {schema}.{table}").fetchall()[0][0]
    out = path or OUT / "run_report.json"
    out.write_text(json.dumps(REPORT, indent=1, default=str, ensure_ascii=False), encoding="utf-8")
    passed = sum(1 for v in REPORT["tests"].values() if v)
    print(f"\n{passed} of {len(REPORT['tests'])} tests passed; report: {out.relative_to(LABS).as_posix()}")
    for k, v in REPORT["tests"].items():
        print(("PASS " if v else "FAIL ") + k)
    return REPORT


def main(batch: str = "fixed", backfill_month: str | None = None) -> dict:
    t = time.perf_counter()
    REPORT["mode"] = {"batch": batch, "backfill": backfill_month}
    before = mart_fingerprint()
    land_raw()
    ingest_supplier_api()
    ingest_supplier_changes()
    ok = contract_gate("batch_2026-11-01.jsonl" if batch == "broken" else "batch_2026-11-01_fixed.jsonl")
    if ok is False:
        print("contract failed:", REPORT.get("contract_failed_checks"), "- the mart is not refreshed")
        REPORT["mart_refreshed"] = False
        REPORT["mart_before"] = before
        REPORT["mart_after"] = mart_fingerprint()
        REPORT["tests"]["broken_batch_blocked"] = bool(REPORT["contract_failed_checks"])
        REPORT["tests"]["mart_unchanged_after_block"] = REPORT["mart_after"] == before
    else:
        build_models(monthly=not backfill_month)
        if backfill_month:
            backfill(backfill_month)
        run_tests()
        write_iceberg()
        govern()
        REPORT["mart_refreshed"] = True
    REPORT["total_seconds"] = round(time.perf_counter() - t, 2)
    return report()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--batch", choices=["fixed", "broken"], default="fixed")
    p.add_argument("--backfill", metavar="YYYY-MM", help="after a fix: rebuild this month of the monthly mart only")
    args = p.parse_args()
    main(args.batch, args.backfill)

# Qafila margin mart

> One gross-margin mart that answers finance's five monthly questions for Qafila Trading, built from the order,
> shipment and ERP price extracts, the supplier price API and the supplier change feed, and gated so that a broken
> supplier feed cannot change it.

[Modern Data Engineering - SDAIA Academy](https://github.com/sdaiaacademy/data-engineering/) · capstone of AE-306

**Author:** Badr Mohammed Asiri
**Engine and tools:** DuckDB (one file, no server, the same SQL as the labs), PyIceberg (the open table),
`contract_gate.py` with the ODCS contract (the gate), plain Python for the steps. I chose plain functions over
Dagster/SQLMesh for the capstone so that the whole run fits in one file the assessor can read top to bottom; the
partitioned backfill, the retry policy and the blocking gate are implemented directly in `pipeline.py`.

## How to run

```bash
git clone <this repository> && cd <it>/labs
uv sync
uv run python capstone/pipeline.py                      # fixed batch: the mart is refreshed
uv run python capstone/pipeline.py                      # second run: the API adds nothing
uv run python capstone/pipeline.py --batch broken       # broken batch: the refresh is blocked
uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: October only is rebuilt
```

It runs from a clean clone with no keys and no downloads beyond the packages (and DuckDB's `iceberg` extension,
optional: without it the second engine is Polars). Each run writes `labs/artifacts/capstone/run_report.json`; the
reports and logs of the four runs above, from a clean start, are committed in
[`labs/capstone/evidence/`](labs/capstone/evidence/).

## Results of the last run

All numbers below come from [`run_report_fixed.json`](labs/capstone/evidence/run_report_fixed.json) unless stated.

| Table | Rows |
|---|---|
| `mart.fct_order_line` (fact, one row per line of a confirmed order) | 17,665 |
| `mart.dim_customer` (239 customers + the unknown member) | 240 |
| `mart.dim_product` | 58 |
| `mart.dim_supplier` (type 2: versions of 20 suppliers) | 52 |
| `mart.margin_by_month` (partitioned by month) | 3 |
| `raw.supplier_prices` (127 versions from the API + 37 from the November batch) | 164 |

| Run | Tests | Evidence |
|---|---|---|
| fixed batch | 31 of 31 pass | [log](labs/capstone/evidence/run_fixed.log), [report](labs/capstone/evidence/run_report_fixed.json) |
| second run | 31 of 31 pass, API inserted 0 | [log](labs/capstone/evidence/run_rerun.log), [report](labs/capstone/evidence/run_report_rerun.json) |
| broken batch | 6 of 6 pass, mart not refreshed | [log](labs/capstone/evidence/run_broken.log), [report](labs/capstone/evidence/run_report_broken.json) |
| backfill 2026-10 | 32 of 32 pass | [log](labs/capstone/evidence/run_backfill.log), [report](labs/capstone/evidence/run_report_backfill.json) |

| Step | Seconds |
|---|---|
| land_raw | 0.30 |
| ingest_supplier_api | 2.57 |
| ingest_supplier_changes | 0.12 |
| contract_gate | 0.07 |
| build_models | 0.21 |
| run_tests | 0.11 |
| write_iceberg | 1.47 |
| govern | 0.27 |
| **total** | **5.11** |

**Finance's five questions** (`data/reference/finance_answers.json`), compared group by group:

| Question | Groups | Found | Largest difference (SAR) |
|---|---|---|---|
| q1 monthly revenue, cost, margin | 3 | 3 | 0.09 |
| q2 by customer type and city | 13 | 13 | 0.03 |
| q3 by supplier country at order time | 5 | 5 | 0.10 |
| q4 by category and month | 18 | 18 | 0.07 |
| q5 by city after freight | 4 | 4 | 0.04 |

| Month | Revenue | Cost | Margin | Margin % | Freight |
|---|---|---|---|---|---|
| 2026-08 | 22,305,917.51 | 16,892,789.78 | 5,413,127.73 | 24.27 | 265,213.13 |
| 2026-09 | 20,910,742.90 | 16,102,804.45 | 4,807,938.45 | 22.99 | 244,804.42 |
| 2026-10 | 22,283,875.06 | 17,298,167.12 | 4,985,707.94 | 22.37 | 262,557.70 |

## Model

- **Grain of the fact:** one row per line of a confirmed order (`order_id`, `line_no`). Finance's questions group by
  customer, product category, supplier and month; all four are attributes of a line, so the line is the coarsest
  grain that answers all five. An order-level fact could not answer q4 (an order mixes categories) or q3 (an order
  mixes suppliers). Cancelled orders are excluded, and the extract's re-sent lines are kept once
  (`stg_order_lines`).
- **Dimensions:** `dim_supplier` is type 2 (a key per version, `supplier_id@valid_from`) because q3 asks for the
  supplier's country **when the order was created**: S-07 moved from AE to SA on 1 September, so its August
  orders must stay AE. `dim_customer` and `dim_product` are type 1. `dim_customer` has an **unknown member**:
  customer C-1187 was erased, and its 13 orders (48 lines) point to `Unknown` instead of disappearing from the totals.
- **Freight:** charged per shipment (one per order). Joined straight to the lines it would count
  3,036,762 SAR instead of the 772,575.25 billed (3.9 times). Each line gets
  `shipment freight × line revenue / order revenue`; the test `freight_counted_once` checks that the allocated total
  equals the billed total (772,575.25 = 772,575.25).
- **Cost:** each line joins the ERP price whose `[valid_from, valid_to]` contains the order date, not today's price;
  `fact_cost_found` checks that no line is left without a cost.

## Ingestion and history

- **API:** `get_with_retry` follows every page with the opaque cursor, waits `Retry-After` on a 429 and retries a
  503 or a dropped connection up to three times with backoff (the simulated API answers 503 to its first two
  requests: the run report shows `retries: 2`). The key is `(price_id, updated_at)` (`INSERT OR IGNORE` on a primary
  key), and the cursor (the highest `updated_at` loaded) is stored in `raw._load_state` in the **same transaction**
  as the rows. First run: 127 versions; immediate re-run in the same step: 0; next run of the pipeline: 0
  ([rerun report](labs/capstone/evidence/run_report_rerun.json)).
- **Change feed:** 38 events, 3 redelivered after a connector restart. Events are deduplicated on `lsn` and applied
  in **log order**, never arrival order. The current table is a `MERGE` (delete on `d`, update when matched, insert
  when not matched and not a delete) and reconciles row for row with the source's 31 October table
  (`EXCEPT` both ways = 0). The history keeps every version: `valid_to = lead(valid_from) over (supplier order by lsn)`,
  and a delete closes the last version (S-12). 52 versions, 19 current, 0 overlapping ranges.

## Contract and tests

- **Contract:** `labs/contracts/supplier_prices.odcs.yaml` (ODCS v3.1.0), owner `ammar.basri` (procurement). 15 checks:
  one per required column and one per quality rule (unique price versions, non-empty batch, known product, positive
  cost, accepted currency and unit). A batch that fails any check is not inserted and nothing downstream runs.
- **Tests on the mart** (`run_tests`), and why each exists:

| Test | Why |
|---|---|
| `fact_grain_unique`, `fact_one_row_per_confirmed_line` | the re-sent lines and the cancelled orders of the old report |
| `dim_*_key_unique` | a duplicated dimension key multiplies every fact that joins it |
| `fact_customer_found`, `fact_product_found`, `fact_supplier_version_found` | an inner join silently drops lines whose key is missing |
| `fact_cost_found` | a line outside every price range would have no cost |
| `freight_counted_once` | the fan-out of the old report |
| `finance_q1` … `finance_q5` | the mart must equal finance's key within one riyal, group by group |
| `monthly_mart_equals_fact` | the partitioned mart must not drift from the fact |
| `api_rerun_adds_nothing`, `supplier_history_no_overlap`, `suppliers_reconcile_with_source` | ingestion is idempotent and history is consistent |

## Orchestration and recovery

From [`run_broken.log`](labs/capstone/evidence/run_broken.log):

```
contract on batch_2026-11-01.jsonl: 13 of 15 checks passed, failed: ['cost_present', 'cost_positive_number']
contract failed: ['cost_present', 'cost_positive_number'] - the mart is not refreshed
PASS broken_batch_blocked
PASS mart_unchanged_after_block
```

The producer renamed `cost` to `unit_cost` and sent one negative cost. `cost_present` caught the rename; the
positive-cost rule could not even run (`Referenced column "cost" not found`), so one failure hid the other. Models,
tests, Iceberg and governance did not run; `mart.margin_by_month` before and after the run is identical (same
margins, same `built_by` run id). Retries are only for transport errors (503, 429, connection); a failed contract is
never retried, because a second try reads the same broken batch.

**Backfill** ([`run_backfill.log`](labs/capstone/evidence/run_backfill.log)): `--backfill 2026-10` rebuilds the fact
but only October's partition of `mart.margin_by_month` (delete the month, insert it again, stamp the run id).
After the run, October's `built_by` is the backfill's run id; August and September keep the previous run's id.

## Table format

- `mart.margin_lines` in a SQLite-backed Iceberg catalog under `labs/artifacts/capstone/iceberg`, partitioned by
  `month(order_date)`: 3 data files, one per month.
- **Schema change:** snapshot 1 holds August and September without `freight`; `freight` is then added with
  `update_schema()` (metadata only, no file rewritten) and October appended as snapshot 2.
- **Second engine:** DuckDB's `iceberg_scan` when its extension can be installed, otherwise Polars `scan_iceberg`
  (the committed run used Polars: the build machine had no access to DuckDB's extension server). Both engines return
  the same monthly margin (`iceberg_two_engines_agree`).
- **Earlier snapshot:** reading snapshot 1 returns August and September only (`iceberg_earlier_snapshot_has_no_october`).

## Governance

My own register: [`labs/capstone/classification_register.csv`](labs/capstone/classification_register.csv),
20 fields under the four national levels.

| Field | Level | Personal? | Why | Analyst sees |
|---|---|---|---|---|
| customers.contact_name | Restricted | yes | identifies a person | initials only |
| customers.mobile | Restricted | yes | a person's phone | `+966*******NN` |
| customers.email | Restricted | yes | a person's e-mail | `***@domain` |
| customers.cr_number, credit_limit_sar | Restricted | no | credit file and financial standing | dropped |
| customers.name, customer_type, city | Public | no | shop sign, category, city | yes |
| suppliers.contact_name | Restricted | yes | a person at the supplier | initials only |
| suppliers.contact_email | Restricted | no | 7 suppliers use numbered `accountsN@` boxes that may reach one person | `***@domain` |
| suppliers.iban, contract_ref, payment_terms_days | Restricted | no | payment fraud, confidential contract terms | dropped |
| suppliers.name_en, name_ar, country, currency | Public | no | public company facts | yes |

- **Minimisation:** the analyst's mart uses `dim_customer_min` (`customer_id`, `customer_type`, `city`): nothing else
  about the customer is needed by the five questions.
- **Masking:** the analyst gets her **own database file** (`analyst.duckdb`, opened read-only) with masked
  `customers` and `suppliers` and the minimised `margin_lines`; the raw tables are not in it.
- **Access tests:** the raw customer table cannot be read; no full mobile number, no full e-mail and no IBAN
  appears in any value; and the analyst can still answer margin by city (equal to finance's q5).
  The supplier e-mail test failed on the first build (`accounts7@…` addresses), which is why `contact_email` is
  Restricted and masked in the register above.

## Evidence

- Run reports and logs, from a clean start, in order: [`labs/capstone/evidence/`](labs/capstone/evidence/).
- The commit history of this repository.
- The transcript of the AI assistant used (see below).

## AI assistance

AI-full, as the capstone allows. I used Claude (Anthropic) to turn my lab solutions (2.1, 2.3, 3.1, 3.3, 3.4,
4.1, 4.4) into the steps of `pipeline.py` and to draft this README. Every number here comes from a committed run
report, every step is covered by the tests above, and I can explain each transformation. The transcript is kept with
the evidence.

## Limitations

- The cost side reads the ERP price list (`raw.prices`), which Lab 2.4 showed equals the cleaned supplier API within
  one halala; the November batch is gated and stored but no November orders exist yet to cost with it.
- Plain functions instead of Dagster assets and SQLMesh models: production would run the same steps as Dagster
  assets on a schedule, with SQLMesh's state-aware rebuilds, and alert the contract's owner on a failed gate.
- The Iceberg table is rebuilt on each run in a local SQLite catalog; production would use a shared catalog
  (REST, Glue, Polaris) and expire old snapshots, which also completes the erasure of C-1187's old contact data.
- DuckDB has no users or grants: roles are separate database files. A warehouse with real grants would enforce the
  same rules with roles and masking policies.

# Qafila margin mart

> Gross margin for Qafila's finance team, answering their five monthly questions from the order, shipment, ERP price,
> supplier API and supplier change-feed extracts.

[Modern Data Engineering - SDAIA Academy](https://github.com/sdaiaacademy/data-engineering/)

**Author:** Badr Mohammed Asiri
**Engine and tools:** DuckDB, PyIceberg and the course's contract gate, chosen because the data fits on one machine
and they are the tools used in the labs.

## How to run

```bash
cd labs
uv sync
uv run python capstone/pipeline.py                      # fixed batch: the mart is refreshed
uv run python capstone/pipeline.py --batch broken       # broken batch: the refresh is blocked
uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild October only
```

It runs from a clean clone with no keys and no downloads beyond the packages.

## Results of the last run

| Table | Rows |
|---|---|
| fact (order line) | 17,665 |
| dimensions | customer 240, product 58, supplier 52 |
| monthly margin | 3 |

| Test | Result |
|---|---|
| fixed batch | 26 of 26 pass |
| broken batch | 5 of 5 pass, mart not refreshed |
| backfill 2026-10 | 27 of 27 pass |

| Step | Seconds |
|---|---|
| land_raw | 3.96 |
| ingest_supplier_api | 8.74 |
| ingest_supplier_changes | 0.23 |
| contract_gate | 0.06 |
| build_models | 0.22 |
| run_tests | 0.09 |
| write_iceberg | 12.55 |
| govern | 0.23 |

**Finance's five questions:** every group matches the reference answer.

| Question | Groups | Largest difference (SAR) |
|---|---|---|
| q1 monthly | 3 | 0.09 |
| q2 type and city | 13 | 0.03 |
| q3 supplier country at order | 5 | 0.10 |
| q4 category and month | 18 | 0.07 |
| q5 city after freight | 4 | 0.04 |

## Model

- **Grain of the fact:** one row per line of a confirmed order. Category and supplier belong to the line, so an
  order-level fact could not answer q3 or q4.
- **Dimensions:** `dim_supplier` is type 2, because q3 needs the supplier's country when the order was created.
  `dim_customer` has an `Unknown` member for the 13 orders of erased customer C-1187.
- **Freight:** allocated to the lines of an order by revenue share. `freight_counted_once` checks that the total
  equals the shipments.
- **Cost:** each line joins the price whose `valid_from` to `valid_to` range contains its order date.

## Ingestion and history

- **API:** paged with the cursor, stored in `raw._load_state` in the same transaction as the rows. Key
  `(price_id, updated_at)`, so a re-run inserts nothing: 127 versions first, 0 on the re-run.
- **Change feed:** deduplicated and applied by `lsn`, not arrival order. A delete closes the supplier's last
  version. 52 versions, 0 overlapping ranges.

## Contract and tests

- **Contract:** `labs/contracts/supplier_prices.odcs.yaml`, owned by procurement. A batch that fails any check is
  not loaded and nothing after the gate runs.
- **Tests:** grain unique, one row per confirmed line, dimension keys unique, every line finds its customer,
  product, supplier version and cost, freight counted once, and the five finance answers.

## Orchestration and recovery

From [`run_broken.log`](labs/capstone/evidence/run_broken.log): the contract failed `cost_present` and
`cost_positive_number`, the pipeline stopped at the gate, and `mart_unchanged_after_block` shows the monthly mart
is the same before and after. After the fix, `--backfill 2026-10` rebuilt October only
([`run_backfill.log`](labs/capstone/evidence/run_backfill.log)). The API call is retried on 429 and 503.

## Table format

`mart.margin_lines`, partitioned by `month(order_date)`. August and September were written first, then `freight`
was added and October appended. A second engine reads the same numbers, and the first snapshot has no October.

## Governance

| Field | Level | Personal? | Why | Analyst sees |
|---|---|---|---|---|
| customers.contact_name, mobile, email | Restricted | yes | identify a person | masked |
| customers.cr_number, credit_limit_sar, created_at | Restricted | no | credit and account data | no |
| customers.customer_id, name, customer_type, city | Restricted / Public | no | business identifiers | yes |
| suppliers.contact_name | Restricted | yes | identifies a person | no |
| suppliers.iban, contract_ref, payment_terms_days | Restricted | no | payment and contract data | no |
| suppliers.name_en, name_ar, country, currency, contact_email | Public | no | public company facts | no |

Full register: [`classification_register.csv`](labs/capstone/classification_register.csv). The mart keeps only
`customer_id`, `customer_type` and `city`. The analyst has her own read-only database with masked customers, and
four access tests check it.

## Evidence

Run reports and logs: [`labs/capstone/evidence/`](labs/capstone/evidence/).

## AI assistance

I used Claude (Anthropic) to help write `pipeline.py` from my lab solutions and to draft this README.

## Limitations

- Cost uses the ERP price list; the API prices are loaded and gated but not used for cost.
- Plain Python functions instead of Dagster and SQLMesh.

# Senior Data Engineer Technical Assessment

| Question | Solution |
| --- | --- |
| 1. Trade analysis | [dbt trade metrics calculation](models/intermediate/int_trade_metrics.sql) |
| 2. ETL and validation | [q2_pipeline.py](q2_pipeline.py) |
| 3. Architecture and observability | [Written answers](#3-architecture-and-observability) |

## Run locally

Use Python 3.9 or later. dbt builds Q1 in a local DuckDB file, and the Python tests for Q2 read the same sample CSV.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
sqlfluff lint models tests
dbt build --profiles-dir .
python -m unittest -v
```

This command previews all seven result rows after the build.

```sh
dbt show --profiles-dir . --inline "select * from {{ ref('fct_trade_metrics') }} order by trade_id" --limit 7
```

Call `run_pipeline(source_df)` with your DataFrame to run Q2 independently.

## 1. Trade analysis

| dbt step | Relation | Responsibility |
| --- | --- | --- |
| Seed | [`raw_trades`](seeds/raw_trades.csv) | Load the seven assessment trade records into DuckDB. |
| Staging view | [`stg_trades`](models/staging/stg_trades.sql) | Cast identifiers, timestamps, whole-number notionals and fixed-point prices. Test required fields and unique trade IDs. |
| Calculation view | [`int_trade_metrics`](models/intermediate/int_trade_metrics.sql) | Compute the duplicate flag, running notional and rank with window functions at one row per trade. |
| Fact table | [`fct_trade_metrics`](models/marts/fct_trade_metrics.sql) | Store the calculated metrics for downstream queries. |

`dbt build` runs the seed, models and tests in dependency order. A unit test covers the 60-second boundary, timestamp ties and rank gaps. A data test checks the actual seeded results against the table below. For a production feed, staging would read from an ingestion-managed source table declared with `source()`. The calculation view would continue to reference staging.

A trade is flagged if it has any peer with the same trader, instrument, notional and price at most 60 seconds away. Both members of a matching pair are flagged, including pairs with identical timestamps. Checking the immediately preceding and following rows within each group is sufficient because every other timestamp in that direction is at least as far away. Use fixed-point prices in SQL so the duplicate key compares exact values.

The running total includes every input trade and uses `trade_id` to break timestamp ties. `RANK()` gives equal notionals the same rank and leaves gaps after ties. The query leaves output order unspecified. The sample results below are shown in trade ID order.

| Trade ID | Suspected duplicate | Running notional | Notional rank |
| ---: | :---: | ---: | ---: |
| 3001 | Yes | 150,000 | 1 |
| 3002 | Yes | 300,000 | 1 |
| 3003 | Yes | 320,000 | 1 |
| 3004 | No | 450,000 | 1 |
| 3005 | Yes | 640,000 | 1 |
| 3006 | No | 500,000 | 1 |
| 3007 | No | 750,000 | 2 |

### DuckDB execution plan

Run this in a SQL cell in the DuckDB UI to profile the calculation on the loaded data.

```sql
explain analyze
select * from trades.main.int_trade_metrics;
```

The diagram follows the main operators in execution order. Start at the bottom when reading DuckDB’s printed plan.

```mermaid
flowchart TD
    scan["TABLE_SCAN · read 7 rows from raw_trades"]
    neighbours["WINDOW · LAG and LEAD find matching trade neighbours"]
    running["WINDOW · SUM accumulates notional per trader"]
    ranking["WINDOW · RANK orders trades within each instrument"]
    result["PROJECTION · return 7 rows with 9 columns"]
    scan --> neighbours --> running --> ranking --> result
```

The sample run took **4.1 ms** in total. Each window kept all seven rows. DuckDB displayed individual operator timings as `0.00s` at the printed precision, so this run verifies the execution path. Use representative data to measure the relative cost of the windows.

### Scaling to 500 million rows

1. **Measure the full query.** Run `EXPLAIN ANALYZE` on representative data that includes the busiest traders and instruments. The three windows group and sort trades differently. Time each window separately if you need to identify which one dominates. [DuckDB query profiling](https://duckdb.org/docs/current/sql/statements/profiling)

2. **Reduce the cost of sorting.** Read only the six trade columns the query needs. Give DuckDB enough temporary disk space for sorts that exceed memory, and write the result directly to the fact table. Add a final sort only if a consumer needs ordered output. Use the timings from step 1 to decide whether clustering or a lookup table is worth maintaining.

3. **Check daily duplicates across midnight.** For a daily refresh, read the day plus 60 seconds on either side. Matching trades at 23:59:45 and 00:00:15 are only 30 seconds apart. Calculate the flags first, then keep the rows for the requested day. Finalising the last minute requires the following minute of feed data.

4. **Carry forward each trader’s balance.** Store each trader’s cumulative notional at the end of the previous day. Add today’s running sum to that opening value. For example, if T01 closed at 300,000 and their first trade today is 50,000, that row shows 350,000.

5. **Rank against the full instrument history.** A new trade’s rank is one plus the number of trades in that instrument with a strictly higher notional. If many trades share the same notional, maintain counts by instrument and notional and sum the counts above each value. Joining this lookup when reading the fact table gives historical rows the current ranks.

6. **Reconcile late or corrected trades.** Recheck duplicate flags within 60 seconds of the affected timestamps, update running totals from the affected point forward for each affected trader, and refresh ranks for each affected instrument. Compare the incremental output with a full calculation over a representative test dataset before adopting the daily approach.

## 2. ETL and validation

| Column | Clean dtype |
| --- | --- |
| `trade_id`, `notional` | Nullable signed 64-bit integer |
| `trader_id`, `instrument` | pandas string |
| `price` | Nullable 64-bit float |
| `trade_ts` | UTC timestamp at nanosecond resolution |

All six fields are required. Missing or repeated column names fail the batch. Additional columns are ignored by the transformation. Trader IDs and instruments must be nonblank strings. Numeric strings are accepted, integer fields require whole values within the signed 64-bit range, and prices must be finite. This exercise uses a float for price in the DataFrame. For a trading pipeline with exact price arithmetic, use a contractually defined decimal precision and scale end to end. The timestamp parser requires a full ISO 8601 calendar date and time (at least hours and minutes), treats naive timestamps as UTC, and converts timestamps with offsets to UTC.

Row-level failures go to `rejected` with the original values of the six fields, a zero-based source position and a reason. The pipeline logs each failed row once by position and invalid column names. Among valid rows, the last physical occurrence of each `(trader_id, instrument, trade_ts)` wins. The DataFrame's index labels play no role in arrival order. Survivors keep their relative source order.

The sample returns all seven rows with `rows-in=7`, `rows-rejected=0` and `rows-out=7`, since each sample trade has a distinct ETL key. The counts distinguish validation failures from valid rows superseded by a later arrival. The latter count is `rows-in - rows-rejected - rows-out`.

## 3. Architecture and observability

### Idempotent reruns

Land the input immutably and identify the exact files or offsets for each logical date. Carry a stable source arrival sequence through validation and staging so replay preserves the same winner. Stage the validated winners and load them in one transaction with a unique constraint on `(trader_id, instrument, trade_ts)`. Upsert only when the incoming arrival sequence is newer, so a replay leaves the target unchanged and older overlapping runs cannot overwrite newer arrivals. Write the batch's committed status in the same transaction.

### Load retries and error handling

Retry transient connection failures, deadlocks and serialization failures with capped exponential backoff and jitter. Start each attempt with a fresh transaction and use the same batch ID and upsert rules, which also handles a lost commit acknowledgement. Quarantine permanent row failures when the batch contract permits skipping them. Record batch and row identifiers, the error, and a pointer to the immutable source for replay. Fail and alert on batch-level schema or configuration errors, exhausted retries, or rejects above an agreed threshold. Track attempted loads, committed rows, rejects and load latency.

### Scheduling and monitoring

Use Apache Airflow for a daily DAG with separate extract, validate and load tasks. Use an explicit daily data-interval timetable so scheduled runs and backfills use the same input boundaries, and limit concurrent writers through an Airflow pool. Send alerts for failed tasks and late or missing batches, and publish input, reject, deduplication and output counts with load latency. [Airflow timetables](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html) · [Airflow backfills](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html)

### Schema evolution

Keep the raw feed and version the schema contract. For a new optional column, add the nullable destination field first, then deploy a mapping that accepts and validates the field when present and supplies null for older batches. Keep downstream column lists explicit and test old and new payloads through the same pipeline. For incompatible changes such as a rename or type change, publish a new contract version and migrate consumers with a compatibility period.

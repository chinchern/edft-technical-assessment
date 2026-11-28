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

### Scaling to 500 million rows

1. **Establish a baseline.** After running `dbt build`, open a SQL cell in the DuckDB UI and run the query below.

   ```sql
   explain analyze
   select * from trades.main.int_trade_metrics;
   ```

   <img width="1700" height="1058" alt="DuckDB EXPLAIN ANALYZE output for int_trade_metrics" src="https://github.com/user-attachments/assets/5cfea961-4877-45bf-80b1-e8deafe945b4" />

   Read the plan from the bottom up. The scan reads seven rows from `raw_trades`. Three `WINDOW` operators find duplicate candidates, calculate running notional and rank trades. The final projection returns seven rows with nine columns.

   The seven-row run took **4.1 ms** and shows the execution path. Establish a performance baseline on representative trade history that includes the busiest traders and instruments. Record wall-clock time, rows processed and temporary disk usage. [DuckDB query profiling](https://duckdb.org/docs/current/sql/statements/profiling)

2. **Keep the initial build narrow.** Read only the six required columns and omit a final global sort when writing the fact table. All 500 million trades still contribute to the first full build. Once built, downstream queries can read the stored metrics without rerunning the windows.

3. **Scan only the relevant dates for duplicate flags.** For daily refreshes, lay out the source by trade date, for example in date-partitioned Parquet. Read the target day plus 60 seconds on either side. Matching trades at 23:59:45 and 00:00:15 are only 30 seconds apart. Calculate the flags first, then keep the rows for the requested day. Finalising the last minute requires the following minute of feed data.

4. **Reuse each trader’s closing total.** Store each trader’s cumulative notional at the end of the previous day. Sort only today’s trades for the running sum and add the saved total. For example, if T01 closed at 300,000 and their first trade today is 50,000, that row shows 350,000.

5. **Rank from counts where there are many ties.** Maintain one count per `(instrument, notional)` and calculate the cumulative count of higher notionals within each instrument. Rank is that count plus one. This sorts one row per distinct notional value in each instrument, which can be much smaller than sorting all trades. Join to that lookup at read time so historical rows get current ranks.

6. **Validate incremental refreshes.** Recheck duplicate flags within 60 seconds of late or corrected trades, update running totals from the affected point forward for each affected trader, and refresh ranks for affected instruments. Compare the incremental results with a full recalculation on the same data. Compare refresh time, rows processed and temporary disk usage with the full-refresh baseline before adopting the design.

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

# Senior Data Engineer Technical Assessment

| Question | Solution |
| --- | --- |
| 1. Trade analysis | [q1_trades.sql](q1_trades.sql) |
| 2. ETL and validation | [q2_pipeline.py](q2_pipeline.py) |
| 3. Architecture and observability | [Written answers](#3-architecture-and-observability) |

## Run locally

Use Python 3.9 or later. The test suite loads the seven sample trades into an in-memory DuckDB database and sends the same rows through the pandas pipeline.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest -v
```

Call `run_pipeline(source_df)` with your DataFrame to run Q2 independently. Run `q1_trades.sql` against a DuckDB table named `trades` with the six source columns. The [test fixture](test_assessment.py) shows the table definition and sample input.

## 1. Trade analysis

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

Start with `EXPLAIN ANALYZE` on representative data. Measure the window sorts and check for skew, especially large instruments and active traders. Keep the intermediate projection narrow, allow sufficient temporary disk for spilling, and write results to a table or files to avoid an extra global sort or transfer to a Python process. The three window specifications have different partition and ordering keys, so benchmark each before paying for physical clustering or maintaining auxiliary tables. [DuckDB query profiling](https://duckdb.org/docs/current/sql/statements/profiling)

For recurring daily output, evaluate the duplicate window with a 60-second overlap on both sides of the day and trim the output after that calculation. Seed each trader's running total with the sum before the day, and recompute affected totals and duplicate flags when late data changes history. Preserve instrument-wide ranks by computing from the full instrument population or, if there are many ties, maintaining counts per instrument and notional. The rank then equals one plus the count of trades with strictly higher notional. New trades can change historical ranks, so join to that rank lookup at read time or refresh ranks for affected instruments.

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

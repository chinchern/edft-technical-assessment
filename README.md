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
ruff check .
ruff format --check .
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

Suppose the warehouse holds **500 million historical trades** and receives **100,000 new trades a day**. The first build calculates metrics for the full history. On later days, use the new trades and saved results to avoid rebuilding the full history each time.

1. **See what the query does.** After running `dbt build`, paste this into a SQL cell in the DuckDB UI.

   ```sql
   explain analyze
   select * from trades.main.int_trade_metrics;
   ```

   <img width="1700" height="1058" alt="DuckDB EXPLAIN ANALYZE output for int_trade_metrics" src="https://github.com/user-attachments/assets/5cfea961-4877-45bf-80b1-e8deafe945b4" />

   Read the plan from the bottom up. In the screenshot, DuckDB reads seven trades and runs three `WINDOW` operations. These check for duplicates, calculate running totals and assign ranks. The **4.1 ms** is for the sample run. To find what takes the most time at scale, run the same query on a large dataset with a realistic mix of traders and instruments. Record how long it takes and how many rows it processes. [DuckDB query profiling](https://duckdb.org/docs/current/sql/statements/profiling)

2. **Read only the columns used by the trade metrics.** Imagine the production trade file also contains broker notes, a source filename and ingestion metadata. The [staging query](models/staging/stg_trades.sql) selects only `trade_id`, `trader_id`, `instrument`, `notional`, `price` and `trade_ts`. With a columnar source such as Parquet, DuckDB can skip reading unused columns. The first build still processes every trade.

   For example, a report that shows T01’s running total can read `trade_id` and `running_notional` from `fct_trade_metrics` and filter by `trader_id`. The fact table already contains the totals, so each report run reads the saved values.

3. **Check duplicates around the day you’re processing.** Store trades by date so DuckDB can skip older dates. When processing Tuesday, read Tuesday’s trades plus the last 60 seconds of Monday and the first 60 seconds of Wednesday.

   For example, matching trades at Monday **23:59:45** and Tuesday **00:00:15** are 30 seconds apart. Use both trades to flag the duplicate, then keep Tuesday’s rows for Tuesday’s output.

   Run this in the DuckDB UI after `dbt build`. It uses September 1, the day in the CSV. The first filter keeps the extra minute on each side. The final filter runs after the neighbour check and returns only the target day.

   ```sql
   with neighbours as (
       select
           trade_id,
           trade_ts,
           lag(trade_ts) over (matching_trades) as previous_ts,
           lead(trade_ts) over (matching_trades) as next_ts
       from trades.main.stg_trades
       where trade_ts >= timestamp '2025-09-01 00:00:00' - interval '60 seconds'
           and trade_ts < timestamp '2025-09-02 00:00:00' + interval '60 seconds'
       window matching_trades as (
           partition by trader_id, instrument, notional, price
           order by trade_ts, trade_id
       )
   )
   select
       trade_id,
       coalesce(trade_ts - previous_ts <= interval '60 seconds', false)
       or coalesce(next_ts - trade_ts <= interval '60 seconds', false)
           as is_suspected_dup
   from neighbours
   where trade_ts >= timestamp '2025-09-01 00:00:00'
       and trade_ts < timestamp '2025-09-02 00:00:00'
   order by trade_id;
   ```

   The sample flags trades **3001, 3002, 3003 and 3005**.

4. **Start each trader’s total from yesterday’s close.** If T01 ended Monday at **300,000** and traded **50,000** and **20,000** on Tuesday, the two Tuesday rows show **350,000** and **370,000**. Save **370,000** for Wednesday. This lets you sort and sum Tuesday’s trades using one saved number for T01.

   Paste this example into a new DuckDB SQL cell. The two `values` blocks stand for the saved balances and Tuesday’s incoming trades.

   ```sql
   with opening_balances (trader_id, closing_notional) as (
       values ('T01', 300000)
   ),
   new_trades (trade_id, trader_id, trade_ts, notional) as (
       values
           (1, 'T01', timestamp '2025-09-02 09:00:00', 50000),
           (2, 'T01', timestamp '2025-09-02 10:00:00', 20000)
   )
   select
       t.trade_id,
       t.notional,
       coalesce(b.closing_notional, 0) + sum(t.notional) over (
           partition by t.trader_id
           order by t.trade_ts, t.trade_id
           rows between unbounded preceding and current row
       ) as running_notional
   from new_trades as t
   left join opening_balances as b on t.trader_id = b.trader_id
   order by t.trade_id;
   ```

   The query returns **350,000** and **370,000**. A trader making their first trade starts at zero.

5. **Count trades with the same notional once per value.** Suppose Brent has **100 trades at 500,000**, **200 at 250,000**, and **50 at 100,000**. Sort three rows of counts to assign ranks to all 350 trades. Trades at **250,000** rank **101st** because 100 trades have a higher notional. This saves work when lots of trades share the same values. Keep the counts current and use them to show current ranks for older trades too.

6. **Replace only the affected fact rows.** The production dbt configuration below uses `trade_id` to replace trades that were recalculated and insert new ones. The first run builds the full history. On later runs, an `is_incremental()` branch would read new and corrected trades using a saved ingestion timestamp or source offset, then use Steps 3–5 to produce all affected rows. For example, if a rerun emits trade 3002 again, dbt replaces the row for 3002.

   ```sql
   {{ config(
       materialized='incremental',
       incremental_strategy='delete+insert',
       unique_key='trade_id'
   ) }}
   ```

   For example, a Tuesday trade for **10,000** arrives on Wednesday and belongs between T01’s two Tuesday trades. Recalculate T01’s totals from that point forward. The second original Tuesday trade now shows **380,000**, and Wednesday starts from that corrected total. Recheck duplicate flags within 60 seconds and refresh ranks for the affected instrument. If ranks are stored in the fact table, include any older rows whose ranks changed. A source deletion needs an explicit delete because the missing trade ID will be absent from the replacement rows.

   Commit the processed source offset only after the fact and any saved totals or counts are updated successfully. Replaying the same batch should produce the same rows and state. [dbt DuckDB incremental strategies](https://github.com/duckdb/dbt-duckdb#incremental-strategies)

   The assessment repo builds the sample as a full table. To validate the proposed daily approach, run it and a full rebuild on the same test data. Check that they produce the same results, then compare elapsed time and rows processed.

## 2. ETL and validation

| Column | Clean dtype |
| --- | --- |
| `trade_id`, `notional` | Nullable signed 64-bit integer |
| `trader_id`, `instrument` | pandas string |
| `price` | Nullable 64-bit float |
| `trade_ts` | UTC timestamp at nanosecond resolution |

### Key decisions

- **Check the batch’s columns first.** A missing `price` column or two columns named `price` raise a `ValueError`. An extra column such as `source_filename` is ignored.
- **Use Pydantic to validate each trade.** The `Trade` model accepts `notional="150000"` as the integer `150000` and rejects `notional="150000.5"` because the field requires a whole number. Identifiers must be nonblank strings, and prices must be finite. The sample uses a float for price. A feed that requires exact price arithmetic would use a fixed decimal precision and scale.
- **Convert timestamps to UTC before matching rows.** For example, `2025-09-01T09:00:00+01:00` and `2025-09-01 08:00:00` both become `08:00 UTC`. A date by itself is rejected because the deduplication key needs a time.
- **Log and keep the original rejected row.** If the third row has `price="unknown"`, the log identifies source row `2` and the `price` field. The `rejected` DataFrame keeps the original six values, the zero-based source position and the rejection reason.
- **Keep the last valid arrival.** If two valid rows share the same trader, instrument and UTC timestamp, the one that appears later in the input wins, even if its trade ID or DataFrame index is lower. A third row with the same key and an invalid price is rejected, so the second row remains in `clean`.
- **Count rejects and deduplication separately.** With those three arrivals, the pipeline returns `rows-in=3`, `rows-rejected=1` and `rows-out=1`. The remaining row was valid and superseded. The seven Q1 trades have distinct ETL keys, so the sample returns all seven with zero rejects.

## 3. Architecture and observability

### Idempotent reruns

- **Replay the same input.** Record which source files or feed offsets belong to each date and keep their original arrival order. A rerun for September 1 reads that same batch and picks the same last valid arrival for each key.
- **Insert or update by the trade key.** Put a unique constraint on `(trader_id, instrument, trade_ts)`. Insert a key the first time it appears and update it only if the incoming source sequence is newer. For example, rerunning a batch containing T01’s 08:00 UTC POWER trade leaves one row for that key.
- **Commit the rows and the batch status together.** If the database connection drops after the commit, the next attempt can check the batch status to see whether the load already succeeded.

For a target table named `loaded_trades` with that unique constraint, run this insert twice. The table still has one row for T01’s 08:00 trade, with a price of `85.20` and source sequence `101`.

```sql
insert into loaded_trades (trader_id, instrument, trade_ts, price, source_sequence)
values ('T01', 'POWER_DE_2026', timestamptz '2025-09-01 08:00:00+00', 85.20, 101)
on conflict (trader_id, instrument, trade_ts) do update
set price = excluded.price, source_sequence = excluded.source_sequence
where excluded.source_sequence > loaded_trades.source_sequence;
```

### Load retries and error handling

- **Retry temporary failures.** If the database connection times out or a transaction hits a deadlock, retry the same batch in a fresh transaction. For example, wait roughly 1, 2 and 4 seconds between attempts. Add a small random delay so concurrent jobs spread out their retries.
- **Quarantine permanent row failures.** If the load policy allows partial success, send a row the database permanently rejects to a dead-letter table. Record its batch ID, row ID, error and source location so someone can fix and replay it.
- **Alert when the load needs attention.** A missing destination column should fail the load and alert the owner immediately. Also alert when retries run out or rejects exceed the agreed threshold. Track attempts, rows loaded, rejects and load time.

| Load event | Example outcome |
| --- | --- |
| Batch `2025-09-01` times out | Wait about one second, then retry that batch ID. |
| The database rejects trade `3002` because its instrument is unknown | If partial loads are allowed, record `2025-09-01`, `3002`, the source file and `unknown instrument` in the dead-letter table. |
| All attempts time out | Mark the batch as failed and alert the pipeline owner. |

### Scheduling and monitoring

- **Choose Apache Airflow.** Schedule a daily workflow with three tasks in order: extract, validate and load. Airflow shows which task failed and lets operators rerun a past date. [Airflow timetables](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html) · [Airflow backfills](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html)
- **Give every run a clear date window.** For example, a September 1 backfill should read the same midnight-to-midnight UTC window as the original run. Use an Airflow pool to limit how many load tasks write to the database at once.
- **Monitor the data and the job.** Show input rows, rejects, duplicates removed, rows loaded and load time. If the September 1 file misses its expected arrival time, alert the pipeline owner even if no load task has started.

```text
2025-09-01 run → extract: 7 rows → validate: 7 clean, 0 rejected → load: 7 committed
```

### Schema evolution

- **Introduce optional columns in stages.** If the feed adds `venue`, add a nullable `venue` column to the destination first. Then update the Pydantic model and the load mapping to accept it. An older file still loads with `venue = null`, and a new file can load a value such as `"EEX"`.
- **Test both formats.** Run an older file and a new file through validation and loading. Keep explicit column lists in downstream queries so adding `venue` does not change their output.
- **Version changes that affect consumers.** If the source renames `instrument` to `product_code`, introduce a new schema version and let consumers migrate during a compatibility period. Keep the original raw files so each batch can be replayed with the right mapping.

| Source record | Value stored in the new `venue` column |
| --- | --- |
| Older file with trade `3001` and no `venue` field | `NULL` |
| Newer file with trade `3008` and `venue="EEX"` | `EEX` |

# Senior Data Engineer Technical Assessment

[Original assessment questions (PDF)](docs/assessment-questions.pdf)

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

   **Example.** T01 starts Tuesday at **300,000**. On Wednesday, a **10,000** trade arrives with a Tuesday trade time of **09:30**.

   | trade_id | Tuesday time | Running total before | Running total after | dbt action |
   | ---: | --- | ---: | ---: | --- |
   | 1 | 09:00 | 350,000 | 350,000 | Skip |
   | 3 | 09:30 | — | 360,000 | Insert |
   | 2 | 10:00 | 370,000 | 380,000 | Replace |

   The incremental query returns IDs **3** and **2**. dbt deletes the saved row for trade 2, then inserts both rows.

   **Full fact-table rows before the late trade.** Monday’s opening contribution came from one POWER trade worth **300,000**, which ranks first for the instrument.

   | trade_id | trader_id | instrument | notional | price | trade_ts | is_suspected_dup | running_notional | notional_rank |
   | ---: | --- | --- | ---: | ---: | --- | --- | ---: | ---: |
   | 1 | T01 | POWER_DE_2026 | 50000 | 85.20 | 2025-09-02 09:00:00 | false | 350000 | 2 |
   | 2 | T01 | POWER_DE_2026 | 20000 | 85.30 | 2025-09-02 10:00:00 | false | 370000 | 3 |

   **Full fact-table rows after the late trade.**

   | trade_id | trader_id | instrument | notional | price | trade_ts | is_suspected_dup | running_notional | notional_rank |
   | ---: | --- | --- | ---: | ---: | --- | --- | ---: | ---: |
   | 1 | T01 | POWER_DE_2026 | 50000 | 85.20 | 2025-09-02 09:00:00 | false | 350000 | 2 |
   | 3 | T01 | POWER_DE_2026 | 10000 | 85.25 | 2025-09-02 09:30:00 | false | 360000 | 4 |
   | 2 | T01 | POWER_DE_2026 | 20000 | 85.30 | 2025-09-02 10:00:00 | false | 380000 | 3 |

   Wednesday starts at **380,000**. If Wednesday’s trades were already loaded, recalculate their totals too. Recheck duplicate flags for matching trades within 60 seconds of the late trade and refresh ranks for its instrument. Include any older rows whose stored rank changed. If the source deletes a trade, explicitly delete its saved row because its ID is absent from the replacement rows.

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

### 1. How can we rerun a date without creating duplicates?

- Save the input file or feed offsets and the original arrival sequence. Replay that same input on a rerun.
- Give the destination a unique key on `(trader_id, instrument, trade_ts)`. Insert a new key and update an existing one only when the incoming sequence is newer. Commit the trade rows and batch status in the same transaction.

```sql
insert into loaded_trades (trader_id, instrument, trade_ts, price, source_sequence)
values ('T01', 'POWER_DE_2026', timestamptz '2025-09-01 08:00:00+00', 85.20, 101)
on conflict (trader_id, instrument, trade_ts) do update
set price = excluded.price, source_sequence = excluded.source_sequence
where excluded.source_sequence > loaded_trades.source_sequence;
```

Run the insert twice. T01’s 08:00 trade still occupies one row. If sequence 102 arrives with a new price, it updates that row.

### 2. What happens when the database load fails?

- Retry timeouts and deadlocks with increasing delays and a little random jitter. Each retry uses the same batch ID and a fresh transaction.
- If partial loads are allowed, put permanently rejected rows in a dead-letter table with their batch ID, source row and error. Alert when retries run out, the reject threshold is exceeded, or a permanent batch error occurs.

```python
from random import uniform
from time import sleep

batch_id = "2025-09-01"
for delay in (0, 1, 2, 4):
    if delay:
        sleep(delay + uniform(0, 0.25))
    try:
        load_in_transaction(batch_id)
        break
    except TemporaryDatabaseError:
        continue
    except PermanentDatabaseError:
        alert_owner(batch_id)
        raise
else:
    alert_owner(batch_id)
    raise RuntimeError(f"Retries exhausted for {batch_id}")
```

The database adapter would supply the load function and classify its errors. For example, a timeout retries the batch after about one second. A missing destination column alerts the owner immediately.

### 3. What would we use to schedule and monitor it?

- **Use Prefect.** Its UI shows the task dependencies, status and logs for each run. The demo wraps the Q2 pipeline in three tasks and logs how many trades were read, rejected, superseded and loaded.
- **Schedule a deployment.** The demo runs daily at **01:00 UTC** and replays the Q1 CSV into a separate DuckDB database. In production, pass a batch date or immutable source reference so an operator can rerun a specific date. [Prefect deployments](https://docs.prefect.io/v3/how-to-guides/deployment_infra/run-flows-in-local-processes)
- **Alert in Slack.** Configure an automation for the deployment’s failed-run event, with a Slack Webhook block for a channel such as `#data-pipeline-alerts`. Include the run link and batch date in the message so an operator can find the logs. [Prefect notifications](https://docs.prefect.io/v3/how-to-guides/automations/custom-notifications)

```python
@flow(name="daily-trade-etl")
def daily_trade_etl():
    source = extract.submit()
    clean = validate.submit(source)
    load.submit(clean).result()
```

**Run graph and logs.** The arrows show `extract → validate → load`. This run logged seven clean rows, zero rejects and seven loaded rows.

[![Prefect run graph and logs for the three ETL tasks](docs/prefect-run.png)](docs/prefect-run.png)

**Daily schedule.** The deployment shows the 01:00 UTC schedule and its next scheduled run.

[![Prefect deployment with a daily 01:00 schedule and a completed run](docs/prefect-schedule.png)](docs/prefect-schedule.png)

**Slack failure alert.** The screenshot shows a disabled example rule with a placeholder webhook. To use it, save an incoming webhook for your real Slack channel in a Prefect Slack Webhook block, then configure a failed-run automation to send a notification through that block.

[![Disabled Prefect automation configured with a Slack webhook action](docs/prefect-slack-alert.png)](docs/prefect-slack-alert.png)

<details>
<summary>Run the Prefect demo locally</summary>

From the repo root, create an environment and start the local server.

```sh
python3 -m venv .venv-prefect
source .venv-prefect/bin/activate
python -m pip install -r requirements-prefect.txt
mkdir -p .prefect-demo/home
PREFECT_HOME="$PWD/.prefect-demo/home" prefect server start --host 127.0.0.1
```

In a second terminal in the repo root, start the deployment runner.

```sh
source .venv-prefect/bin/activate
export PREFECT_HOME="$PWD/.prefect-demo/home"
export PREFECT_API_URL=http://127.0.0.1:4200/api
export PREFECT_LOGGING_EXTRA_LOGGERS=q2_pipeline
python prefect_flow.py
```

Open the [Prefect UI](http://127.0.0.1:4200/), select **Deployments → daily-utc → Run**, and open the run to see the graph and logs. Keep both processes running for the schedule to execute. The full flow is in [prefect_flow.py](prefect_flow.py).

</details>

### 4. How would we add a column safely?

- For a new optional field such as `venue`, add a nullable destination column first. Then update validation, the list of retained input columns and the load mapping.
- Test one old file and one new file. For a breaking change such as renaming `instrument`, version the schema and give consumers time to migrate.

```python
from typing import Optional

from q2_pipeline import Trade


class TradeV2(Trade):
    venue: Optional[str] = None
```

With the same six trade fields, an older row without `venue` loads as SQL `NULL`. A newer row with `venue="EEX"` stores `EEX`.

**Another option is to land the raw record as JSON.** Keep the original payload and extract named, typed columns in staging. A new source field can land in the JSON immediately. Add it to the staging schema once downstream users need it and validate the field when you expose it. The raw payload also lets you backfill it later.

```sql
with raw_trades (payload) as (
    values
        (json '{"trade_id": 3001}'),
        (json '{"trade_id": 3008, "venue": "EEX"}')
)
select
    payload as raw_json,
    cast(json_extract_string(payload, '$.trade_id') as bigint) as trade_id,
    json_extract_string(payload, '$.venue') as venue
from raw_trades
order by trade_id;
```

The result shows the raw payload alongside the extracted `trade_id` and `venue`. The older trade has `NULL` for `venue`. Keep the staged column list explicit so other new JSON keys stay in the raw payload until you choose to expose them. [DuckDB JSON functions](https://duckdb.org/docs/current/data/json/json_functions)

![DuckDB query output showing the raw JSON, extracted trade ID and optional venue](docs/duckdb-json-staging.png)

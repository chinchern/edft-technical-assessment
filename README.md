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

Run Q2 on the sample CSV from the repo root.

```sh
python q2_pipeline.py
```

For your own DataFrame, import and call `run_pipeline(source_df)`.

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

Build the whole fact table once. On each daily run, find which traders and instruments the new batch touches, then recalculate those groups. For example, if only **T01** sends a new **POWER** trade, the query can skip running totals for other traders and ranking for other instruments.

#### 1. Build and measure once

Read the six fields used by the query, then build the full fact table. Use `EXPLAIN ANALYZE` on representative data to see which window operation takes the most time.

<details>
<summary>Show the profiling query and the seven-row screenshot</summary>

Run this in the DuckDB UI after `dbt build`.

```sql
explain analyze
select * from trades.main.int_trade_metrics;
```

<img width="1700" height="1058" alt="DuckDB EXPLAIN ANALYZE output for int_trade_metrics" src="https://github.com/user-attachments/assets/5cfea961-4877-45bf-80b1-e8deafe945b4" />

The screenshot shows the three windows on the sample trades. Measure runtime and rows processed on larger trade history before and after making the incremental change. [DuckDB query profiling](https://duckdb.org/docs/current/sql/statements/profiling)

</details>

#### 2. Follow one late trade

T01 starts Tuesday at **300,000**. On Wednesday, trade **3** arrives for **10,000**. Its `trade_ts` says it happened on Tuesday at **09:30**. Use the **ingestion batch** to find that it arrived today and **`trade_ts`** to put it in the right position.

| trade_id | Tuesday trade time | notional | Running total before | Running total after |
| ---: | --- | ---: | ---: | ---: |
| 1 | 09:00 | 50,000 | 350,000 | 350,000 |
| 3 | 09:30 | 10,000 | — | 360,000 |
| 2 | 10:00 | 20,000 | 370,000 | 380,000 |

- **Duplicate flags and running totals** read T01’s trades. This lets the query check for matching trades within 60 seconds and correct trade 2’s total to **380,000**.
- **Ranks** read all POWER trades. For example, if T02 also has a POWER trade worth **5,000**, it drops from rank **4** to **5** when trade 3 arrives.

#### 3. Save the results with dbt

In the models, `is_incremental()` switches from the full history on the first run to the affected groups on later runs. The SQL calculates the metrics and joins them by `trade_id`. Then dbt’s `delete+insert` strategy replaces saved rows for the returned IDs and inserts new IDs. In the example, it inserts trade 3 and replaces trade 2 and T02’s affected POWER row. The simple group filter can also rewrite rows whose values stayed the same.

<details>
<summary>Show the four dbt SQL models and commands</summary>

Try these models in a scratch dbt project with `stg_trades` pointing to your example data. Use the same list of new trade IDs for each model. The demo takes IDs from a dbt variable. A production query would get them from the ingestion batch.

**`int_running_notional.sql`** selects the traders in the batch and recalculates their totals from their full trade history.

```sql
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='trade_id') }}

select
    trade_id,
    trader_id,
    trade_ts,
    sum(notional) over (
        partition by trader_id
        order by trade_ts, trade_id
        rows between unbounded preceding and current row
    ) as running_notional
from {{ ref('stg_trades') }}
{% if is_incremental() %}
where trader_id in (
    select trader_id
    from {{ ref('stg_trades') }}
    where trade_id in ({{ var('new_trade_ids') | join(', ') }})
)
{% endif %}
```

For example, save the above as `models/intermediate/int_running_notional.sql` and build it against the initial trades. Add trade 3 to the source behind staging, then run `dbt run --profiles-dir . --select int_running_notional --vars '{new_trade_ids: [3]}'`. dbt renders the inner filter as `where trade_id in (3)`. Pass a non-empty list of integer trade IDs for each incremental demo run. In production, the ingestion job would supply a batch ID or offset, and SQL would read the affected IDs from that batch.

**`int_trade_duplicate_flags.sql`** reads all trades for the traders in the batch. The window still compares only trades with the same trader, instrument, notional and price.

```sql
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='trade_id') }}

with neighbours as (
    select
        trade_id,
        trade_ts,
        lag(trade_ts) over (matching_trades) as previous_ts,
        lead(trade_ts) over (matching_trades) as next_ts
    from {{ ref('stg_trades') }}
    {% if is_incremental() %}
    where trader_id in (
        select trader_id
        from {{ ref('stg_trades') }}
        where trade_id in ({{ var('new_trade_ids') | join(', ') }})
    )
    {% endif %}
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
```

**`int_trade_ranks.sql`** reads every trade for the instruments in the batch. A new POWER trade can affect the ranks of POWER trades from other traders.

```sql
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='trade_id') }}

select
    trade_id,
    rank() over (partition by instrument order by notional desc) as notional_rank
from {{ ref('stg_trades') }}
{% if is_incremental() %}
where instrument in (
    select instrument
    from {{ ref('stg_trades') }}
    where trade_id in ({{ var('new_trade_ids') | join(', ') }})
)
{% endif %}
```

**`fct_trade_metrics.sql`** joins the three metric tables on `trade_id`. On incremental runs it writes rows that belong to an affected trader **or** an affected instrument.

```sql
{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='trade_id') }}

{% if is_incremental() %}
with batch as (
    select trader_id, instrument
    from {{ ref('stg_trades') }}
    where trade_id in ({{ var('new_trade_ids') | join(', ') }})
)
{% endif %}
select
    t.trade_id,
    t.trader_id,
    t.instrument,
    t.notional,
    t.price,
    t.trade_ts,
    d.is_suspected_dup,
    n.running_notional,
    r.notional_rank
from {{ ref('stg_trades') }} as t
inner join {{ ref('int_trade_duplicate_flags') }} as d on t.trade_id = d.trade_id
inner join {{ ref('int_running_notional') }} as n on t.trade_id = n.trade_id
inner join {{ ref('int_trade_ranks') }} as r on t.trade_id = r.trade_id
{% if is_incremental() %}
where t.trader_id in (select trader_id from batch)
   or t.instrument in (select instrument from batch)
{% endif %}
```

Run `dbt run --profiles-dir . --select +fct_trade_metrics` to build the models. After adding trade 3 to the source, rerun with `--vars '{new_trade_ids: [3]}'`. Pass a non-empty list of integer IDs on each incremental demo run. In this case dbt renders the ID filter as `where trade_id in (3)`.

For corrections that move a trade between traders or instruments, include both the old and new groups. For source deletions, remove the deleted IDs from the destination explicitly. Compare the incremental output with a full rebuild before using it at scale. [dbt DuckDB incremental strategies](https://github.com/duckdb/dbt-duckdb#incremental-strategies)

</details>

<details>
<summary>Full trade rows and optional tuning</summary>

**T01’s Tuesday rows before trade 3.** Monday’s opening contribution came from one POWER trade worth **300,000**, which ranks first for the instrument.

| trade_id | trader_id | instrument | notional | price | trade_ts | is_suspected_dup | running_notional | notional_rank |
| ---: | --- | --- | ---: | ---: | --- | --- | ---: | ---: |
| 1 | T01 | POWER_DE_2026 | 50000 | 85.20 | 2025-09-02 09:00:00 | false | 350000 | 2 |
| 2 | T01 | POWER_DE_2026 | 20000 | 85.30 | 2025-09-02 10:00:00 | false | 370000 | 3 |

**T01’s Tuesday rows after trade 3.**

| trade_id | trader_id | instrument | notional | price | trade_ts | is_suspected_dup | running_notional | notional_rank |
| ---: | --- | --- | ---: | ---: | --- | --- | ---: | ---: |
| 1 | T01 | POWER_DE_2026 | 50000 | 85.20 | 2025-09-02 09:00:00 | false | 350000 | 2 |
| 3 | T01 | POWER_DE_2026 | 10000 | 85.25 | 2025-09-02 09:30:00 | false | 360000 | 4 |
| 2 | T01 | POWER_DE_2026 | 20000 | 85.30 | 2025-09-02 10:00:00 | false | 380000 | 3 |

If recalculating the affected groups is still slow, narrow the duplicate scan to the affected timestamps plus 60 seconds on either side. Save closing totals for each trader so daily running totals can start from the previous day. If an instrument has many trades with the same notional, rank using counts per notional value. Compare any incremental version with a full rebuild on the same data before adopting it.

**Duplicate-check SQL**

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

**Running-total SQL using an opening balance**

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

</details>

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

**Rerunning the same batch should leave the database in the same state.** Use the same trade key as Q2: `(trader_id, instrument, trade_ts)`.

1. **Read the same input on a rerun.** Keep the original file or feed offsets and the source arrival sequence. Q2 uses that order to pick the last valid row for each key.
2. **Insert or update using the trade key.** Put a unique constraint on the key in the database. Insert a new key, or update an existing row only if the incoming source sequence is higher.
3. **Commit the rows and the batch status together.** If the connection drops during the load, the next attempt can check whether the batch was committed before retrying.

For example, these three loads all contain T01’s POWER trade at **08:00 UTC on September 1**.

| Load | Incoming sequence | Incoming price | Result in the database |
| --- | ---: | ---: | --- |
| First run | 101 | 85.20 | One row at 85.20 |
| Same batch rerun | 101 | 85.20 | One row at 85.20 |
| Later correction | 102 | 86.20 | One row at 86.20 |

<details>
<summary>Show the SQL upsert</summary>

The `loaded_trades` table has a unique constraint on `(trader_id, instrument, trade_ts)`.

```sql
insert into loaded_trades (trader_id, instrument, trade_ts, price, source_sequence)
values ('T01', 'POWER_DE_2026', timestamptz '2025-09-01 08:00:00+00', 85.20, 101)
on conflict (trader_id, instrument, trade_ts) do update
set price = excluded.price, source_sequence = excluded.source_sequence
where excluded.source_sequence > loaded_trades.source_sequence;
```

</details>

### 2. What happens when the database load fails?

- **The database is briefly unavailable.** If the connection times out while loading seven trades, try the same batch again in a fresh transaction. Wait about **1, 2, then 4 seconds** before the three retries. Add a small random delay so jobs that fail together spread out their retries. Reuse the batch ID so a retry can check whether the earlier attempt committed.
- **One trade has a permanent error.** If trade 3002 has an unknown instrument and the load allows partial success, save it in a **dead-letter table** with its batch ID, source row and error. Load the other six trades. Someone can fix and replay 3002 later.
- **The whole batch is blocked.** If the destination is missing a required column, stop and alert the owner immediately. Also alert if the retries run out or too many rows fail validation.

<details>
<summary>Show the retry code and transaction example</summary>

```python
from random import uniform
from time import sleep

batch_id = "B101"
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

The database adapter supplies the load function and classifies its errors.

**Save the trades and the batch record together.** Batch `B101` contains seven staged trades. The simplified load below shows both writes inside one transaction.

```sql
begin;

insert into loaded_trades (trade_id, price)
select trade_id, price
from staged_trades
where batch_id = 'B101';

insert into processed_batches (batch_id) values ('B101');

commit;
```

If the connection drops before the commit, the database rolls back the partial writes. If it drops after the commit, all seven trades and the batch record are already saved. The retry checks the batch record before attempting the load again.

```sql
select 1 from processed_batches where batch_id = 'B101';
```

- **A row comes back.** Skip the batch because it already committed.
- **No row comes back.** Retry all seven trades in a fresh transaction.

Set `batch_id` as the primary key of `processed_batches` so only one attempt can commit the same batch record.

</details>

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

Suppose the trade feed adds an optional `venue` field. **Old files should still load. New files should keep the venue when they supply it.**

| Source record | Expected `venue` in the table |
| --- | --- |
| Trade 3001 from an older file with no `venue` | `NULL` |
| Trade 3008 from a newer file with `venue="EEX"` | `EEX` |

**If Q2 writes to a typed table**

1. Add a nullable `venue` column to the existing database table first.
2. Update Q2 to accept and retain `venue` when present. Map missing values to `NULL` when loading.
3. Load an old file and a new file to check the two expected results above.

<details>
<summary>Show the database and Pydantic changes</summary>

```sql
alter table loaded_trades add column if not exists venue varchar;
```

```python
from typing import Optional

from q2_pipeline import Trade


class TradeV2(Trade):
    venue: Optional[str] = None
```

</details>

**If the source lands as raw JSON**

1. Save each record in a `payload` column. A new JSON key like `venue` fits in the existing raw table.
2. Extract `venue` in staging when a report or downstream model needs it. An older JSON record with no `venue` gives `NULL`.

![DuckDB query output showing the raw JSON, extracted trade ID and optional venue](docs/duckdb-json-staging.png)

<details>
<summary>Show the DuckDB staging query</summary>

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

[DuckDB JSON functions](https://duckdb.org/docs/current/data/json/json_functions)

</details>

**If a required field changes**, treat it as a new schema version. For example, if the source renames `instrument` to `product_code`, update staging to accept both versions during the changeover so reports can keep using `instrument`.

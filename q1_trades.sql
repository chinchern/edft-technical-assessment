-- DuckDB. The input has a unique trade_id and non-null trade fields.
WITH duplicate_neighbours AS (
    SELECT
        trade_id, trader_id, instrument, notional, price, trade_ts,
        LAG(trade_ts) OVER (duplicate_order) AS previous_ts,
        LEAD(trade_ts) OVER (duplicate_order) AS next_ts
    FROM trades
    WINDOW duplicate_order AS (
        PARTITION BY trader_id, instrument, notional, price
        ORDER BY trade_ts, trade_id
    )
)
SELECT
    trade_id,
    trader_id,
    instrument,
    notional,
    price,
    trade_ts,
    COALESCE(trade_ts - previous_ts <= INTERVAL '60 seconds', FALSE)
        OR COALESCE(next_ts - trade_ts <= INTERVAL '60 seconds', FALSE)
        AS is_suspected_dup,
    SUM(notional) OVER (
        PARTITION BY trader_id
        ORDER BY trade_ts, trade_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running_notional,
    RANK() OVER (
        PARTITION BY instrument
        ORDER BY notional DESC
    ) AS notional_rank
FROM duplicate_neighbours;

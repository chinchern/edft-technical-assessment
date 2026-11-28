with duplicate_neighbours as (
    select
        trade_id,
        trader_id,
        instrument,
        notional,
        price,
        trade_ts,
        lag(trade_ts) over (duplicate_order) as previous_ts,
        lead(trade_ts) over (duplicate_order) as next_ts
    from {{ ref('stg_trades') }}
    window duplicate_order as (
        partition by trader_id, instrument, notional, price
        order by trade_ts, trade_id
    )
)

select
    trade_id,
    trader_id,
    instrument,
    notional,
    price,
    trade_ts,
    coalesce(trade_ts - previous_ts <= INTERVAL '60 seconds', FALSE)
    or coalesce(next_ts - trade_ts <= INTERVAL '60 seconds', FALSE)
        as is_suspected_dup,
    sum(notional) over (
        partition by trader_id
        order by trade_ts, trade_id
        rows between unbounded preceding and current row
    ) as running_notional,
    rank() over (
        partition by instrument
        order by notional desc
    ) as notional_rank
from duplicate_neighbours

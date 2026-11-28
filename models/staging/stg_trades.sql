select
    cast(trade_id as bigint) as trade_id,
    cast(trader_id as varchar) as trader_id,
    cast(instrument as varchar) as instrument,
    cast(notional as bigint) as notional,
    cast(price as decimal(18, 6)) as price,
    cast(trade_ts as timestamp) as trade_ts
from {{ ref('raw_trades') }}

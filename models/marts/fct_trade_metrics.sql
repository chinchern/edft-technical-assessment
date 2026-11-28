select
    trade_id,
    trader_id,
    instrument,
    notional,
    price,
    trade_ts,
    is_suspected_dup,
    running_notional,
    notional_rank
from {{ ref('trade_metrics_calculation') }}

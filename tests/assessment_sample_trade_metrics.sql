with expected (trade_id, is_suspected_dup, running_notional, notional_rank) as (
    values
    (3001, true, 150000, 1),
    (3002, true, 300000, 1),
    (3003, true, 320000, 1),
    (3004, false, 450000, 1),
    (3005, true, 640000, 1),
    (3006, false, 500000, 1),
    (3007, false, 750000, 2)
)

select coalesce(actual.trade_id, expected.trade_id) as trade_id
from {{ ref('fct_trade_metrics') }} as actual
full outer join expected on actual.trade_id = expected.trade_id
where
    actual.trade_id is null
    or expected.trade_id is null
    or actual.is_suspected_dup is distinct from expected.is_suspected_dup
    or actual.running_notional is distinct from expected.running_notional
    or actual.notional_rank is distinct from expected.notional_rank

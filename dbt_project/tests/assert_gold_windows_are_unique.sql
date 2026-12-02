-- One row per (delivery_date, bidding_zone, window_hours) is the gold
-- contract consumed by the Home Assistant API. The API can safely request one
-- row because dbt build fails before publication if this query returns any.

select
    delivery_date,
    bidding_zone,
    window_hours
from {{ ref('int_gold_cheapest_windows') }}
group by 1, 2, 3
having count(*) > 1

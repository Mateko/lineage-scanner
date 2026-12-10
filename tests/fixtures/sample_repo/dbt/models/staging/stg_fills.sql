{{ config(materialized='view') }}
select
    f.fill_id,
    f.order_id,
    f.qty,
    f.price,
    o.account
from {{ source('oms', 'fills') }} f
join {{ source('oms', 'orders') }} o on o.order_id = f.order_id

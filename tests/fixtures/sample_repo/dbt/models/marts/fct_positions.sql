{{ config(materialized='table') }}
select account, sum(qty) as position, sum(qty * price) as cost_basis
from {{ ref('stg_fills') }}
group by account

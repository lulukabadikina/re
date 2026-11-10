{{ config(distributed_replicated=true) }}
with bounds as (
    select
        min(order_date) as start_date,
        max(order_date) as end_date
    from {{ ref('int_orders_with_payments') }}
    where not is_test_order
),

days as (
    select generate_series(start_date, end_date, interval '1 day')::date as date_day
    from bounds
)

select
    date_day,
    extract(year from date_day)::int                as year,
    extract(quarter from date_day)::int             as quarter,
    extract(month from date_day)::int               as month,
    to_char(date_day, 'YYYY-MM')                    as year_month,
    trim(to_char(date_day, 'Month'))                as month_name,
    extract(day from date_day)::int                 as day_of_month,
    extract(isodow from date_day)::int              as day_of_week,
    trim(to_char(date_day, 'Day'))                  as day_name,
    extract(isodow from date_day) in (6, 7)         as is_weekend,
    date_trunc('week', date_day)::date              as week_start_date,
    date_trunc('month', date_day)::date             as month_start_date
from days

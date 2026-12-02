-- По одной строке на каждый день заказа, включая дни с нулевыми показателями.
with bounds as (
    select min(cast(order_created_at as date)) as first_day,
           max(cast(order_created_at as date)) as last_day
    from iceberg.raw.orders
), calendar as (
    select order_date
    from bounds cross join unnest(sequence(first_day, last_day)) as days(order_date)
), source_payments as (
    select distinct order_id
    from iceberg.raw.payments
    where payment_status = 'success' and amount >= 0
), source_daily as (
    select cast(o.order_created_at as date) as order_date,
           count(*) as orders,
           count_if(o.status = 'paid' and p.order_id is not null) as confirmed,
           sum(o.total_amount) filter (where o.status = 'paid' and p.order_id is not null) as revenue
    from iceberg.raw.orders o
    left join source_payments p on o.order_id = p.order_id
    where o.status <> 'test'
    group by 1
), mart_daily as (
    select order_date, count(*) as orders, count_if(is_confirmed) as confirmed,
           sum(order_amount) filter (where is_confirmed) as revenue
    from iceberg.marts.fct_orders
    group by order_date
)
select d.order_date,
       coalesce(m.orders, 0) as orders,
       coalesce(m.confirmed, 0) as confirmed_orders,
       coalesce(m.revenue, decimal '0.00') as confirmed_revenue,
       coalesce(m.orders, 0) = coalesce(s.orders, 0)
       and coalesce(m.confirmed, 0) = coalesce(s.confirmed, 0)
       and coalesce(m.revenue, decimal '0.00') = coalesce(s.revenue, decimal '0.00') as matches_source
from calendar d
left join mart_daily m on d.order_date = m.order_date
left join source_daily s on d.order_date = s.order_date
order by d.order_date;

-- Итоговые контрольные показатели за весь период.
select min(order_date) as first_day, max(order_date) as last_day,
       count(*) as orders, count_if(is_confirmed) as confirmed_orders,
       sum(order_amount) filter (where is_confirmed) as confirmed_revenue,
       (select count(*) from iceberg.marts.fct_order_items) as order_items,
       (select count(*) from iceberg.marts.dim_customers) as customers,
       (select count(*) from iceberg.marts.dim_products) as products,
       (select count(*) from iceberg.marts.dim_dates) as calendar_days
from iceberg.marts.fct_orders;

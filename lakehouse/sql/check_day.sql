-- Каждая строка результата — ошибка, которую Airflow должен показать в логе.
with orders as (
    select * from iceberg.marts.fct_orders where order_date = date '{{ ds }}'
), items as (
    select * from iceberg.marts.fct_order_items where order_date = date '{{ ds }}'
), totals_by_order as (
    select order_id, sum(line_amount) as amount from items group by order_id
), expected as (
    select count(*) as orders
    from iceberg.raw.orders
    where order_created_at >= date '{{ ds }}'
      and order_created_at < date '{{ ds }}' + interval '1' day
      and status <> 'test'
)
select 'Дубликат или пустой ключ заказа' as issue, cast(order_id as varchar) as item
from orders
group by order_id
having count(*) > 1 or order_id is null
union all
select 'Дубликат или пустой ключ позиции', order_item_id
from items
group by order_item_id
having count(*) > 1 or order_item_id is null
union all
select 'Сумма позиций отличается от заказа', cast(o.order_id as varchar)
from orders o
left join totals_by_order i on o.order_id = i.order_id
where o.order_amount is distinct from i.amount
union all
select 'Число заказов отличается от raw', cast(count(*) as varchar)
from orders
having count(*) <> (select orders from expected)
union all
select 'У позиции отсутствует заказ или измерение', cast(i.order_id as varchar)
from items i
left join orders o on i.order_id = o.order_id
left join iceberg.marts.dim_customers c on i.customer_id = c.customer_id
left join iceberg.marts.dim_products p on i.product_id = p.product_id
left join iceberg.marts.dim_dates d on i.order_date = d.order_date
where o.order_id is null or c.customer_id is null or p.product_id is null or d.order_date is null

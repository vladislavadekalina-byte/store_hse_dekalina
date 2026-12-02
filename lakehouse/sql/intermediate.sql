create schema if not exists iceberg.intermediate;

create or replace view iceberg.intermediate.int_orders_with_payments as
with payments as (
    select order_id,
           count(*) as successful_payments_count,
           cast(sum(amount) as decimal(12, 2)) as paid_amount,
           min(paid_at) as first_paid_at
    from iceberg.staging.stg_payments
    where payment_status = 'success' and not is_refund
    group by order_id
), refunds as (
    select order_id, cast(-sum(amount) as decimal(12, 2)) as refunded_amount
    from iceberg.staging.stg_payments
    where is_refund
    group by order_id
), items as (
    select order_id, count(distinct product_id) as items_count
    from iceberg.staging.stg_order_items
    group by order_id
)
select o.order_id, o.customer_id, o.order_date, o.ordered_at, o.order_status,
       o.order_amount, o.is_test_order,
       coalesce(p.paid_amount, decimal '0.00') as paid_amount,
       coalesce(r.refunded_amount, decimal '0.00') as refunded_amount,
       cast(coalesce(p.paid_amount, decimal '0.00') - coalesce(r.refunded_amount, decimal '0.00') as decimal(12, 2)) as net_paid_amount,
       coalesce(p.successful_payments_count, 0) as successful_payments_count,
       p.first_paid_at,
       o.order_status = 'paid' and coalesce(p.successful_payments_count, 0) > 0 as is_confirmed,
       coalesce(i.items_count, 0) as items_count
from iceberg.staging.stg_orders o
left join payments p on p.order_id = o.order_id
left join refunds r on r.order_id = o.order_id
left join items i on i.order_id = o.order_id;

create or replace view iceberg.intermediate.int_product_categories as
select c.category_name, parent.category_name as parent_category_name,
       coalesce(root.category_name, parent.category_name, c.category_name) as root_category_name
from iceberg.staging.stg_product_categories c
left join iceberg.staging.stg_product_categories parent on c.parent_category_id = parent.category_id
left join iceberg.staging.stg_product_categories root on parent.parent_category_id = root.category_id;

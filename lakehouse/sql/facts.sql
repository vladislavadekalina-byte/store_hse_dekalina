-- Обновить факты только для заказов за сутки запуска.
merge into iceberg.marts.fct_orders t
using (
    select order_id, customer_id, order_date, ordered_at, order_status, order_amount,
           paid_amount, refunded_amount, net_paid_amount, successful_payments_count,
           first_paid_at, is_confirmed, items_count
    from iceberg.intermediate.int_orders_with_payments
    where order_date = date '{{ ds }}' and not is_test_order
) s
on t.order_id = s.order_id
when matched and (
    t.customer_id is distinct from s.customer_id
    or t.order_date is distinct from s.order_date
    or t.ordered_at is distinct from s.ordered_at
    or t.order_status is distinct from s.order_status
    or t.order_amount is distinct from s.order_amount
    or t.paid_amount is distinct from s.paid_amount
    or t.refunded_amount is distinct from s.refunded_amount
    or t.net_paid_amount is distinct from s.net_paid_amount
    or t.successful_payments_count is distinct from s.successful_payments_count
    or t.first_paid_at is distinct from s.first_paid_at
    or t.is_confirmed is distinct from s.is_confirmed
    or t.items_count is distinct from s.items_count
) then update set
    customer_id = s.customer_id,
    order_date = s.order_date,
    ordered_at = s.ordered_at,
    order_status = s.order_status,
    order_amount = s.order_amount,
    paid_amount = s.paid_amount,
    refunded_amount = s.refunded_amount,
    net_paid_amount = s.net_paid_amount,
    successful_payments_count = s.successful_payments_count,
    first_paid_at = s.first_paid_at,
    is_confirmed = s.is_confirmed,
    items_count = s.items_count
when not matched then insert (order_id, customer_id, order_date, ordered_at, order_status, order_amount, paid_amount, refunded_amount, net_paid_amount, successful_payments_count, first_paid_at, is_confirmed, items_count)
values (s.order_id, s.customer_id, s.order_date, s.ordered_at, s.order_status, s.order_amount, s.paid_amount, s.refunded_amount, s.net_paid_amount, s.successful_payments_count, s.first_paid_at, s.is_confirmed, s.items_count);

merge into iceberg.marts.fct_order_items t
using (
    select cast(i.order_id as varchar) || '-' || cast(i.product_id as varchar) as order_item_id,
           i.order_id, i.product_id, o.customer_id, o.order_date,
           i.quantity, i.unit_price, i.discount_amount, i.line_amount, o.is_confirmed
    from iceberg.staging.stg_order_items i
    join iceberg.marts.fct_orders o on i.order_id = o.order_id
    where o.order_date = date '{{ ds }}'
) s
on t.order_item_id = s.order_item_id
when matched and (
    t.customer_id is distinct from s.customer_id
    or t.order_date is distinct from s.order_date
    or t.quantity is distinct from s.quantity
    or t.unit_price is distinct from s.unit_price
    or t.discount_amount is distinct from s.discount_amount
    or t.line_amount is distinct from s.line_amount
    or t.is_confirmed is distinct from s.is_confirmed
) then update set
    customer_id = s.customer_id,
    order_date = s.order_date,
    quantity = s.quantity,
    unit_price = s.unit_price,
    discount_amount = s.discount_amount,
    line_amount = s.line_amount,
    is_confirmed = s.is_confirmed
when not matched then insert (order_item_id, order_id, product_id, customer_id, order_date, quantity, unit_price, discount_amount, line_amount, is_confirmed)
values (s.order_item_id, s.order_id, s.product_id, s.customer_id, s.order_date, s.quantity, s.unit_price, s.discount_amount, s.line_amount, s.is_confirmed);

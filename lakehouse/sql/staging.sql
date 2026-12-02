create schema if not exists iceberg.staging;

create or replace view iceberg.staging.stg_orders as
select order_id, customer_id, order_created_at as ordered_at,
       cast(order_created_at as date) as order_date,
       status as order_status, total_amount as order_amount,
       status = 'test' as is_test_order
from iceberg.raw.orders;

create or replace view iceberg.staging.stg_payments as
select p.payment_id, p.order_id, p.paid_at, p.payment_status, p.amount,
       p.payment_status = 'success' and p.amount < 0 as is_refund
from iceberg.raw.payments p;

create or replace view iceberg.staging.stg_order_items as
select i.order_id, i.product_id, i.quantity, i.unit_price, i.discount_amount,
       i.quantity * i.unit_price - i.discount_amount as line_amount
from iceberg.raw.order_items i;

create or replace view iceberg.staging.stg_customers as
select customer_id, registered_at, city, acquisition_channel
from iceberg.raw.customers;

create or replace view iceberg.staging.stg_products as
select product_id, product_name, brand, category
from iceberg.raw.products;

create or replace view iceberg.staging.stg_product_categories as
select category_id, category_name, parent_category_id
from iceberg.raw.product_categories;

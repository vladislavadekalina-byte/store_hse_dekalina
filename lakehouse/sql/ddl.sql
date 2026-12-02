create schema if not exists iceberg.marts;

create table if not exists iceberg.marts.fct_orders (
    order_id integer,
    customer_id integer,
    order_date date,
    ordered_at timestamp(6),
    order_status varchar,
    order_amount decimal(12, 2),
    paid_amount decimal(12, 2),
    refunded_amount decimal(12, 2),
    net_paid_amount decimal(12, 2),
    successful_payments_count bigint,
    first_paid_at timestamp(6),
    is_confirmed boolean,
    items_count bigint
)
with (partitioning = array['order_date']);

create table if not exists iceberg.marts.fct_order_items (
    order_item_id varchar,
    order_id integer,
    product_id integer,
    customer_id integer,
    order_date date,
    quantity integer,
    unit_price decimal(12,2),
    discount_amount decimal(12, 2),
    line_amount decimal(12,2),
    is_confirmed boolean
)
with (partitioning = array['order_date']);

create table if not exists iceberg.marts.dim_customers (
    customer_id integer,
    registered_at timestamp(6),
    city varchar,
    acquisition_channel varchar,
    first_confirmed_order_id integer,
    first_confirmed_at timestamp(6),
    confirmed_orders_count bigint,
    confirmed_revenue decimal(12,2),
    is_buyer boolean
);

create table if not exists iceberg.marts.dim_products (
    product_id integer,
    product_name varchar,
    brand varchar,
    category_name varchar,
    parent_category_name varchar,
    root_category_name varchar
);

create table if not exists iceberg.marts.dim_dates (
    order_date date,
    year integer,
    quarter integer,
    month integer,
    day_of_week integer,
    is_weekend boolean
);

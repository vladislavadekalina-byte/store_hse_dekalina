-- Товары и календарь используют весь учебный набор.
merge into iceberg.marts.dim_products t
using (
    select p.product_id, p.product_name, p.brand, c.category_name,
           c.parent_category_name, c.root_category_name
    from iceberg.staging.stg_products p
    join iceberg.intermediate.int_product_categories c on p.category = c.category_name
) s
on t.product_id = s.product_id
when not matched then
    insert (product_id, product_name, brand, category_name, parent_category_name, root_category_name)
    values (s.product_id, s.product_name, s.brand, s.category_name, s.parent_category_name, s.root_category_name);

merge into iceberg.marts.dim_dates t
using (
    with bounds as (
        select min(order_date) as first_day, max(order_date) as last_day
        from iceberg.staging.stg_orders
    )
    select day as order_date, year(day) as year, quarter(day) as quarter,
           month(day) as month, day_of_week(day) as day_of_week,
           day_of_week(day) in (6, 7) as is_weekend
    from bounds cross join unnest(sequence(first_day, last_day)) as days(day)
) s
on t.order_date = s.order_date
when not matched then
    insert (order_date, year, quarter, month, day_of_week, is_weekend)
    values (s.order_date, s.year, s.quarter, s.month, s.day_of_week, s.is_weekend);

-- Показатели клиента считаются по всем опубликованным дням.
merge into iceberg.marts.dim_customers t
using (
    with ranked_purchases as (
        select order_id, customer_id, ordered_at, order_amount,
               row_number() over (partition by customer_id order by ordered_at, order_id) as purchase_no
        from iceberg.marts.fct_orders
        where is_confirmed
    ), purchases as (
        select customer_id, count(*) as confirmed_orders_count, sum(order_amount) as confirmed_revenue,
               max(order_id) filter (where purchase_no = 1) as first_confirmed_order_id,
               min(ordered_at) as first_confirmed_at
        from ranked_purchases
        group by customer_id
    )
    select c.customer_id, c.registered_at, c.city, c.acquisition_channel,
           p.first_confirmed_order_id, p.first_confirmed_at,
           coalesce(p.confirmed_orders_count, 0) as confirmed_orders_count,
           cast(coalesce(p.confirmed_revenue, decimal '0.00') as decimal(18, 2)) as confirmed_revenue,
           p.customer_id is not null as is_buyer
    from iceberg.staging.stg_customers c
    left join purchases p on c.customer_id = p.customer_id
) s
on t.customer_id = s.customer_id
when matched and (
    t.registered_at is distinct from s.registered_at
    or t.city is distinct from s.city
    or t.acquisition_channel is distinct from s.acquisition_channel
    or t.first_confirmed_order_id is distinct from s.first_confirmed_order_id
    or t.first_confirmed_at is distinct from s.first_confirmed_at
    or t.confirmed_orders_count is distinct from s.confirmed_orders_count
    or t.confirmed_revenue is distinct from s.confirmed_revenue
    or t.is_buyer is distinct from s.is_buyer
) then update set
    registered_at = s.registered_at,
    city = s.city,
    acquisition_channel = s.acquisition_channel,
    first_confirmed_order_id = s.first_confirmed_order_id,
    first_confirmed_at = s.first_confirmed_at,
    confirmed_orders_count = s.confirmed_orders_count,
    confirmed_revenue = s.confirmed_revenue,
    is_buyer = s.is_buyer
when not matched then insert (customer_id, registered_at, city, acquisition_channel, first_confirmed_order_id, first_confirmed_at, confirmed_orders_count, confirmed_revenue, is_buyer)
values (s.customer_id, s.registered_at, s.city, s.acquisition_channel, s.first_confirmed_order_id, s.first_confirmed_at, s.confirmed_orders_count, s.confirmed_revenue, s.is_buyer);

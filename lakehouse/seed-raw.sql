create schema if not exists iceberg.raw;

create table if not exists iceberg.raw.orders as
select * from postgres.public.orders;

create table if not exists iceberg.raw.payments as
select * from postgres.public.payments;

create table if not exists iceberg.raw.customers as
select * from postgres.public.customers;

create table if not exists iceberg.raw.order_items as
select * from postgres.public.order_items;

create table if not exists iceberg.raw.products as
select * from postgres.public.products;

create table if not exists iceberg.raw.product_categories as
select * from postgres.public.product_categories;

create table if not exists iceberg.raw.events as
select * from postgres.public.events;

select (select count(*) from iceberg.raw.orders) as orders,
       (select count(*) from iceberg.raw.order_items) as order_items,
       (select count(*) from iceberg.raw.payments) as payments;

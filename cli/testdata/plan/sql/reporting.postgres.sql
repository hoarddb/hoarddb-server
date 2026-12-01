--
-- PostgreSQL database dump
--

-- Dumped from database version 16.4
-- Dumped by pg_dump version 16.4

SET standard_conforming_strings = on;

CREATE TABLE public.regions (
    id integer PRIMARY KEY,
    name text NOT NULL
);

CREATE TABLE public.customers (
    id integer PRIMARY KEY,
    name text NOT NULL,
    region_id integer REFERENCES public.regions(id)
);

CREATE TABLE public.products (
    id integer PRIMARY KEY,
    sku text NOT NULL,
    name text NOT NULL,
    price numeric(10,2) NOT NULL
);

CREATE TABLE public.orders (
    id bigint PRIMARY KEY,
    customer_id integer NOT NULL REFERENCES public.customers(id),
    placed_at timestamp with time zone DEFAULT now() NOT NULL,
    total numeric(12,2)
);

CREATE TABLE public.order_lines (
    id bigint PRIMARY KEY,
    order_id bigint NOT NULL REFERENCES public.orders(id),
    product_id integer NOT NULL REFERENCES public.products(id),
    quantity integer NOT NULL,
    price numeric(10,2) NOT NULL
);

CREATE TABLE public.stock (
    product_id integer PRIMARY KEY REFERENCES public.products(id),
    quantity integer NOT NULL
);

--
-- PostgreSQL database dump complete
--

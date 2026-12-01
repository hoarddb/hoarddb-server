--
-- PostgreSQL database dump
--

-- Dumped from database version 16.4
-- Dumped by pg_dump version 16.4

SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);

CREATE TYPE public.deal_stage AS ENUM (
    'lead',
    'won',
    'lost'
);

CREATE DOMAIN public.money_amount AS numeric(12,2);

CREATE TABLE public.accounts (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name text NOT NULL,
    owner_user_id integer,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.users (
    id integer NOT NULL,
    login character varying(80) NOT NULL,
    display_name text
);

CREATE TABLE public.groups (
    id integer NOT NULL,
    name text NOT NULL
);

CREATE TABLE public.group_members (
    group_id integer NOT NULL,
    user_id integer NOT NULL
);

CREATE TABLE public.account_grants (
    id integer NOT NULL,
    account_id uuid NOT NULL,
    group_id integer NOT NULL,
    perm character varying(10) DEFAULT 'read'::character varying NOT NULL
);

CREATE TABLE public.contacts (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    account_id uuid NOT NULL,
    first_name text,
    last_name text,
    email text,
    phone text,
    city text,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.activities (
    id bigint NOT NULL,
    contact_id uuid NOT NULL,
    kind text NOT NULL,
    note text,
    happened_at timestamp with time zone DEFAULT now() NOT NULL,
    amount public.money_amount
);

CREATE TABLE public.deals (
    id integer NOT NULL,
    account_id uuid NOT NULL,
    stage public.deal_stage DEFAULT 'lead'::public.deal_stage NOT NULL,
    value numeric(12,2)
);

CREATE TABLE public.deal_lines (
    deal_id integer NOT NULL,
    line_no integer NOT NULL,
    sku text NOT NULL,
    quantity integer NOT NULL
);

CREATE VIEW public.visible_accounts AS
 SELECT a.id,
    a.name,
    g.group_id
   FROM (public.accounts a
     JOIN public.account_grants g ON ((g.account_id = a.id)));

ALTER TABLE ONLY public.accounts ADD CONSTRAINT accounts_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.users ADD CONSTRAINT users_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.groups ADD CONSTRAINT groups_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.group_members ADD CONSTRAINT group_members_pkey PRIMARY KEY (group_id, user_id);
ALTER TABLE ONLY public.account_grants ADD CONSTRAINT account_grants_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.contacts ADD CONSTRAINT contacts_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.activities ADD CONSTRAINT activities_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.deals ADD CONSTRAINT deals_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.deal_lines ADD CONSTRAINT deal_lines_pkey PRIMARY KEY (deal_id, line_no);

CREATE INDEX contacts_account ON public.contacts USING btree (account_id);
CREATE INDEX contacts_name ON public.contacts USING btree (last_name, first_name);
CREATE INDEX contacts_email_lower ON public.contacts USING btree (lower(email));
CREATE INDEX activities_contact ON public.activities USING btree (contact_id, happened_at DESC);
CREATE UNIQUE INDEX users_login ON public.users USING btree (login);

ALTER TABLE ONLY public.account_grants ADD CONSTRAINT account_grants_account_id_fkey FOREIGN KEY (account_id) REFERENCES public.accounts(id);
ALTER TABLE ONLY public.account_grants ADD CONSTRAINT account_grants_group_id_fkey FOREIGN KEY (group_id) REFERENCES public.groups(id);
ALTER TABLE ONLY public.group_members ADD CONSTRAINT group_members_group_id_fkey FOREIGN KEY (group_id) REFERENCES public.groups(id);
ALTER TABLE ONLY public.group_members ADD CONSTRAINT group_members_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id);
ALTER TABLE ONLY public.contacts ADD CONSTRAINT contacts_account_id_fkey FOREIGN KEY (account_id) REFERENCES public.accounts(id);
ALTER TABLE ONLY public.activities ADD CONSTRAINT activities_contact_id_fkey FOREIGN KEY (contact_id) REFERENCES public.contacts(id);
ALTER TABLE ONLY public.deals ADD CONSTRAINT deals_account_id_fkey FOREIGN KEY (account_id) REFERENCES public.accounts(id);
ALTER TABLE ONLY public.deal_lines ADD CONSTRAINT deal_lines_deal_id_fkey FOREIGN KEY (deal_id) REFERENCES public.deals(id);

--
-- PostgreSQL database dump complete
--

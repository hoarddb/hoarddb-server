--
-- PostgreSQL database dump
--

-- Dumped from database version 16.4
-- Dumped by pg_dump version 16.4

SET statement_timeout = 0;
SET lock_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET default_tablespace = '';
SET default_table_access_method = heap;

CREATE FUNCTION public.touch_post() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  NEW.title := trim(NEW.title);
  RETURN NEW;
END;
$$;

CREATE TABLE public.users (
    id bigint NOT NULL,
    email character varying(255) NOT NULL,
    name character varying(120) DEFAULT 'canary-default-4412'::character varying NOT NULL,
    avatar bytea,
    active boolean DEFAULT true NOT NULL,
    created_at timestamp without time zone DEFAULT now() NOT NULL
);

CREATE SEQUENCE public.users_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.users_id_seq OWNED BY public.users.id;

CREATE TABLE public.posts (
    id bigint NOT NULL,
    author_id bigint NOT NULL,
    title character varying(200) NOT NULL,
    body text NOT NULL,
    tags text[] DEFAULT '{}'::text[] NOT NULL,
    created_at timestamp with time zone NOT NULL
);

CREATE TABLE public.comments (
    id bigint NOT NULL,
    post_id bigint NOT NULL,
    author_id bigint NOT NULL,
    body text NOT NULL,
    created_at timestamp with time zone NOT NULL
);

CREATE TABLE public.tags (
    id integer NOT NULL,
    name character varying(60) NOT NULL
);

CREATE TABLE public.post_tags (
    post_id bigint NOT NULL,
    tag_id integer NOT NULL
);

CREATE TABLE public.page_views (
    id bigint NOT NULL,
    post_id bigint NOT NULL,
    seen_at timestamp with time zone NOT NULL
)
PARTITION BY RANGE (seen_at);

CREATE TABLE public.page_views_2026_01 (
    id bigint NOT NULL,
    post_id bigint NOT NULL,
    seen_at timestamp with time zone NOT NULL
);

CREATE VIEW public.recent_posts AS
 SELECT p.id,
    p.title
   FROM public.posts p
  WHERE (p.created_at > '2026-01-01 00:00:00+00'::timestamp with time zone);

COMMENT ON COLUMN public.users.email IS 'CANARY-COMMENT-9921';

COPY public.users (id, email, name, avatar, active, created_at) FROM stdin;
1	canary.mail.7731@example.test	Canary Person 7731	\N	t	2026-01-01 00:00:00
2	other@example.test	O'Neil; DROP TABLE users;	\N	f	2026-01-02 00:00:00
\.

ALTER TABLE ONLY public.page_views ATTACH PARTITION public.page_views_2026_01 FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('2026-02-01 00:00:00+00');

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_email_key UNIQUE (email);

ALTER TABLE ONLY public.posts
    ADD CONSTRAINT posts_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.comments
    ADD CONSTRAINT comments_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.tags
    ADD CONSTRAINT tags_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.post_tags
    ADD CONSTRAINT post_tags_pkey PRIMARY KEY (post_id, tag_id);

ALTER TABLE ONLY public.page_views
    ADD CONSTRAINT page_views_pkey PRIMARY KEY (id, seen_at);

CREATE INDEX comments_post ON public.comments USING btree (post_id, created_at);

CREATE INDEX posts_author ON public.posts USING btree (author_id, created_at);

CREATE UNIQUE INDEX tags_name ON public.tags USING btree (name);

ALTER TABLE ONLY public.posts
    ADD CONSTRAINT posts_author_id_fkey FOREIGN KEY (author_id) REFERENCES public.users(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.post_tags
    ADD CONSTRAINT post_tags_post_id_fkey FOREIGN KEY (post_id) REFERENCES public.posts(id);

ALTER TABLE ONLY public.post_tags
    ADD CONSTRAINT post_tags_tag_id_fkey FOREIGN KEY (tag_id) REFERENCES public.tags(id);

--
-- PostgreSQL database dump complete
--

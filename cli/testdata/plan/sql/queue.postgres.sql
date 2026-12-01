--
-- PostgreSQL database dump
--

-- Dumped from database version 16.4
-- Dumped by pg_dump version 16.4

SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);

CREATE TABLE public.queues (
    id integer NOT NULL,
    name character varying(80) NOT NULL,
    paused boolean DEFAULT false NOT NULL
);

CREATE TABLE public.workers (
    id integer NOT NULL,
    host character varying(120) NOT NULL,
    seen_at timestamp without time zone NOT NULL
);

CREATE TABLE public.jobs (
    id bigint NOT NULL,
    queue_id integer NOT NULL,
    status character varying(10) DEFAULT 'ready'::character varying NOT NULL,
    payload jsonb NOT NULL,
    run_at timestamp without time zone NOT NULL,
    locked_by integer,
    attempts integer DEFAULT 0 NOT NULL
);

CREATE TABLE public.job_events (
    id bigint NOT NULL,
    job_id bigint NOT NULL,
    kind character varying(30) NOT NULL,
    at timestamp without time zone NOT NULL
);

ALTER TABLE ONLY public.queues ADD CONSTRAINT queues_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.queues ADD CONSTRAINT queues_name_key UNIQUE (name);
ALTER TABLE ONLY public.workers ADD CONSTRAINT workers_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.jobs ADD CONSTRAINT jobs_pkey PRIMARY KEY (id);
ALTER TABLE ONLY public.job_events ADD CONSTRAINT job_events_pkey PRIMARY KEY (id);

CREATE INDEX jobs_pick ON public.jobs USING btree (queue_id, status, run_at, id);
CREATE INDEX jobs_ready ON public.jobs USING btree (run_at) WHERE ((status)::text = 'ready'::text);
CREATE INDEX job_events_job ON public.job_events USING btree (job_id, at);

ALTER TABLE ONLY public.jobs ADD CONSTRAINT jobs_queue_id_fkey FOREIGN KEY (queue_id) REFERENCES public.queues(id);
ALTER TABLE ONLY public.job_events ADD CONSTRAINT job_events_job_id_fkey FOREIGN KEY (job_id) REFERENCES public.jobs(id);

--
-- PostgreSQL database dump complete
--

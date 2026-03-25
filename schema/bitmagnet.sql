--
-- PostgreSQL database dump
--

\restrict XMJUrka1f6rJVfPBNnh5Zg2labopFpQMz9EImBKgFkbVA3NL20Rbf7YjFu5zLSw

-- Dumped from database version 15.17
-- Dumped by pg_dump version 15.17

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: btree_gin; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS btree_gin WITH SCHEMA public;


--
-- Name: EXTENSION btree_gin; Type: COMMENT; Schema: -; Owner: 
--

COMMENT ON EXTENSION btree_gin IS 'support for indexing common datatypes in GIN';


--
-- Name: pg_trgm; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public;


--
-- Name: EXTENSION pg_trgm; Type: COMMENT; Schema: -; Owner: 
--

COMMENT ON EXTENSION pg_trgm IS 'text similarity measurement and index searching based on trigrams';


--
-- Name: FilesStatus; Type: TYPE; Schema: public; Owner: bitmagnet
--

CREATE TYPE public."FilesStatus" AS ENUM (
    'no_info',
    'single',
    'multi',
    'over_threshold'
);


ALTER TYPE public."FilesStatus" OWNER TO bitmagnet;

--
-- Name: queue_job_status; Type: TYPE; Schema: public; Owner: bitmagnet
--

CREATE TYPE public.queue_job_status AS ENUM (
    'pending',
    'processed',
    'retry',
    'failed'
);


ALTER TYPE public.queue_job_status OWNER TO bitmagnet;

--
-- Name: budgeted_count(text, double precision); Type: FUNCTION; Schema: public; Owner: bitmagnet
--

CREATE FUNCTION public.budgeted_count(query text, budget double precision, OUT count integer, OUT cost double precision, OUT budget_exceeded boolean, OUT plan jsonb) RETURNS record
    LANGUAGE plpgsql
    AS $$
BEGIN
    EXECUTE 'EXPLAIN (FORMAT JSON) ' || query INTO plan;
    cost := plan->0->'Plan'->'Total Cost';
    IF cost > budget THEN
        count := plan->0->'Plan'->'Plan Rows';
        budget_exceeded := true;
    ELSE
        EXECUTE 'SELECT count(*) FROM (' || query || ') AS subquery' INTO count;
        budget_exceeded := false;
    END IF;
END;
$$;


ALTER FUNCTION public.budgeted_count(query text, budget double precision, OUT count integer, OUT cost double precision, OUT budget_exceeded boolean, OUT plan jsonb) OWNER TO bitmagnet;

--
-- Name: queue_announce_job(); Type: FUNCTION; Schema: public; Owner: bitmagnet
--

CREATE FUNCTION public.queue_announce_job() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
BEGIN
  PERFORM pg_notify(CAST(NEW.queue AS text), CAST(NEW.id AS text));
  RETURN NEW;
END;
$$;


ALTER FUNCTION public.queue_announce_job() OWNER TO bitmagnet;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: bloom_filters; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.bloom_filters (
    key text NOT NULL,
    bytes bytea NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


ALTER TABLE public.bloom_filters OWNER TO bitmagnet;

--
-- Name: content; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.content (
    type text NOT NULL,
    source text NOT NULL,
    id text NOT NULL,
    title text NOT NULL,
    release_date date,
    release_year integer,
    adult boolean,
    original_language text,
    original_title text,
    overview text,
    runtime integer,
    popularity double precision,
    vote_average double precision,
    vote_count bigint,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    tsv tsvector,
    CONSTRAINT content_check CHECK (((release_date IS NULL) OR (release_year = (to_char((release_date)::timestamp with time zone, 'yyyy'::text))::integer)))
);


ALTER TABLE public.content OWNER TO bitmagnet;

--
-- Name: content_attributes; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.content_attributes (
    content_type text NOT NULL,
    content_source text NOT NULL,
    content_id text NOT NULL,
    source text NOT NULL,
    key text NOT NULL,
    value text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


ALTER TABLE public.content_attributes OWNER TO bitmagnet;

--
-- Name: content_collections; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.content_collections (
    type text NOT NULL,
    source text NOT NULL,
    id text NOT NULL,
    name text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


ALTER TABLE public.content_collections OWNER TO bitmagnet;

--
-- Name: content_collections_content; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.content_collections_content (
    content_type text NOT NULL,
    content_source text NOT NULL,
    content_id text NOT NULL,
    content_collection_type text NOT NULL,
    content_collection_source text NOT NULL,
    content_collection_id text NOT NULL
);


ALTER TABLE public.content_collections_content OWNER TO bitmagnet;

--
-- Name: goose_db_version; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.goose_db_version (
    id integer NOT NULL,
    version_id bigint NOT NULL,
    is_applied boolean NOT NULL,
    tstamp timestamp without time zone DEFAULT now() NOT NULL
);


ALTER TABLE public.goose_db_version OWNER TO bitmagnet;

--
-- Name: goose_db_version_id_seq; Type: SEQUENCE; Schema: public; Owner: bitmagnet
--

ALTER TABLE public.goose_db_version ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (
    SEQUENCE NAME public.goose_db_version_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: key_values; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.key_values (
    key text NOT NULL,
    value text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


ALTER TABLE public.key_values OWNER TO bitmagnet;

--
-- Name: metadata_sources; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.metadata_sources (
    key text NOT NULL,
    name text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


ALTER TABLE public.metadata_sources OWNER TO bitmagnet;

--
-- Name: queue_jobs; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.queue_jobs (
    id text DEFAULT gen_random_uuid() NOT NULL,
    fingerprint text NOT NULL,
    queue text NOT NULL,
    status public.queue_job_status DEFAULT 'pending'::public.queue_job_status NOT NULL,
    payload jsonb NOT NULL,
    retries integer DEFAULT 0 NOT NULL,
    max_retries integer DEFAULT 0 NOT NULL,
    run_after timestamp with time zone NOT NULL,
    ran_at timestamp with time zone,
    error text,
    deadline timestamp with time zone,
    archival_duration interval NOT NULL,
    created_at timestamp with time zone NOT NULL,
    priority integer DEFAULT 0 NOT NULL
);


ALTER TABLE public.queue_jobs OWNER TO bitmagnet;

--
-- Name: torrent_contents; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.torrent_contents (
    id text GENERATED ALWAYS AS (((((((encode(info_hash, 'hex'::text) || ':'::text) || COALESCE(content_type, '?'::text)) || ':'::text) || COALESCE(content_source, '?'::text)) || ':'::text) || COALESCE(content_id, '?'::text))) STORED NOT NULL,
    info_hash bytea NOT NULL,
    content_type text,
    content_source text,
    content_id text,
    languages jsonb,
    episodes jsonb,
    video_resolution text,
    video_source text,
    video_codec text,
    video_3d text,
    video_modifier text,
    release_group text,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    tsv tsvector,
    seeders integer,
    leechers integer,
    published_at timestamp with time zone DEFAULT '1999-01-01 00:00:00+00'::timestamp with time zone NOT NULL,
    size bigint DEFAULT 0 NOT NULL,
    files_count integer,
    CONSTRAINT torrent_contents_check CHECK (((content_type IS NOT NULL) OR (content_id IS NULL))),
    CONSTRAINT torrent_contents_check1 CHECK (((content_source IS NULL) OR (content_id IS NOT NULL)))
);


ALTER TABLE public.torrent_contents OWNER TO bitmagnet;

--
-- Name: torrent_files; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.torrent_files (
    info_hash bytea NOT NULL,
    index integer NOT NULL,
    path text NOT NULL,
    extension text GENERATED ALWAYS AS ("substring"(lower(path), '[^/.]\.([a-z0-9]+)$'::text)) STORED,
    size bigint NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


ALTER TABLE public.torrent_files OWNER TO bitmagnet;

--
-- Name: torrent_hints; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.torrent_hints (
    info_hash bytea NOT NULL,
    content_type text NOT NULL,
    content_source text,
    content_id text,
    title text,
    release_year integer,
    languages jsonb,
    episodes jsonb,
    video_resolution text,
    video_source text,
    video_codec text,
    video_3d text,
    video_modifier text,
    release_group text,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    CONSTRAINT torrent_hints_check CHECK (((content_source IS NULL) OR (content_id IS NOT NULL)))
);


ALTER TABLE public.torrent_hints OWNER TO bitmagnet;

--
-- Name: torrent_pieces; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.torrent_pieces (
    info_hash bytea NOT NULL,
    piece_length bigint NOT NULL,
    pieces bytea NOT NULL,
    created_at timestamp with time zone NOT NULL
);


ALTER TABLE public.torrent_pieces OWNER TO bitmagnet;

--
-- Name: torrent_sources; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.torrent_sources (
    key text NOT NULL,
    name text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


ALTER TABLE public.torrent_sources OWNER TO bitmagnet;

--
-- Name: torrent_tags; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.torrent_tags (
    info_hash bytea NOT NULL,
    name text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    CONSTRAINT torrent_tags_name_check CHECK ((name ~ '^[a-z0-9]+(-[a-z0-9]+)*$'::text))
);


ALTER TABLE public.torrent_tags OWNER TO bitmagnet;

--
-- Name: torrents; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.torrents (
    info_hash bytea NOT NULL,
    name text NOT NULL,
    size bigint NOT NULL,
    private boolean NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL,
    files_status public."FilesStatus" DEFAULT 'no_info'::public."FilesStatus" NOT NULL,
    extension text GENERATED ALWAYS AS (
CASE
    WHEN (files_status = 'single'::public."FilesStatus") THEN "substring"(lower(name), '[^/.]\.([a-z0-9]+)$'::text)
    ELSE NULL::text
END) STORED,
    files_count integer
);


ALTER TABLE public.torrents OWNER TO bitmagnet;

--
-- Name: torrents_torrent_sources; Type: TABLE; Schema: public; Owner: bitmagnet
--

CREATE TABLE public.torrents_torrent_sources (
    source text NOT NULL,
    info_hash bytea NOT NULL,
    import_id text,
    seeders integer,
    leechers integer,
    published_at timestamp with time zone,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


ALTER TABLE public.torrents_torrent_sources OWNER TO bitmagnet;

--
-- Name: bloom_filters bloom_filters_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.bloom_filters
    ADD CONSTRAINT bloom_filters_pkey PRIMARY KEY (key);


--
-- Name: content_attributes content_attributes_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_attributes
    ADD CONSTRAINT content_attributes_pkey PRIMARY KEY (content_type, content_source, content_id, source, key);


--
-- Name: content_collections_content content_collections_content_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_collections_content
    ADD CONSTRAINT content_collections_content_pkey PRIMARY KEY (content_type, content_source, content_id, content_collection_type, content_collection_source, content_collection_id);


--
-- Name: content_collections content_collections_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_collections
    ADD CONSTRAINT content_collections_pkey PRIMARY KEY (type, source, id);


--
-- Name: content content_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content
    ADD CONSTRAINT content_pkey PRIMARY KEY (type, source, id);


--
-- Name: goose_db_version goose_db_version_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.goose_db_version
    ADD CONSTRAINT goose_db_version_pkey PRIMARY KEY (id);


--
-- Name: key_values key_values_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.key_values
    ADD CONSTRAINT key_values_pkey PRIMARY KEY (key);


--
-- Name: metadata_sources metadata_sources_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.metadata_sources
    ADD CONSTRAINT metadata_sources_pkey PRIMARY KEY (key);


--
-- Name: queue_jobs queue_jobs_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.queue_jobs
    ADD CONSTRAINT queue_jobs_pkey PRIMARY KEY (id);


--
-- Name: torrent_contents torrent_contents_info_hash_content_type_content_source_cont_key; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_contents
    ADD CONSTRAINT torrent_contents_info_hash_content_type_content_source_cont_key UNIQUE (info_hash, content_type, content_source, content_id);


--
-- Name: torrent_contents torrent_contents_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_contents
    ADD CONSTRAINT torrent_contents_pkey PRIMARY KEY (id);


--
-- Name: torrent_files torrent_files_info_hash_index_key; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_files
    ADD CONSTRAINT torrent_files_info_hash_index_key UNIQUE (info_hash, index);


--
-- Name: torrent_files torrent_files_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_files
    ADD CONSTRAINT torrent_files_pkey PRIMARY KEY (info_hash, path);


--
-- Name: torrent_hints torrent_hints_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_hints
    ADD CONSTRAINT torrent_hints_pkey PRIMARY KEY (info_hash);


--
-- Name: torrent_pieces torrent_pieces_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_pieces
    ADD CONSTRAINT torrent_pieces_pkey PRIMARY KEY (info_hash);


--
-- Name: torrent_sources torrent_sources_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_sources
    ADD CONSTRAINT torrent_sources_pkey PRIMARY KEY (key);


--
-- Name: torrent_tags torrent_tags_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_tags
    ADD CONSTRAINT torrent_tags_pkey PRIMARY KEY (info_hash, name);


--
-- Name: torrents torrents_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrents
    ADD CONSTRAINT torrents_pkey PRIMARY KEY (info_hash);


--
-- Name: torrents_torrent_sources torrents_torrent_sources_pkey; Type: CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrents_torrent_sources
    ADD CONSTRAINT torrents_torrent_sources_pkey PRIMARY KEY (source, info_hash);


--
-- Name: content_adult_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_adult_idx ON public.content USING btree (adult);


--
-- Name: content_attributes_key_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_attributes_key_idx ON public.content_attributes USING btree (key);


--
-- Name: content_attributes_source_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_attributes_source_idx ON public.content_attributes USING btree (source);


--
-- Name: content_attributes_source_key_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_attributes_source_key_idx ON public.content_attributes USING btree (source, key);


--
-- Name: content_collections_content_content_collection_id_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_content_content_collection_id_idx ON public.content_collections_content USING btree (content_collection_id);


--
-- Name: content_collections_content_content_collection_source_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_content_content_collection_source_idx ON public.content_collections_content USING btree (content_collection_source);


--
-- Name: content_collections_content_content_collection_type_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_content_content_collection_type_idx ON public.content_collections_content USING btree (content_collection_type);


--
-- Name: content_collections_content_content_id_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_content_content_id_idx ON public.content_collections_content USING btree (content_id);


--
-- Name: content_collections_content_content_source_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_content_content_source_idx ON public.content_collections_content USING btree (content_source);


--
-- Name: content_collections_content_content_type_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_content_content_type_idx ON public.content_collections_content USING btree (content_type);


--
-- Name: content_collections_id_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_id_idx ON public.content_collections USING btree (id);


--
-- Name: content_collections_name_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_name_idx ON public.content_collections USING btree (name);


--
-- Name: content_collections_source_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_source_idx ON public.content_collections USING btree (source);


--
-- Name: content_collections_type_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_collections_type_idx ON public.content_collections USING btree (type);


--
-- Name: content_id_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_id_idx ON public.content USING btree (id);


--
-- Name: content_original_language_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_original_language_idx ON public.content USING btree (original_language);


--
-- Name: content_popularity_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_popularity_idx ON public.content USING btree (popularity);


--
-- Name: content_release_date_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_release_date_idx ON public.content USING btree (release_date);


--
-- Name: content_source_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_source_idx ON public.content USING btree (source);


--
-- Name: content_tsv_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_tsv_idx ON public.content USING gin (tsv);


--
-- Name: content_type_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX content_type_idx ON public.content USING btree (type);


--
-- Name: queue_jobs_fingerprint_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE UNIQUE INDEX queue_jobs_fingerprint_idx ON public.queue_jobs USING btree (fingerprint) WHERE (status = ANY (ARRAY['pending'::public.queue_job_status, 'retry'::public.queue_job_status]));


--
-- Name: queue_jobs_id_queue_status_priority_run_after_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX queue_jobs_id_queue_status_priority_run_after_idx ON public.queue_jobs USING btree (id, queue, status, priority, run_after);


--
-- Name: queue_jobs_queue_payload_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX queue_jobs_queue_payload_idx ON public.queue_jobs USING gin (queue, payload);


--
-- Name: queue_jobs_queue_status_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX queue_jobs_queue_status_idx ON public.queue_jobs USING btree (queue, status);


--
-- Name: torrent_contents_coalesce_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_coalesce_idx ON public.torrent_contents USING btree (COALESCE(files_count, 0));


--
-- Name: torrent_contents_content_id_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_content_id_idx ON public.torrent_contents USING btree (content_id);


--
-- Name: torrent_contents_content_source_content_id_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_content_source_content_id_idx ON public.torrent_contents USING btree (content_source, content_id);


--
-- Name: torrent_contents_content_source_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_content_source_idx ON public.torrent_contents USING btree (content_source);


--
-- Name: torrent_contents_content_type_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_content_type_idx ON public.torrent_contents USING btree (content_type);


--
-- Name: torrent_contents_content_type_languages_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_content_type_languages_idx ON public.torrent_contents USING gin (content_type, languages);


--
-- Name: torrent_contents_content_type_tsv_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_content_type_tsv_idx ON public.torrent_contents USING gin (content_type, tsv);


--
-- Name: torrent_contents_content_type_updated_at_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_content_type_updated_at_idx ON public.torrent_contents USING btree (content_type, updated_at);


--
-- Name: torrent_contents_episodes_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_episodes_idx ON public.torrent_contents USING btree (episodes);


--
-- Name: torrent_contents_leechers_coalesce_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_leechers_coalesce_idx ON public.torrent_contents USING btree (COALESCE(leechers, '-1'::integer));


--
-- Name: torrent_contents_leechers_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_leechers_idx ON public.torrent_contents USING btree (leechers);


--
-- Name: torrent_contents_published_at_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_published_at_idx ON public.torrent_contents USING btree (published_at);


--
-- Name: torrent_contents_release_group_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_release_group_idx ON public.torrent_contents USING btree (release_group);


--
-- Name: torrent_contents_seeders_coalesce_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_seeders_coalesce_idx ON public.torrent_contents USING btree (COALESCE(seeders, '-1'::integer));


--
-- Name: torrent_contents_seeders_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_seeders_idx ON public.torrent_contents USING btree (seeders);


--
-- Name: torrent_contents_size_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_size_idx ON public.torrent_contents USING btree (size);


--
-- Name: torrent_contents_updated_at_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_updated_at_idx ON public.torrent_contents USING btree (updated_at);


--
-- Name: torrent_contents_video_3d_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_video_3d_idx ON public.torrent_contents USING btree (video_3d);


--
-- Name: torrent_contents_video_codec_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_video_codec_idx ON public.torrent_contents USING btree (video_codec);


--
-- Name: torrent_contents_video_modifier_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_video_modifier_idx ON public.torrent_contents USING btree (video_modifier);


--
-- Name: torrent_contents_video_resolution_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_video_resolution_idx ON public.torrent_contents USING btree (video_resolution);


--
-- Name: torrent_contents_video_source_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_contents_video_source_idx ON public.torrent_contents USING btree (video_source);


--
-- Name: torrent_files_extension_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_files_extension_idx ON public.torrent_files USING btree (extension);


--
-- Name: torrent_files_size_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_files_size_idx ON public.torrent_files USING btree (size);


--
-- Name: torrent_tags_name_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_tags_name_idx ON public.torrent_tags USING btree (name);


--
-- Name: torrent_tags_name_idx1; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrent_tags_name_idx1 ON public.torrent_tags USING gist (name public.gist_trgm_ops);


--
-- Name: torrents_created_at_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_created_at_idx ON public.torrents USING btree (created_at);


--
-- Name: torrents_extension_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_extension_idx ON public.torrents USING btree (extension);


--
-- Name: torrents_files_status_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_files_status_idx ON public.torrents USING btree (files_status);


--
-- Name: torrents_name_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_name_idx ON public.torrents USING btree (name);


--
-- Name: torrents_size_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_size_idx ON public.torrents USING btree (size);


--
-- Name: torrents_torrent_sources_created_at_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_torrent_sources_created_at_idx ON public.torrents_torrent_sources USING btree (created_at);


--
-- Name: torrents_torrent_sources_import_id_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_torrent_sources_import_id_idx ON public.torrents_torrent_sources USING btree (import_id);


--
-- Name: torrents_torrent_sources_info_hash_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_torrent_sources_info_hash_idx ON public.torrents_torrent_sources USING btree (info_hash);


--
-- Name: torrents_torrent_sources_leechers_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_torrent_sources_leechers_idx ON public.torrents_torrent_sources USING btree (leechers);


--
-- Name: torrents_torrent_sources_seeders_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_torrent_sources_seeders_idx ON public.torrents_torrent_sources USING btree (seeders);


--
-- Name: torrents_torrent_sources_updated_at_idx; Type: INDEX; Schema: public; Owner: bitmagnet
--

CREATE INDEX torrents_torrent_sources_updated_at_idx ON public.torrents_torrent_sources USING btree (updated_at);


--
-- Name: queue_jobs queue_announce_job; Type: TRIGGER; Schema: public; Owner: bitmagnet
--

CREATE TRIGGER queue_announce_job AFTER INSERT ON public.queue_jobs FOR EACH ROW WHEN ((new.run_after <= new.created_at)) EXECUTE FUNCTION public.queue_announce_job();


--
-- Name: content_attributes content_attributes_content_source_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_attributes
    ADD CONSTRAINT content_attributes_content_source_fkey FOREIGN KEY (content_source) REFERENCES public.metadata_sources(key) ON DELETE CASCADE;


--
-- Name: content_attributes content_attributes_content_type_content_source_content_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_attributes
    ADD CONSTRAINT content_attributes_content_type_content_source_content_id_fkey FOREIGN KEY (content_type, content_source, content_id) REFERENCES public.content(type, source, id) ON DELETE CASCADE;


--
-- Name: content_attributes content_attributes_source_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_attributes
    ADD CONSTRAINT content_attributes_source_fkey FOREIGN KEY (source) REFERENCES public.metadata_sources(key) ON DELETE CASCADE;


--
-- Name: content_collections_content content_collections_content_content_collection_source_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_collections_content
    ADD CONSTRAINT content_collections_content_content_collection_source_fkey FOREIGN KEY (content_collection_source) REFERENCES public.metadata_sources(key) ON DELETE CASCADE;


--
-- Name: content_collections_content content_collections_content_content_collection_type_conten_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_collections_content
    ADD CONSTRAINT content_collections_content_content_collection_type_conten_fkey FOREIGN KEY (content_collection_type, content_collection_source, content_collection_id) REFERENCES public.content_collections(type, source, id) ON DELETE CASCADE;


--
-- Name: content_collections_content content_collections_content_content_source_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_collections_content
    ADD CONSTRAINT content_collections_content_content_source_fkey FOREIGN KEY (content_source) REFERENCES public.metadata_sources(key) ON DELETE CASCADE;


--
-- Name: content_collections_content content_collections_content_content_type_content_source_co_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_collections_content
    ADD CONSTRAINT content_collections_content_content_type_content_source_co_fkey FOREIGN KEY (content_type, content_source, content_id) REFERENCES public.content(type, source, id) ON DELETE CASCADE;


--
-- Name: content_collections content_collections_source_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content_collections
    ADD CONSTRAINT content_collections_source_fkey FOREIGN KEY (source) REFERENCES public.metadata_sources(key) ON DELETE CASCADE;


--
-- Name: content content_source_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.content
    ADD CONSTRAINT content_source_fkey FOREIGN KEY (source) REFERENCES public.metadata_sources(key) ON DELETE CASCADE;


--
-- Name: torrent_contents torrent_contents_content_source_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_contents
    ADD CONSTRAINT torrent_contents_content_source_fkey FOREIGN KEY (content_source) REFERENCES public.metadata_sources(key) ON DELETE CASCADE;


--
-- Name: torrent_contents torrent_contents_content_type_content_source_content_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_contents
    ADD CONSTRAINT torrent_contents_content_type_content_source_content_id_fkey FOREIGN KEY (content_type, content_source, content_id) REFERENCES public.content(type, source, id) ON DELETE CASCADE;


--
-- Name: torrent_contents torrent_contents_info_hash_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_contents
    ADD CONSTRAINT torrent_contents_info_hash_fkey FOREIGN KEY (info_hash) REFERENCES public.torrents(info_hash) ON DELETE CASCADE;


--
-- Name: torrent_files torrent_files_info_hash_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_files
    ADD CONSTRAINT torrent_files_info_hash_fkey FOREIGN KEY (info_hash) REFERENCES public.torrents(info_hash) ON DELETE CASCADE;


--
-- Name: torrent_hints torrent_hints_content_source_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_hints
    ADD CONSTRAINT torrent_hints_content_source_fkey FOREIGN KEY (content_source) REFERENCES public.metadata_sources(key) ON DELETE CASCADE;


--
-- Name: torrent_hints torrent_hints_info_hash_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_hints
    ADD CONSTRAINT torrent_hints_info_hash_fkey FOREIGN KEY (info_hash) REFERENCES public.torrents(info_hash) ON DELETE CASCADE;


--
-- Name: torrent_pieces torrent_pieces_info_hash_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_pieces
    ADD CONSTRAINT torrent_pieces_info_hash_fkey FOREIGN KEY (info_hash) REFERENCES public.torrents(info_hash) ON DELETE CASCADE;


--
-- Name: torrent_tags torrent_tags_info_hash_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrent_tags
    ADD CONSTRAINT torrent_tags_info_hash_fkey FOREIGN KEY (info_hash) REFERENCES public.torrents(info_hash) ON DELETE CASCADE;


--
-- Name: torrents_torrent_sources torrents_torrent_sources_info_hash_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrents_torrent_sources
    ADD CONSTRAINT torrents_torrent_sources_info_hash_fkey FOREIGN KEY (info_hash) REFERENCES public.torrents(info_hash) ON DELETE CASCADE;


--
-- Name: torrents_torrent_sources torrents_torrent_sources_source_fkey; Type: FK CONSTRAINT; Schema: public; Owner: bitmagnet
--

ALTER TABLE ONLY public.torrents_torrent_sources
    ADD CONSTRAINT torrents_torrent_sources_source_fkey FOREIGN KEY (source) REFERENCES public.torrent_sources(key) ON DELETE CASCADE;


--
-- PostgreSQL database dump complete
--

\unrestrict XMJUrka1f6rJVfPBNnh5Zg2labopFpQMz9EImBKgFkbVA3NL20Rbf7YjFu5zLSw


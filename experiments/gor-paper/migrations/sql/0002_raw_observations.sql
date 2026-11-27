-- Global Opportunity Radar V3 — 0002: raw HTTP observations (M1-02, fixed contract)
-- Identities:
--   http_observations.observation_id  — one received HTTP response (immutable facts + original bytes)
--   raw_events.event_id               — one market event (unique economic content)
--   observation_events                — many-to-many links (an observation may carry several events;
--                                       an event may appear in several observations)
--   observation_parse_events          — parse outcomes, versioned; PENDING = no parse event yet
-- Additive only; v1.1 tables are not redefined.

CREATE TABLE collector_runs (
  run_id UUID PRIMARY KEY,
  collector_version TEXT NOT NULL,
  code_revision TEXT NOT NULL,
  schema_revision TEXT NOT NULL,
  source TEXT NOT NULL,
  host TEXT NOT NULL,
  started_at TIMESTAMPTZ NOT NULL,
  config JSONB NOT NULL
);

-- immutable facts of a received response only (no parse status here)
CREATE TABLE http_observations (
  observation_id UUID PRIMARY KEY,
  run_id UUID NOT NULL REFERENCES collector_runs,
  seq INTEGER NOT NULL CHECK (seq >= 0),
  source TEXT NOT NULL, market_type TEXT NOT NULL, symbol TEXT NOT NULL,
  endpoint TEXT NOT NULL, request_url TEXT NOT NULL,
  http_status INTEGER NOT NULL,
  response_headers JSONB NOT NULL,             -- allow-listed safe headers only
  requested_at TIMESTAMPTZ NOT NULL,
  received_at TIMESTAMPTZ NOT NULL,            -- fixed by the collector at actual receipt
  latency_ms NUMERIC(12,3) NOT NULL,
  source_response_at TIMESTAMPTZ,              -- source envelope/response time; NEVER an event time
  raw_payload BYTEA NOT NULL,                  -- original received bytes, unmodified
  payload_sha256 CHAR(64) NOT NULL,
  payload_bytes INTEGER NOT NULL,
  collector_version TEXT NOT NULL,
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),   -- technical: DB write time
  CHECK (received_at >= requested_at),
  CHECK (payload_sha256 = encode(sha256(raw_payload), 'hex')),  -- hash verified by the DB at write
  CHECK (payload_bytes = octet_length(raw_payload)),
  UNIQUE (run_id, seq)
);
CREATE INDEX http_obs_received_ix ON http_observations (received_at);

CREATE TABLE observation_parse_events (
  parse_event_id UUID PRIMARY KEY,
  observation_id UUID NOT NULL REFERENCES http_observations,
  parser_version TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('VALID','INVALID','NO_EVENT')),
  parsed_at TIMESTAMPTZ NOT NULL,
  reason_codes TEXT[] NOT NULL DEFAULT '{}',
  event_count INTEGER NOT NULL DEFAULT 0 CHECK (event_count >= 0),
  CHECK ((status = 'VALID') = (event_count > 0)),
  CHECK (status = 'VALID' OR cardinality(reason_codes) > 0),
  UNIQUE (observation_id, parser_version)
);

ALTER TABLE raw_events
  ADD COLUMN available_at TIMESTAMPTZ,
  ADD COLUMN market_type TEXT,
  ADD COLUMN symbol TEXT,
  ADD COLUMN content_sha256 CHAR(64),
  ADD COLUMN first_observation_id UUID REFERENCES http_observations;

-- one market event per unique economic content
CREATE UNIQUE INDEX raw_event_content_ix ON raw_events (provider, event_kind, instrument_id, content_sha256)
  WHERE content_sha256 IS NOT NULL;

CREATE TABLE observation_events (
  observation_id UUID NOT NULL REFERENCES http_observations,
  event_id UUID NOT NULL REFERENCES raw_events,
  linked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),     -- technical
  PRIMARY KEY (observation_id, event_id)
);
CREATE INDEX observation_events_event_ix ON observation_events (event_id);

-- run completion is a separate append-only fact (collector_runs rows are immutable)
CREATE TABLE collector_run_results (
  run_id UUID PRIMARY KEY REFERENCES collector_runs,
  finished_at TIMESTAMPTZ NOT NULL,
  http_attempts INTEGER NOT NULL,
  http_observations INTEGER NOT NULL,
  parse_valid INTEGER NOT NULL,
  parse_invalid INTEGER NOT NULL,
  parse_no_event INTEGER NOT NULL,
  new_events INTEGER NOT NULL,
  repeat_links INTEGER NOT NULL,
  transport_failures INTEGER NOT NULL,
  db_write_failures INTEGER NOT NULL,
  technical_status TEXT NOT NULL CHECK (technical_status IN ('PASS','FAIL','BLOCKED')),
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  CHECK (http_observations = parse_valid + parse_invalid + parse_no_event),
  CHECK (http_attempts = http_observations + transport_failures)
);

-- raw_events time semantics
CREATE FUNCTION gor_raw_event_time_semantics() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE r TIMESTAMPTZ;
BEGIN
  IF NEW.available_at IS NULL THEN
    NEW.available_at := NEW.received_at;
  END IF;
  IF NEW.available_at < NEW.received_at THEN
    RAISE EXCEPTION 'AVAILABLE_BEFORE_RECEIVED: % < %', NEW.available_at, NEW.received_at
      USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.first_observation_id IS NOT NULL THEN
    SELECT received_at INTO r FROM http_observations WHERE observation_id = NEW.first_observation_id;
    IF NEW.received_at <> r THEN
      RAISE EXCEPTION 'EVENT_RECEIVED_AT_MUST_EQUAL_FIRST_OBSERVATION' USING ERRCODE = 'check_violation';
    END IF;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER raw_events_time_semantics BEFORE INSERT ON raw_events
  FOR EACH ROW EXECUTE FUNCTION gor_raw_event_time_semantics();

-- a link requires a VALID parse of that observation; the event's first observation must not be later
CREATE FUNCTION gor_observation_event_consistency() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE n INTEGER; first_recv TIMESTAMPTZ; this_recv TIMESTAMPTZ;
BEGIN
  SELECT count(*) INTO n FROM observation_parse_events
   WHERE observation_id = NEW.observation_id AND status = 'VALID';
  IF n = 0 THEN
    RAISE EXCEPTION 'LINK_REQUIRES_VALID_PARSE' USING ERRCODE = 'check_violation';
  END IF;
  SELECT o.received_at INTO first_recv FROM raw_events e JOIN http_observations o
    ON o.observation_id = e.first_observation_id WHERE e.event_id = NEW.event_id;
  SELECT received_at INTO this_recv FROM http_observations WHERE observation_id = NEW.observation_id;
  IF first_recv IS NOT NULL AND this_recv < first_recv THEN
    RAISE EXCEPTION 'LINK_BEFORE_FIRST_OBSERVATION' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER observation_events_consistency BEFORE INSERT ON observation_events
  FOR EACH ROW EXECUTE FUNCTION gor_observation_event_consistency();

-- append-only on the new tables
DO $$
DECLARE t TEXT;
BEGIN
  FOREACH t IN ARRAY ARRAY['collector_runs','collector_run_results','http_observations',
                           'observation_parse_events','observation_events']
  LOOP
    EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION gor_forbid_mutation()',
                   t || '_append_only', t);
    EXECUTE format('CREATE TRIGGER %I BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION gor_forbid_mutation()',
                   t || '_no_truncate', t);
  END LOOP;
END $$;

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'gor_app') THEN
    EXECUTE 'GRANT SELECT, INSERT ON collector_runs, collector_run_results, http_observations,
             observation_parse_events, observation_events TO gor_app';
  END IF;
END $$;

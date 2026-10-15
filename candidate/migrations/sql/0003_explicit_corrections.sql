-- CANDIDATE: run only in a fresh isolated database. Originals stay immutable.
DO $$ BEGIN
 IF EXISTS(SELECT 1 FROM raw_events WHERE supersedes_event_id IS NOT NULL) THEN
  RAISE EXCEPTION 'Existing corrections require an explicit provenance migration';
 END IF;
END $$;

-- Root events retain all original deduplication rules. Corrections use separate
-- operation identity and ancestry, so returning to root content is a new event.
DROP INDEX raw_dedupe_provider_ix;
CREATE UNIQUE INDEX raw_dedupe_provider_ix ON raw_events(provider,provider_event_id)
 WHERE provider_event_id IS NOT NULL AND supersedes_event_id IS NULL;
DROP INDEX raw_dedupe_hash_ix;
CREATE UNIQUE INDEX raw_dedupe_hash_ix ON raw_events(provider,event_kind,instrument_id,source_event_at,payload_sha256)
 NULLS NOT DISTINCT WHERE provider_event_id IS NULL AND supersedes_event_id IS NULL;
DROP INDEX raw_event_content_ix;
CREATE UNIQUE INDEX raw_event_content_ix ON raw_events(provider,event_kind,instrument_id,content_sha256)
 WHERE content_sha256 IS NOT NULL AND supersedes_event_id IS NULL;
CREATE UNIQUE INDEX raw_one_correction_successor_ix ON raw_events(supersedes_event_id)
 WHERE supersedes_event_id IS NOT NULL;
ALTER TABLE raw_events ADD CONSTRAINT raw_no_self_correction CHECK(event_id IS DISTINCT FROM supersedes_event_id);

CREATE TABLE raw_correction_assertions(
 event_id UUID PRIMARY KEY REFERENCES raw_events,
 authority TEXT NOT NULL CHECK(length(btrim(authority))>0),
 correction_key TEXT NOT NULL CHECK(length(btrim(correction_key)) BETWEEN 1 AND 200),
 observation_id UUID NOT NULL REFERENCES http_observations,
 request_sha256 CHAR(64) NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
 provenance JSONB NOT NULL CHECK(jsonb_typeof(provenance)='object'),
 UNIQUE(authority,correction_key)
);
CREATE TRIGGER raw_correction_assertions_append_only BEFORE UPDATE OR DELETE ON raw_correction_assertions
 FOR EACH ROW EXECUTE FUNCTION gor_forbid_mutation();
CREATE TRIGGER raw_correction_assertions_no_truncate BEFORE TRUNCATE ON raw_correction_assertions
 FOR EACH STATEMENT EXECUTE FUNCTION gor_forbid_mutation();

CREATE FUNCTION gor_correction_identity() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p raw_events;
BEGIN
 IF NEW.supersedes_event_id IS NULL THEN RETURN NEW; END IF;
 SELECT * INTO p FROM raw_events WHERE event_id=NEW.supersedes_event_id;
 IF NOT FOUND OR NEW.event_id=NEW.supersedes_event_id THEN RAISE EXCEPTION 'CORRECTION_PARENT_MISSING_OR_SELF'; END IF;
 IF (NEW.provider,NEW.instrument_id,NEW.event_kind,NEW.market_type,NEW.symbol)
  IS DISTINCT FROM (p.provider,p.instrument_id,p.event_kind,p.market_type,p.symbol) THEN
  RAISE EXCEPTION 'CORRECTION_IDENTITY_MISMATCH';
 END IF;
 IF NEW.event_kind NOT IN ('quote','kline') OR NEW.available_at IS NULL OR NEW.available_at<p.available_at OR NEW.received_at<p.received_at THEN
  RAISE EXCEPTION 'CORRECTION_KIND_OR_TIME_INVALID';
 END IF;
 IF NEW.event_kind='kline' AND (NEW.payload->>'interval',NEW.payload->'bar'->>0)
  IS DISTINCT FROM (p.payload->>'interval',p.payload->'bar'->>0) THEN RAISE EXCEPTION 'CORRECTION_BAR_MISMATCH'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER raw_correction_identity BEFORE INSERT ON raw_events FOR EACH ROW EXECUTE FUNCTION gor_correction_identity();

CREATE FUNCTION gor_correction_provenance_required() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE eid UUID; r raw_events;
BEGIN
 eid:=NEW.event_id;
 SELECT * INTO r FROM raw_events WHERE event_id=eid;
 IF r.supersedes_event_id IS NULL THEN
  IF TG_TABLE_NAME='raw_correction_assertions' THEN RAISE EXCEPTION 'ASSERTION_REQUIRES_CORRECTION'; END IF;
 ELSE
  IF NOT EXISTS(SELECT 1 FROM raw_correction_assertions a WHERE a.event_id=eid AND a.observation_id=r.first_observation_id)
   THEN RAISE EXCEPTION 'CORRECTION_REQUIRES_OBSERVATION_ASSERTION'; END IF;
 END IF;
 RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER raw_correction_provenance AFTER INSERT ON raw_events DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION gor_correction_provenance_required();
CREATE CONSTRAINT TRIGGER raw_assertion_consistency AFTER INSERT ON raw_correction_assertions DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION gor_correction_provenance_required();

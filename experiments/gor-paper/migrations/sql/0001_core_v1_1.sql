-- Global Opportunity Radar V3 — core schema v1.1 (CR-001)
-- IDs are supplied by the application (deterministic UUIDv5, spec §10.2).
-- The database never generates ids or business timestamps that enter canonical hashes.

-- ============================================================ tables
CREATE TABLE instruments (
  instrument_id UUID PRIMARY KEY,
  venue TEXT NOT NULL, symbol TEXT NOT NULL, instrument_type TEXT NOT NULL,
  base_asset TEXT, quote_asset TEXT,
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  UNIQUE (venue, symbol, instrument_type)
);

CREATE TABLE raw_events (
  event_id UUID PRIMARY KEY,
  provider TEXT NOT NULL, provider_event_id TEXT,
  instrument_id UUID REFERENCES instruments,
  source_event_at TIMESTAMPTZ, received_at TIMESTAMPTZ NOT NULL,
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),          -- technical; excluded from hashes
  event_kind TEXT NOT NULL CHECK (event_kind IN
    ('trade','quote','orderbook','kline','funding','mark_index','apy','tvl','listing','announcement','universe')),
  payload JSONB NOT NULL, payload_sha256 CHAR(64) NOT NULL CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
  schema_version TEXT NOT NULL, collector_version TEXT NOT NULL,
  supersedes_event_id UUID REFERENCES raw_events
);
CREATE INDEX raw_available_ix ON raw_events (received_at, instrument_id);
CREATE UNIQUE INDEX raw_dedupe_provider_ix ON raw_events (provider, provider_event_id)
  WHERE provider_event_id IS NOT NULL;
CREATE UNIQUE INDEX raw_dedupe_hash_ix
  ON raw_events (provider, event_kind, instrument_id, source_event_at, payload_sha256)
  NULLS NOT DISTINCT
  WHERE provider_event_id IS NULL;

CREATE TABLE market_snapshots (
  snapshot_id UUID PRIMARY KEY,
  event_id UUID NOT NULL REFERENCES raw_events,
  instrument_id UUID NOT NULL REFERENCES instruments,
  kind TEXT NOT NULL CHECK (kind IN ('quote','orderbook','trade','funding','mark_index','apy','tvl')),
  available_at TIMESTAMPTZ NOT NULL, source_event_at TIMESTAMPTZ,
  bid NUMERIC(30,12), ask NUMERIC(30,12), bid_size NUMERIC(30,12), ask_size NUMERIC(30,12),
  last NUMERIC(30,12), volume_24h NUMERIC(30,12),
  depth JSONB, attributes JSONB NOT NULL DEFAULT '{}'::jsonb,
  quality_flags TEXT[] NOT NULL DEFAULT '{}',
  CHECK (bid IS NULL OR bid >= 0), CHECK (ask IS NULL OR ask >= 0),
  CHECK (bid IS NULL OR ask IS NULL OR bid <= ask)
);
CREATE INDEX snapshots_cutoff_ix ON market_snapshots (instrument_id, available_at);

CREATE TABLE klines (
  kline_id UUID PRIMARY KEY,
  event_id UUID NOT NULL REFERENCES raw_events,
  instrument_id UUID NOT NULL REFERENCES instruments,
  interval TEXT NOT NULL CHECK (interval IN ('1m','5m')),
  open_time TIMESTAMPTZ NOT NULL, close_time TIMESTAMPTZ NOT NULL,
  open NUMERIC(30,12) NOT NULL, high NUMERIC(30,12) NOT NULL,
  low NUMERIC(30,12) NOT NULL, close NUMERIC(30,12) NOT NULL,
  volume_base NUMERIC(30,12) NOT NULL, volume_quote NUMERIC(30,12) NOT NULL,
  trades INTEGER, available_at TIMESTAMPTZ NOT NULL,
  CHECK (close_time > open_time),
  CHECK (available_at >= close_time),
  CHECK (high >= low),
  UNIQUE (instrument_id, interval, open_time, event_id)
);

CREATE TABLE universe_snapshots (
  universe_snapshot_id UUID PRIMARY KEY,
  event_id UUID NOT NULL REFERENCES raw_events,
  venue TEXT NOT NULL, available_at TIMESTAMPTZ NOT NULL,
  member_count INTEGER NOT NULL CHECK (member_count >= 0),
  payload_sha256 CHAR(64) NOT NULL
);
CREATE TABLE universe_members (
  universe_snapshot_id UUID NOT NULL REFERENCES universe_snapshots,
  instrument_id UUID NOT NULL REFERENCES instruments,
  status TEXT NOT NULL CHECK (status IN ('TRADING','HALT','BREAK','DELISTED')),
  PRIMARY KEY (universe_snapshot_id, instrument_id)
);

CREATE TABLE fee_schedules (
  fee_schedule_id UUID PRIMARY KEY,
  venue TEXT NOT NULL, instrument_type TEXT NOT NULL, account_tier TEXT NOT NULL,
  maker_bps NUMERIC(10,4) NOT NULL, taker_bps NUMERIC(10,4) NOT NULL,
  withdrawal_fees JSONB NOT NULL DEFAULT '{}'::jsonb,
  effective_from TIMESTAMPTZ NOT NULL, effective_to TIMESTAMPTZ,
  source_ref TEXT NOT NULL, source_sha256 CHAR(64) NOT NULL,
  CHECK (effective_to IS NULL OR effective_to > effective_from)
);

CREATE TABLE detector_runs (
  run_id UUID PRIMARY KEY,
  detector_name TEXT NOT NULL, detector_version TEXT NOT NULL,
  config_hash CHAR(64) NOT NULL, code_revision TEXT NOT NULL,
  as_of TIMESTAMPTZ NOT NULL
);

CREATE TABLE signals (
  signal_id UUID PRIMARY KEY,
  run_id UUID NOT NULL REFERENCES detector_runs,
  instrument_id UUID NOT NULL REFERENCES instruments,
  observed_at TIMESTAMPTZ NOT NULL,
  eligibility TEXT NOT NULL CHECK (eligibility IN ('EXECUTABLE_CANDIDATE','DISCOVERY_ONLY')),
  score NUMERIC(8,4) NOT NULL, direction TEXT NOT NULL,
  features JSONB NOT NULL, input_event_ids UUID[] NOT NULL, rationale TEXT NOT NULL
);

CREATE TABLE signal_transitions (
  transition_id UUID PRIMARY KEY,
  signal_id UUID NOT NULL REFERENCES signals,
  at TIMESTAMPTZ NOT NULL,
  from_state TEXT,
  to_state TEXT NOT NULL CHECK (to_state IN
    ('NEW','VERIFYING','VERIFIED','REJECTED','UNVERIFIABLE','NOT_ELIGIBLE','ACTED','EXPIRED')),
  reason_codes TEXT[] NOT NULL DEFAULT '{}'
);

CREATE TABLE positions (
  position_id UUID PRIMARY KEY,
  opened_by_decision_id UUID NOT NULL,                    -- FK added after decisions (deferred)
  instrument_id UUID NOT NULL REFERENCES instruments,
  module TEXT NOT NULL CHECK (module IN ('spot'))
);

CREATE TABLE verifications (
  verification_id UUID PRIMARY KEY,
  signal_id UUID REFERENCES signals,
  position_id UUID REFERENCES positions DEFERRABLE INITIALLY DEFERRED,
  purpose TEXT NOT NULL CHECK (purpose IN ('ENTRY','EXIT')),
  evaluated_at TIMESTAMPTZ NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('PASS','FAIL','UNVERIFIABLE','STALE','NOT_ELIGIBLE')),
  entry_quote_snapshot_id UUID REFERENCES market_snapshots,
  exit_quote_snapshot_id UUID REFERENCES market_snapshots,
  liquidity_snapshot_id UUID REFERENCES market_snapshots,
  fee_schedule_id UUID REFERENCES fee_schedules,
  fee_model_version TEXT NOT NULL, risk_model_version TEXT NOT NULL,
  expected_cost_usd NUMERIC(30,12), worst_case_cost_usd NUMERIC(30,12),
  executable_notional_usd NUMERIC(30,12),
  reason_codes TEXT[] NOT NULL, assumptions JSONB NOT NULL DEFAULT '{}'::jsonb,
  CHECK (purpose <> 'ENTRY' OR signal_id IS NOT NULL),
  CHECK (purpose <> 'EXIT' OR position_id IS NOT NULL),
  CHECK (status <> 'PASS' OR (exit_quote_snapshot_id IS NOT NULL AND worst_case_cost_usd IS NOT NULL
                              AND fee_schedule_id IS NOT NULL))
);

CREATE TABLE decisions (
  decision_id UUID PRIMARY KEY,
  signal_id UUID REFERENCES signals,
  verification_id UUID NOT NULL REFERENCES verifications,
  position_id UUID REFERENCES positions DEFERRABLE INITIALLY DEFERRED,
  decided_at TIMESTAMPTZ NOT NULL,
  action TEXT NOT NULL CHECK (action IN ('ENTER','WAIT','REJECT','REDUCE','EXIT')),
  trigger TEXT NOT NULL CHECK (trigger IN ('SIGNAL','EXIT_RULE','RISK_LIMIT','FEED_UNRELIABLE','EXPIRY')),
  notional_usd NUMERIC(30,12) NOT NULL DEFAULT 0,
  margin_usd NUMERIC(30,12) NOT NULL DEFAULT 0,
  committed_capital_usd NUMERIC(30,12) NOT NULL DEFAULT 0,
  reserve_after_usd NUMERIC(30,12) NOT NULL,
  reduce_fraction NUMERIC(6,5),
  reason_codes TEXT[] NOT NULL, policy_version TEXT NOT NULL,
  CHECK (action NOT IN ('ENTER','REDUCE','EXIT') OR position_id IS NOT NULL),
  CHECK (action <> 'REDUCE' OR (reduce_fraction > 0 AND reduce_fraction < 1)),
  CHECK (action = 'REDUCE' OR reduce_fraction IS NULL),
  CHECK (action <> 'ENTER' OR signal_id IS NOT NULL),
  CHECK (margin_usd >= 0 AND notional_usd >= 0 AND committed_capital_usd >= 0 AND reserve_after_usd >= 0)
);
ALTER TABLE positions ADD CONSTRAINT positions_open_fk
  FOREIGN KEY (opened_by_decision_id) REFERENCES decisions (decision_id) DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE paper_orders (
  order_id UUID PRIMARY KEY,
  decision_id UUID NOT NULL REFERENCES decisions,
  instrument_id UUID NOT NULL REFERENCES instruments,
  side TEXT NOT NULL CHECK (side IN ('BUY','SELL')),
  order_type TEXT NOT NULL CHECK (order_type IN ('LIMIT','MARKETABLE_LIMIT')),
  limit_price NUMERIC(30,12) NOT NULL CHECK (limit_price > 0),
  requested_qty NUMERIC(30,12) NOT NULL CHECK (requested_qty > 0),
  placed_at TIMESTAMPTZ NOT NULL,
  latency_ms INTEGER NOT NULL CHECK (latency_ms >= 0),
  expires_at TIMESTAMPTZ NOT NULL,
  execution_model_version TEXT NOT NULL,
  CHECK (expires_at > placed_at)
);

CREATE TABLE order_events (
  order_event_id UUID PRIMARY KEY,
  order_id UUID NOT NULL REFERENCES paper_orders,
  at TIMESTAMPTZ NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('OPEN','PARTIAL','FILLED','NO_FILL','EXPIRED')),
  reason_codes TEXT[] NOT NULL DEFAULT '{}'
);

CREATE TABLE paper_fills (
  fill_id UUID PRIMARY KEY,
  order_id UUID NOT NULL REFERENCES paper_orders,
  quote_snapshot_id UUID NOT NULL REFERENCES market_snapshots,
  filled_at TIMESTAMPTZ NOT NULL,
  qty NUMERIC(30,12) NOT NULL CHECK (qty > 0),
  vwap_price NUMERIC(30,12) NOT NULL CHECK (vwap_price > 0),
  levels_consumed JSONB NOT NULL,
  fee_usd NUMERIC(30,12) NOT NULL CHECK (fee_usd >= 0),
  fee_schedule_id UUID NOT NULL REFERENCES fee_schedules,
  UNIQUE (order_id, quote_snapshot_id)                     -- at most one fill per order per snapshot
);

CREATE TABLE ledger_entries (
  entry_id UUID PRIMARY KEY,
  transaction_id UUID NOT NULL,
  posted_at TIMESTAMPTZ NOT NULL,
  account TEXT NOT NULL, currency TEXT NOT NULL,
  amount NUMERIC(30,12) NOT NULL CHECK (amount <> 0),
  source_ref TEXT NOT NULL
);
CREATE INDEX ledger_tx_ix ON ledger_entries (transaction_id, currency);

CREATE TABLE opportunity_audits (
  audit_id UUID PRIMARY KEY,
  instrument_id UUID NOT NULL REFERENCES instruments,
  audit_at TIMESTAMPTZ NOT NULL,
  window_start TIMESTAMPTZ NOT NULL, window_end TIMESTAMPTZ NOT NULL,
  detected BOOLEAN NOT NULL,
  discovery_signal_id UUID REFERENCES signals,
  audit_config_hash CHAR(64) NOT NULL, methodology_version TEXT NOT NULL,
  estimated_net_edge_usd NUMERIC(30,12),
  evidence JSONB NOT NULL,
  coverage_limitations TEXT[] NOT NULL DEFAULT '{}',
  CHECK (window_end > window_start)
);

-- ============================================================ guard: append-only
CREATE FUNCTION gor_forbid_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'APPEND_ONLY: % on % is forbidden', TG_OP, TG_TABLE_NAME
    USING ERRCODE = 'restrict_violation';
END $$;

CREATE FUNCTION gor_instruments_metadata_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    RAISE EXCEPTION 'APPEND_ONLY: DELETE on instruments is forbidden' USING ERRCODE = 'restrict_violation';
  END IF;
  IF (NEW.instrument_id, NEW.venue, NEW.symbol, NEW.instrument_type, NEW.base_asset, NEW.quote_asset)
     IS DISTINCT FROM
     (OLD.instrument_id, OLD.venue, OLD.symbol, OLD.instrument_type, OLD.base_asset, OLD.quote_asset) THEN
    RAISE EXCEPTION 'APPEND_ONLY: only instruments.metadata may change' USING ERRCODE = 'restrict_violation';
  END IF;
  RETURN NEW;
END $$;

CREATE TRIGGER instruments_guard BEFORE UPDATE OR DELETE ON instruments
  FOR EACH ROW EXECUTE FUNCTION gor_instruments_metadata_only();
CREATE TRIGGER instruments_no_truncate BEFORE TRUNCATE ON instruments
  FOR EACH STATEMENT EXECUTE FUNCTION gor_forbid_mutation();

DO $$
DECLARE t TEXT;
BEGIN
  FOREACH t IN ARRAY ARRAY[
    'raw_events','market_snapshots','klines','universe_snapshots','universe_members','fee_schedules',
    'detector_runs','signals','signal_transitions','positions','verifications','decisions',
    'paper_orders','order_events','paper_fills','ledger_entries','opportunity_audits']
  LOOP
    EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION gor_forbid_mutation()',
                   t || '_append_only', t);
    EXECUTE format('CREATE TRIGGER %I BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION gor_forbid_mutation()',
                   t || '_no_truncate', t);
  END LOOP;
END $$;

-- ============================================================ guard: balanced ledger (checked at commit)
CREATE FUNCTION gor_check_ledger_balance() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s NUMERIC;
BEGIN
  SELECT sum(amount) INTO s FROM ledger_entries
   WHERE transaction_id = NEW.transaction_id AND currency = NEW.currency;
  IF s <> 0 THEN
    RAISE EXCEPTION 'LEDGER_UNBALANCED: transaction % currency % sums to %', NEW.transaction_id, NEW.currency, s
      USING ERRCODE = 'check_violation';
  END IF;
  RETURN NULL;
END $$;

CREATE CONSTRAINT TRIGGER ledger_balanced AFTER INSERT ON ledger_entries
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION gor_check_ledger_balance();

-- ============================================================ guard: temporal admissibility (spec §10.4)
-- snapshot / kline must not be available before the raw event was received
CREATE FUNCTION gor_snapshot_admissibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE r TIMESTAMPTZ;
BEGIN
  SELECT received_at INTO r FROM raw_events WHERE event_id = NEW.event_id;
  IF NEW.available_at < r THEN
    RAISE EXCEPTION 'LEAK_SNAPSHOT_BEFORE_RECEIVED: available_at % < received_at %', NEW.available_at, r
      USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER market_snapshots_admissible BEFORE INSERT ON market_snapshots
  FOR EACH ROW EXECUTE FUNCTION gor_snapshot_admissibility();
CREATE TRIGGER klines_admissible BEFORE INSERT ON klines
  FOR EACH ROW EXECUTE FUNCTION gor_snapshot_admissibility();

-- signal inputs must be received no later than observed_at; detector run as_of must cover observed_at
CREATE FUNCTION gor_signal_admissibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE n INTEGER; a TIMESTAMPTZ;
BEGIN
  SELECT as_of INTO a FROM detector_runs WHERE run_id = NEW.run_id;
  IF NEW.observed_at > a THEN
    RAISE EXCEPTION 'LEAK_SIGNAL_AFTER_RUN_AS_OF' USING ERRCODE = 'check_violation';
  END IF;
  SELECT count(*) INTO n FROM raw_events
   WHERE event_id = ANY (NEW.input_event_ids) AND received_at > NEW.observed_at;
  IF n > 0 THEN
    RAISE EXCEPTION 'LEAK_SIGNAL_USES_FUTURE_DATA: % input event(s) received after observed_at', n
      USING ERRCODE = 'check_violation';
  END IF;
  SELECT count(*) INTO n FROM raw_events WHERE event_id = ANY (NEW.input_event_ids);
  IF n <> coalesce(array_length(NEW.input_event_ids, 1), 0) THEN
    RAISE EXCEPTION 'SIGNAL_UNKNOWN_INPUT_EVENT' USING ERRCODE = 'foreign_key_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER signals_admissible BEFORE INSERT ON signals
  FOR EACH ROW EXECUTE FUNCTION gor_signal_admissibility();

-- verification may only use data available at evaluated_at; DISCOVERY_ONLY can never PASS
CREATE FUNCTION gor_verification_admissibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE n INTEGER; s signals;
BEGIN
  IF NEW.signal_id IS NOT NULL THEN
    SELECT * INTO s FROM signals WHERE signal_id = NEW.signal_id;
    IF s.observed_at > NEW.evaluated_at THEN
      RAISE EXCEPTION 'LEAK_VERIFICATION_BEFORE_SIGNAL' USING ERRCODE = 'check_violation';
    END IF;
    IF s.eligibility = 'DISCOVERY_ONLY' AND NEW.status <> 'NOT_ELIGIBLE' THEN
      RAISE EXCEPTION 'DISCOVERY_ONLY_MUST_BE_NOT_ELIGIBLE' USING ERRCODE = 'check_violation';
    END IF;
  END IF;
  SELECT count(*) INTO n FROM market_snapshots
   WHERE snapshot_id IN (NEW.entry_quote_snapshot_id, NEW.exit_quote_snapshot_id, NEW.liquidity_snapshot_id)
     AND available_at > NEW.evaluated_at;
  IF n > 0 THEN
    RAISE EXCEPTION 'LEAK_VERIFICATION_USES_FUTURE_DATA' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER verifications_admissible BEFORE INSERT ON verifications
  FOR EACH ROW EXECUTE FUNCTION gor_verification_admissibility();

-- decision: inputs available at decided_at; actions that move capital require PASS of the right purpose
CREATE FUNCTION gor_decision_admissibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE v verifications; s signals; n INTEGER;
BEGIN
  SELECT * INTO v FROM verifications WHERE verification_id = NEW.verification_id;
  IF v.evaluated_at > NEW.decided_at THEN
    RAISE EXCEPTION 'LEAK_DECISION_BEFORE_VERIFICATION' USING ERRCODE = 'check_violation';
  END IF;
  SELECT count(*) INTO n FROM market_snapshots
   WHERE snapshot_id IN (v.entry_quote_snapshot_id, v.exit_quote_snapshot_id, v.liquidity_snapshot_id)
     AND available_at > NEW.decided_at;
  IF n > 0 THEN
    RAISE EXCEPTION 'LEAK_DECISION_USES_FUTURE_DATA' USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.action IN ('ENTER','REDUCE','EXIT') AND v.status <> 'PASS' THEN
    RAISE EXCEPTION 'ACTION_REQUIRES_PASS: % with verification status %', NEW.action, v.status
      USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.action = 'ENTER' THEN
    IF v.purpose <> 'ENTRY' OR v.signal_id IS DISTINCT FROM NEW.signal_id THEN
      RAISE EXCEPTION 'ENTER_REQUIRES_MATCHING_ENTRY_VERIFICATION' USING ERRCODE = 'check_violation';
    END IF;
    SELECT * INTO s FROM signals WHERE signal_id = NEW.signal_id;
    IF s.eligibility <> 'EXECUTABLE_CANDIDATE' THEN
      RAISE EXCEPTION 'ENTER_FORBIDDEN_FOR_DISCOVERY_ONLY' USING ERRCODE = 'check_violation';
    END IF;
  END IF;
  IF NEW.action IN ('REDUCE','EXIT') THEN
    IF v.purpose <> 'EXIT' OR v.position_id IS DISTINCT FROM NEW.position_id THEN
      RAISE EXCEPTION 'EXIT_REQUIRES_MATCHING_EXIT_VERIFICATION' USING ERRCODE = 'check_violation';
    END IF;
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER decisions_admissible BEFORE INSERT ON decisions
  FOR EACH ROW EXECUTE FUNCTION gor_decision_admissibility();

-- order: only for capital-moving decisions, never before the decision
CREATE FUNCTION gor_order_admissibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE d decisions;
BEGIN
  SELECT * INTO d FROM decisions WHERE decision_id = NEW.decision_id;
  IF d.action NOT IN ('ENTER','REDUCE','EXIT') THEN
    RAISE EXCEPTION 'ORDER_REQUIRES_CAPITAL_DECISION: %', d.action USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.placed_at < d.decided_at THEN
    RAISE EXCEPTION 'LEAK_ORDER_BEFORE_DECISION' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER paper_orders_admissible BEFORE INSERT ON paper_orders
  FOR EACH ROW EXECUTE FUNCTION gor_order_admissibility();

-- fill: next admissible quote only (spec §9.2 conditions 1-3, 5, 7-8 enforced here;
-- side/depth/participation (4, 6) are enforced by the fill model and verified by tests)
CREATE FUNCTION gor_fill_admissibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE o paper_orders; s market_snapshots; f fee_schedules; filled NUMERIC;
BEGIN
  SELECT * INTO o FROM paper_orders WHERE order_id = NEW.order_id;
  SELECT * INTO s FROM market_snapshots WHERE snapshot_id = NEW.quote_snapshot_id;
  SELECT * INTO f FROM fee_schedules WHERE fee_schedule_id = NEW.fee_schedule_id;
  IF s.instrument_id <> o.instrument_id THEN
    RAISE EXCEPTION 'FILL_INSTRUMENT_MISMATCH' USING ERRCODE = 'check_violation';
  END IF;
  IF s.kind <> 'orderbook' OR s.depth IS NULL THEN
    RAISE EXCEPTION 'FILL_REQUIRES_ORDERBOOK_DEPTH' USING ERRCODE = 'check_violation';
  END IF;
  IF s.available_at <= o.placed_at + make_interval(secs => o.latency_ms::double precision / 1000.0) THEN
    RAISE EXCEPTION 'LEAK_FILL_QUOTE_NOT_AFTER_PLACEMENT_PLUS_LATENCY' USING ERRCODE = 'check_violation';
  END IF;
  IF s.available_at > o.expires_at OR NEW.filled_at > o.expires_at THEN
    RAISE EXCEPTION 'FILL_AFTER_EXPIRY' USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.filled_at < s.available_at THEN
    RAISE EXCEPTION 'LEAK_FILL_BEFORE_QUOTE_AVAILABLE' USING ERRCODE = 'check_violation';
  END IF;
  IF (o.side = 'BUY' AND NEW.vwap_price > o.limit_price) OR (o.side = 'SELL' AND NEW.vwap_price < o.limit_price) THEN
    RAISE EXCEPTION 'FILL_VIOLATES_LIMIT' USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.filled_at < f.effective_from OR (f.effective_to IS NOT NULL AND NEW.filled_at >= f.effective_to) THEN
    RAISE EXCEPTION 'FEE_SCHEDULE_NOT_EFFECTIVE' USING ERRCODE = 'check_violation';
  END IF;
  SELECT coalesce(sum(qty), 0) INTO filled FROM paper_fills WHERE order_id = NEW.order_id;
  IF filled + NEW.qty > o.requested_qty THEN
    RAISE EXCEPTION 'FILL_EXCEEDS_ORDER_QTY' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER paper_fills_admissible BEFORE INSERT ON paper_fills
  FOR EACH ROW EXECUTE FUNCTION gor_fill_admissibility();

-- ============================================================ privileges
-- gor_app: INSERT/SELECT only; UPDATE only on instruments.metadata. No DELETE/TRUNCATE anywhere.
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'gor_app') THEN
    EXECUTE 'GRANT USAGE ON SCHEMA public TO gor_app';
    EXECUTE 'REVOKE ALL ON ALL TABLES IN SCHEMA public FROM gor_app';
    EXECUTE 'GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA public TO gor_app';
    EXECUTE 'GRANT UPDATE (metadata) ON instruments TO gor_app';
  END IF;
END $$;

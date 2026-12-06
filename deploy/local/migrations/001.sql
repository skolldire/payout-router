CREATE TABLE tenants (id text PRIMARY KEY);
CREATE TABLE balances (
    tenant text NOT NULL REFERENCES tenants,
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    available bigint NOT NULL CHECK (available >= 0),
    PRIMARY KEY (tenant, currency)
);
CREATE TABLE payout_batches (
    tenant text NOT NULL REFERENCES tenants,
    id text NOT NULL,
    total integer NOT NULL CHECK (total BETWEEN 1 AND 100),
    PRIMARY KEY (tenant, id)
);
CREATE TABLE payouts (
    tenant text NOT NULL,
    id text NOT NULL,
    batch_id text,
    currency text NOT NULL,
    amount bigint NOT NULL CHECK (amount BETWEEN 1 AND 1000000000000000),
    recipient text NOT NULL,
    reference text NOT NULL,
    state text NOT NULL DEFAULT 'queued' CHECK (state IN
        ('queued','dispatching','pending','unknown','succeeded','failed','manual_review')),
    version bigint NOT NULL DEFAULT 0 CHECK (version >= 0),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_until timestamptz,
    PRIMARY KEY (tenant, id),
    UNIQUE (tenant, id, currency),
    FOREIGN KEY (tenant, batch_id) REFERENCES payout_batches,
    FOREIGN KEY (tenant, currency) REFERENCES balances
);
CREATE INDEX payout_work ON payouts(state, available_at, tenant, id);
CREATE INDEX payout_batch_progress ON payouts(tenant, batch_id, state);
CREATE TABLE provider_requests (
    tenant text NOT NULL,
    payout_id text NOT NULL,
    provider text NOT NULL,
    provider_key text NOT NULL UNIQUE,
    fingerprint text NOT NULL,
    PRIMARY KEY (tenant, payout_id, provider),
    FOREIGN KEY (tenant, payout_id) REFERENCES payouts
);
CREATE TABLE attempts (
    tenant text NOT NULL,
    payout_id text NOT NULL,
    id bigint GENERATED ALWAYS AS IDENTITY,
    provider text NOT NULL,
    state text NOT NULL CHECK (state IN
        ('possibly_sent','not_executed','pending','unknown','rejected','succeeded')),
    evidence text,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant, payout_id, id),
    FOREIGN KEY (tenant, payout_id, provider) REFERENCES provider_requests
);
CREATE UNIQUE INDEX one_open_attempt ON attempts(tenant, payout_id)
    WHERE state IN ('possibly_sent','pending','unknown');
CREATE TABLE ledger_movements (
    tenant text NOT NULL,
    payout_id text NOT NULL,
    currency text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('reserve','settle','reverse')),
    phase text GENERATED ALWAYS AS (CASE WHEN kind='reserve' THEN 'reservation' ELSE 'resolution' END) STORED,
    PRIMARY KEY (tenant,payout_id,kind),
    UNIQUE (tenant,payout_id,phase),
    UNIQUE (tenant,payout_id,kind,currency),
    FOREIGN KEY (tenant,payout_id,currency) REFERENCES payouts(tenant,id,currency)
);
CREATE TABLE ledger_entries (
    tenant text NOT NULL,
    payout_id text NOT NULL,
    kind text NOT NULL,
    currency text NOT NULL,
    account text NOT NULL CHECK (account IN ('available','in_transit','paid')),
    amount bigint NOT NULL CHECK (amount BETWEEN -1000000000000000 AND 1000000000000000 AND amount<>0),
    PRIMARY KEY (tenant,payout_id,kind,account),
    FOREIGN KEY (tenant,payout_id,kind,currency) REFERENCES ledger_movements(tenant,payout_id,kind,currency)
);
CREATE FUNCTION enforce_ledger_balance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM ledger_entries
        WHERE tenant=NEW.tenant AND payout_id=NEW.payout_id AND kind=NEW.kind
        HAVING count(*)=2 AND sum(amount)=0
    ) THEN
        RAISE EXCEPTION 'unbalanced ledger movement' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER movement_balanced AFTER INSERT ON ledger_movements
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION enforce_ledger_balance();
CREATE CONSTRAINT TRIGGER entries_balanced AFTER INSERT ON ledger_entries
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION enforce_ledger_balance();
CREATE FUNCTION forbid_ledger_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger is append only' USING ERRCODE='23514';
END $$;
CREATE TRIGGER immutable_movements BEFORE UPDATE OR DELETE ON ledger_movements
    FOR EACH ROW EXECUTE FUNCTION forbid_ledger_mutation();
CREATE TRIGGER immutable_entries BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION forbid_ledger_mutation();

CREATE TABLE payout_projection (
    tenant text NOT NULL,
    payout_id text NOT NULL,
    version bigint NOT NULL,
    state text NOT NULL,
    PRIMARY KEY (tenant,payout_id),
    FOREIGN KEY (tenant,payout_id) REFERENCES payouts
);
CREATE TABLE idempotency_keys (
    scope_key BYTEA NOT NULL,
    request_key BYTEA NOT NULL,
    fingerprint BYTEA NOT NULL,
    state VARCHAR(16) NOT NULL CHECK (state IN ('in_progress', 'completed', 'uncertain')),
    version BIGINT NOT NULL CHECK (version > 0),
    owner_token VARCHAR(32) UNIQUE,
    response BYTEA,
    expires_us BIGINT NOT NULL,
    PRIMARY KEY (scope_key, request_key)
);
CREATE INDEX idempotency_keys_expiry ON idempotency_keys (state, expires_us);
CREATE TABLE outbox (
    event_id BYTEA NOT NULL PRIMARY KEY,
    topic BYTEA NOT NULL,
    event_key BYTEA NOT NULL,
    content_type BYTEA NOT NULL,
    sequence_num DECIMAL(20,0) NOT NULL,
    body BYTEA NOT NULL,
    headers BYTEA NOT NULL,
    state VARCHAR(16) NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'acked', 'parked')),
    attempt BIGINT NOT NULL DEFAULT 0,
    owner_token VARCHAR(32) UNIQUE,
    available_us BIGINT NOT NULL,
    lease_until_us BIGINT,
    terminal_us BIGINT,
    last_error VARCHAR(32)
);
CREATE INDEX outbox_pending ON outbox (state, available_us, event_id);
CREATE INDEX outbox_terminal ON outbox (state, terminal_us);
CREATE TABLE inbox (
    consumer_key BYTEA NOT NULL,
    event_key BYTEA NOT NULL,
    fingerprint BYTEA NOT NULL,
    owner_token VARCHAR(32) NOT NULL,
    expires_us BIGINT NOT NULL,
    PRIMARY KEY (consumer_key, event_key)
);
CREATE INDEX inbox_expiry ON inbox (expires_us);

CREATE TABLE local_rejections (
    tenant text NOT NULL,
    payout_id text NOT NULL,
    version bigint NOT NULL,
    provider text NOT NULL,
    PRIMARY KEY (tenant,payout_id,version,provider),
    FOREIGN KEY (tenant,payout_id) REFERENCES payouts
);

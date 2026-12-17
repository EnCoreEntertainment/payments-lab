-- 0001_init.up.sql
-- Initial schema of payments-lab.

CREATE TABLE accounts (
    id uuid PRIMARY KEY,
    owner_type text NOT NULL CHECK (owner_type IN ('merchant', 'customer')),
    owner_id text NOT NULL,
    kind text NOT NULL DEFAULT 'standard',
    currency char(3) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE payments (
    id uuid PRIMARY KEY,
    merchant_id uuid NOT NULL REFERENCES accounts(id),
    customer_id uuid NOT NULL REFERENCES accounts(id),
    amount_minor bigint NOT NULL,
    currency char(3) NOT NULL,
    status text NOT NULL CHECK (status IN (
        'authorized', 'captured', 'partially_refunded', 'refunded',
        'canceled', 'expired', 'failed'
    )),
    captured_minor bigint NOT NULL DEFAULT 0,
    refunded_minor bigint NOT NULL DEFAULT 0,
    fee_minor bigint NOT NULL DEFAULT 0,
    provider_ref text NOT NULL,
    description text NOT NULL DEFAULT '',
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT chk_amounts CHECK (
        amount_minor > 0
        AND captured_minor >= 0
        AND refunded_minor >= 0
        AND refunded_minor <= captured_minor
        AND captured_minor <= amount_minor
        AND fee_minor >= 0
    )
);

CREATE UNIQUE INDEX payments_provider_ref_idx ON payments (provider_ref);
CREATE INDEX payments_status_idx ON payments (status);

CREATE TABLE refunds (
    id uuid PRIMARY KEY,
    payment_id uuid NOT NULL REFERENCES payments(id),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    currency char(3) NOT NULL,
    status text NOT NULL CHECK (status IN ('succeeded')),
    idempotency_key text NOT NULL,
    external_ref text NOT NULL,
    reason text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (payment_id, idempotency_key)
);

CREATE UNIQUE INDEX refunds_external_ref_idx ON refunds (external_ref);
CREATE INDEX refunds_payment_id_idx ON refunds (payment_id);

CREATE TABLE ledger_accounts (
    id uuid PRIMARY KEY,
    code text NOT NULL,
    currency char(3) NOT NULL,
    type text NOT NULL CHECK (type IN ('asset', 'liability', 'revenue', 'equity', 'expense')),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (code, currency)
);

CREATE TABLE journal_transactions (
    id uuid PRIMARY KEY,
    payment_id uuid REFERENCES payments(id),
    kind text NOT NULL,
    idempotency_key text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX journal_transactions_payment_idx ON journal_transactions (payment_id);

CREATE TABLE journal_entries (
    id bigserial PRIMARY KEY,
    journal_id uuid NOT NULL REFERENCES journal_transactions(id),
    account_id uuid NOT NULL REFERENCES ledger_accounts(id),
    direction text NOT NULL CHECK (direction IN ('debit', 'credit')),
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    currency char(3) NOT NULL,
    payment_id uuid REFERENCES payments(id),
    idempotency_key text,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX journal_entries_journal_idx ON journal_entries (journal_id);
CREATE INDEX journal_entries_account_idx ON journal_entries (account_id);
CREATE INDEX journal_entries_payment_idx ON journal_entries (payment_id);

-- Append-only enforcement: corrections must be made with reversing entries.
CREATE FUNCTION forbid_journal_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'table % is append-only', TG_TABLE_NAME;
END;
$$;

CREATE TRIGGER journal_entries_immutable
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION forbid_journal_mutation();

CREATE TRIGGER journal_transactions_immutable
    BEFORE UPDATE OR DELETE ON journal_transactions
    FOR EACH ROW EXECUTE FUNCTION forbid_journal_mutation();

-- Deferred invariant: every journal must have debit total == credit total.
CREATE FUNCTION check_journal_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    v_debit numeric;
    v_credit numeric;
    v_count integer;
BEGIN
    SELECT
        COALESCE(SUM(amount_minor) FILTER (WHERE direction = 'debit'), 0),
        COALESCE(SUM(amount_minor) FILTER (WHERE direction = 'credit'), 0),
        COUNT(*)
    INTO v_debit, v_credit, v_count
    FROM journal_entries
    WHERE journal_id = NEW.journal_id;

    IF v_count < 2 OR v_debit <> v_credit OR v_debit = 0 THEN
        RAISE EXCEPTION 'journal % is unbalanced: debit=%, credit=%, entries=%',
            NEW.journal_id, v_debit, v_credit, v_count;
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER journal_entries_balanced
    AFTER INSERT ON journal_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION check_journal_balanced();

CREATE TABLE idempotency_keys (
    scope text NOT NULL,
    key text NOT NULL,
    request_hash text NOT NULL,
    status smallint NOT NULL DEFAULT 1 CHECK (status IN (1, 2)),
    response_status int,
    response_body jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (scope, key)
);

CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);

CREATE TABLE outbox (
    id bigserial PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    aggregate_type text NOT NULL,
    aggregate_id uuid NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error text,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    dead boolean NOT NULL DEFAULT false,
    dead_at timestamptz
);

CREATE INDEX outbox_unpublished_idx ON outbox (next_attempt_at) WHERE published_at IS NULL;
CREATE INDEX outbox_dead_idx ON outbox (dead_at) WHERE dead AND published_at IS NULL;

CREATE TABLE processed_events (
    event_id uuid NOT NULL,
    consumer text NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, consumer)
);

CREATE TABLE consumer_dlq (
    event_id uuid PRIMARY KEY,
    consumer text NOT NULL,
    event_type text NOT NULL,
    aggregate_id uuid,
    payload jsonb NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE reconciliation_batches (
    id uuid PRIMARY KEY,
    period_from date NOT NULL,
    period_to date NOT NULL,
    statement_file text NOT NULL,
    file_hash text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (period_from <= period_to)
);

CREATE TABLE reconciliation_items (
    id bigserial PRIMARY KEY,
    batch_id uuid NOT NULL REFERENCES reconciliation_batches(id) ON DELETE CASCADE,
    external_ref text,
    internal_id uuid,
    classification text NOT NULL CHECK (classification IN (
        'matched', 'amount_mismatch', 'missing_in_internal',
        'missing_in_provider', 'duplicate_in_statement', 'status_mismatch'
    )),
    amount_minor bigint NOT NULL DEFAULT 0,
    currency char(3) NOT NULL DEFAULT '',
    details jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX reconciliation_items_batch_class_idx ON reconciliation_items (batch_id, classification);

-- web3_boosters: Step 1 schema (ledger core + transactional outbox).
-- All money is int64 minor units; no floating-point columns anywhere.

CREATE TABLE IF NOT EXISTS tenants (
    id               TEXT PRIMARY KEY,
    slug             TEXT NOT NULL UNIQUE,
    default_currency TEXT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'ACTIVE',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS accounts (
    id              TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL REFERENCES tenants(id),
    owner_id        TEXT NOT NULL,
    wallet_class    TEXT NOT NULL CHECK (wallet_class IN ('REAL', 'BONUS')),
    currency        TEXT NOT NULL CHECK (currency ~ '^[A-Z0-9]{3,16}$'),
    balance_minor   BIGINT NOT NULL CHECK (balance_minor >= 0),
    version         BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, owner_id, wallet_class, currency)
);

CREATE INDEX IF NOT EXISTS idx_accounts_tenant ON accounts(tenant_id);

CREATE TABLE IF NOT EXISTS postings (
    id              TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL REFERENCES tenants(id),
    transaction_id  TEXT NOT NULL,
    account_id      TEXT NOT NULL REFERENCES accounts(id),
    wallet_class    TEXT NOT NULL CHECK (wallet_class IN ('REAL', 'BONUS')),
    currency        TEXT NOT NULL,
    amount_minor    BIGINT NOT NULL CHECK (amount_minor <> 0),
    reason          TEXT NOT NULL CHECK (reason IN (
                        'ROUND_STAKE', 'ROUND_PAYOUT', 'BOOSTER_COST',
                        'BOOSTER_PAYOUT', 'BONUS_EXPIRE', 'WITHDRAWAL')),
    idempotency_key TEXT NOT NULL,
    round_id        TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_withdrawal_real_only CHECK (reason <> 'WITHDRAWAL' OR wallet_class = 'REAL')
);

CREATE INDEX IF NOT EXISTS idx_postings_tenant_currency ON postings(tenant_id, currency);
CREATE INDEX IF NOT EXISTS idx_postings_round ON postings(tenant_id, round_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_postings_tx_account
    ON postings(tenant_id, transaction_id, account_id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    tenant_id       TEXT NOT NULL REFERENCES tenants(id),
    key             TEXT NOT NULL,
    transaction_id  TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, key),
    UNIQUE (tenant_id, transaction_id)
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id        TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL REFERENCES tenants(id),
    occurred_at     TIMESTAMPTZ NOT NULL,
    schema_version  INT NOT NULL,
    aggregate_type  TEXT NOT NULL,
    aggregate_id    TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox_events(occurred_at)
    WHERE published_at IS NULL;

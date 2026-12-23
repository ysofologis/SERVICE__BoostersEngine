-- web3_boosters: Step 2 schema (versioned catalog, campaigns, grants).
-- All monetary values are int64 minor units; ratios are integer basis points.

CREATE TABLE IF NOT EXISTS booster_definitions (
    id              TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL REFERENCES tenants(id),
    slug            TEXT NOT NULL,
    version         INT NOT NULL CHECK (version >= 1),
    type            TEXT NOT NULL CHECK (type IN (
                        'WIN_MULTIPLIER', 'CASHBACK', 'FREE_SPINS',
                        'POINTS_BOOST', 'WAGER_REBATE')),
    params          JSONB NOT NULL,
    eligibility     JSONB NOT NULL,
    stacking_group  TEXT NOT NULL DEFAULT '',
    priority        INT NOT NULL DEFAULT 0,
    cost_minor      BIGINT NOT NULL DEFAULT 0 CHECK (cost_minor >= 0),
    status          TEXT NOT NULL CHECK (status IN ('DRAFT', 'PUBLISHED', 'RETIRED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, slug, version)
);

CREATE INDEX IF NOT EXISTS idx_definitions_tenant ON booster_definitions(tenant_id);

CREATE TABLE IF NOT EXISTS players (
    tenant_id          TEXT NOT NULL REFERENCES tenants(id),
    external_player_id TEXT NOT NULL,
    vip_tier           INT NOT NULL DEFAULT 0 CHECK (vip_tier >= 0),
    country            TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, external_player_id)
);

CREATE TABLE IF NOT EXISTS campaigns (
    id              TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL REFERENCES tenants(id),
    name            TEXT NOT NULL,
    definition_ids  JSONB NOT NULL,
    targeting       JSONB NOT NULL,
    budget_minor    BIGINT NOT NULL CHECK (budget_minor > 0),
    spent_minor     BIGINT NOT NULL DEFAULT 0 CHECK (spent_minor >= 0),
    starts_at       TIMESTAMPTZ NOT NULL,
    ends_at         TIMESTAMPTZ NOT NULL,
    status          TEXT NOT NULL CHECK (status IN (
                        'DRAFT', 'ACTIVE', 'COMPLETED', 'BUDGET_EXHAUSTED', 'CANCELED')),
    version         BIGINT NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_campaign_spent_le_budget CHECK (spent_minor <= budget_minor),
    CONSTRAINT chk_campaign_window CHECK (ends_at > starts_at)
);

CREATE INDEX IF NOT EXISTS idx_campaigns_tenant ON campaigns(tenant_id);

CREATE TABLE IF NOT EXISTS booster_grants (
    id                 TEXT PRIMARY KEY,
    tenant_id          TEXT NOT NULL REFERENCES tenants(id),
    player_id          TEXT NOT NULL,
    definition_id      TEXT NOT NULL REFERENCES booster_definitions(id),
    definition_version INT NOT NULL CHECK (definition_version >= 1),
    campaign_id        TEXT NOT NULL REFERENCES campaigns(id),
    activation_key     TEXT NOT NULL,
    state              TEXT NOT NULL CHECK (state IN (
                           'PENDING', 'ACTIVE', 'EXHAUSTED', 'EXPIRED', 'CANCELED', 'REVOKED')),
    remaining_rounds   BIGINT NOT NULL CHECK (remaining_rounds >= 0),
    cap_minor          BIGINT NOT NULL CHECK (cap_minor >= 0),
    spent_minor        BIGINT NOT NULL DEFAULT 0 CHECK (spent_minor >= 0),
    expires_at         TIMESTAMPTZ NOT NULL,
    revoked_reason     TEXT,
    version            BIGINT NOT NULL DEFAULT 1,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    activated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_grant_spent_le_cap CHECK (spent_minor <= cap_minor),
    UNIQUE (tenant_id, activation_key)
);

CREATE INDEX IF NOT EXISTS idx_grants_tenant_player ON booster_grants(tenant_id, player_id);

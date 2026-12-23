-- web3_boosters: Step 5 ClickHouse analytical projections.
-- ClickHouse is a downstream projection only; PostgreSQL remains authoritative for money.

CREATE DATABASE IF NOT EXISTS boosters;

CREATE TABLE IF NOT EXISTS boosters.round_settlements (
    event_id                 String,
    tenant_id                String,
    occurred_at              DateTime64(3, 'UTC'),
    transaction_id           String,
    round_id                 String,
    player_id                String,
    game_id                  String,
    currency                 String,
    wallet_class             String,
    stake_minor              Int64,
    payout_minor             Int64,
    booster_adjustment_minor Int64,
    trace_hash               String,
    catalog_version          String
) ENGINE = ReplacingMergeTree(occurred_at)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (tenant_id, event_id);

CREATE TABLE IF NOT EXISTS boosters.booster_applications (
    event_id         String,
    tenant_id        String,
    occurred_at      DateTime64(3, 'UTC'),
    grant_id         String,
    round_id         String,
    definition_id    String,
    campaign_id      String,
    wallet_class     String,
    adjustment_minor Int64
) ENGINE = ReplacingMergeTree(occurred_at)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (tenant_id, event_id);

CREATE TABLE IF NOT EXISTS boosters.grants_issued (
    event_id       String,
    tenant_id      String,
    occurred_at    DateTime64(3, 'UTC'),
    grant_id       String,
    player_id      String,
    campaign_id    String,
    definition_id  String,
    cap_minor      Int64,
    rounds         Int64
) ENGINE = ReplacingMergeTree(occurred_at)
ORDER BY (tenant_id, event_id);

CREATE TABLE IF NOT EXISTS boosters.decision_events (
    event_id        String,
    tenant_id       String,
    occurred_at     DateTime64(3, 'UTC'),
    round_id        String,
    trace_hash      String,
    applied_count   UInt32,
    skipped_reasons Array(String)
) ENGINE = ReplacingMergeTree(occurred_at)
ORDER BY (tenant_id, event_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS boosters.campaign_burn
ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (tenant_id, campaign_id, minute) AS
SELECT tenant_id, campaign_id, toStartOfMinute(occurred_at) AS minute,
       sum(cap_minor) AS reserved_minor, count() AS grants
FROM boosters.grants_issued
GROUP BY tenant_id, campaign_id, minute;

CREATE MATERIALIZED VIEW IF NOT EXISTS boosters.effective_rtp
ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (tenant_id, game_id, minute) AS
SELECT tenant_id, game_id, toStartOfMinute(occurred_at) AS minute,
       sum(stake_minor) AS stake_minor,
       sum(payout_minor + booster_adjustment_minor) AS returned_minor
FROM boosters.round_settlements
GROUP BY tenant_id, game_id, minute;

CREATE MATERIALIZED VIEW IF NOT EXISTS boosters.skip_reason_distribution
ENGINE = SummingMergeTree
ORDER BY (tenant_id, reason) AS
SELECT tenant_id, arrayJoin(skipped_reasons) AS reason, count() AS occurrences
FROM boosters.decision_events
GROUP BY tenant_id, reason;

CREATE TABLE IF NOT EXISTS boosters.reconciliation_snapshots (
    tenant_id            String,
    checked_at           DateTime64(3, 'UTC'),
    pg_rounds            UInt64,
    ch_rounds            UInt64,
    pg_stake_minor       Int64,
    ch_stake_minor       Int64,
    pg_adjustment_minor  Int64,
    ch_adjustment_minor  Int64,
    pg_grants            UInt64,
    ch_grants            UInt64,
    drift_minor          Int64,
    count_drift          Int64
) ENGINE = MergeTree
ORDER BY (tenant_id, checked_at);

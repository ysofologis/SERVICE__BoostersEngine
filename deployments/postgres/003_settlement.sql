-- web3_boosters: Step 4 schema (audit-grade decision traces).

CREATE TABLE IF NOT EXISTS decision_traces (
    tenant_id        TEXT NOT NULL REFERENCES tenants(id),
    round_id         TEXT NOT NULL,
    catalog_version  TEXT NOT NULL,
    trace_hash       TEXT NOT NULL,
    decision_json    JSONB NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, round_id)
);

CREATE INDEX IF NOT EXISTS idx_decision_traces_tenant ON decision_traces(tenant_id, created_at);

-- Settlement transactions legitimately post multiple entries to the same
-- account in a single transaction (e.g. stake debit + payout credit + cashback
-- credit for the same player REAL wallet). The unique (tenant, transaction,
-- account) index from 001_init.sql rejected those postings on PostgreSQL.
DROP INDEX IF EXISTS idx_postings_tx_account;

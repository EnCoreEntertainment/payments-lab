-- 0001_init.down.sql

DROP TABLE IF EXISTS reconciliation_items;
DROP TABLE IF EXISTS reconciliation_batches;
DROP TABLE IF EXISTS consumer_dlq;
DROP TABLE IF EXISTS processed_events;
DROP TABLE IF EXISTS outbox;
DROP TABLE IF EXISTS idempotency_keys;
DROP TABLE IF EXISTS journal_entries;
DROP TABLE IF EXISTS journal_transactions;
DROP TABLE IF EXISTS ledger_accounts;
DROP TABLE IF EXISTS refunds;
DROP TABLE IF EXISTS payments;
DROP TABLE IF EXISTS accounts;
DROP FUNCTION IF EXISTS check_journal_balanced();
DROP FUNCTION IF EXISTS forbid_journal_mutation();

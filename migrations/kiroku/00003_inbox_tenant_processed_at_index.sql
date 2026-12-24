-- +goose NO TRANSACTION
-- +goose Up
SET lock_timeout = '5s';
SET statement_timeout = '30min';

-- The cleanup of the inbox deletes the old rows of one tenant. The index on processed_at alone made it read the rows of
-- every tenant, and nothing else reads it.
-- reason: goose runs this file outside a transaction
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS inbox_tenant_processed_at_idx;

-- reason: goose runs this file outside a transaction
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS inbox_tenant_processed_at_idx ON inbox (tenant_id, processed_at);

-- reason: goose runs this file outside a transaction
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS inbox_processed_at_idx;

RESET lock_timeout;
RESET statement_timeout;

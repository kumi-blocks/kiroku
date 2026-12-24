-- +goose NO TRANSACTION
-- +goose Up
SET lock_timeout = '5s';
SET statement_timeout = '30min';

-- The cleanup of the relay deletes the published messages of one tenant, the oldest first (kumi-store outbox schema).
-- reason: goose runs this file outside a transaction
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS outbox_published_idx;

-- reason: goose runs this file outside a transaction
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbox_published_idx ON outbox (tenant_id, published_at) WHERE published_at IS NOT NULL;

RESET lock_timeout;
RESET statement_timeout;

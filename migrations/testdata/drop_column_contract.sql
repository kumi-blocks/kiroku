-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- reason: contract of 00002_tenant_display_name; no running binary, nor the rollback one, reads tenants.legacy_name
-- squawk-ignore ban-drop-column
ALTER TABLE tenants DROP COLUMN legacy_name;

-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A customer sees that a Kumi operator acted, and by which id, never the name (ADR 27). Older facts left the name of the
-- operator in actor_labels, and the entries say who acted as one. The directory names the people of the platform again
-- in the trail of the platform.
--
-- The owner is held by row level security too, so it is lifted from this small table to find its tenants. The entries
-- stay under it, read one tenant at a time.
ALTER TABLE actor_labels NO FORCE ROW LEVEL SECURITY;

-- +goose StatementBegin
DO $$
DECLARE
    tenant uuid;
BEGIN
    FOR tenant IN SELECT DISTINCT tenant_id FROM actor_labels WHERE source = 'fact' LOOP
        PERFORM set_config('kumi.tenant_id', tenant::text, true);
        DELETE FROM actor_labels l
        WHERE l.tenant_id = tenant AND l.source = 'fact'
          AND EXISTS (SELECT 1 FROM entries e
                      WHERE e.tenant_id = tenant AND e.actor_id = l.actor_id AND e.source IN ('kanri', 'kagi')
                        AND e.details -> 'operator' ->> 'role' = 'kumi_operator');
    END LOOP;
    PERFORM set_config('kumi.tenant_id', '', true);
END
$$;
-- +goose StatementEnd

ALTER TABLE actor_labels FORCE ROW LEVEL SECURITY;

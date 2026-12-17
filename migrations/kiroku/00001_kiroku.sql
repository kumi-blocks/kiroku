-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The customer audit trail (ADR 23): one hash chain per tenant and kind, append only, partitioned by month of
-- recorded_at and shared by every tenant under row level security.
CREATE TABLE entries (
    id          uuid        NOT NULL,
    tenant_id   uuid        NOT NULL,
    chain       text        NOT NULL CHECK (chain IN ('change', 'access')),
    seq         bigint      NOT NULL CHECK (seq > 0),
    event_id    uuid        NOT NULL,
    source      text        NOT NULL CHECK (char_length(source) BETWEEN 1 AND 64),
    kind        text        NOT NULL CHECK (kind IN ('change', 'access')),
    action      text        NOT NULL CHECK (char_length(action) BETWEEN 1 AND 255),
    target_type text        NOT NULL DEFAULT '',
    target_id   text        NOT NULL DEFAULT '',
    actor_id    text        NOT NULL DEFAULT '',
    actor_type  text        NOT NULL DEFAULT '',
    result      text        NOT NULL CHECK (result IN ('success', 'failure')),
    error_code  text        NOT NULL DEFAULT '',
    client_ip   text        NOT NULL DEFAULT '',
    trace_id    text        NOT NULL DEFAULT '',
    occurred_at timestamptz NOT NULL,
    recorded_at timestamptz NOT NULL,
    details     jsonb       NOT NULL DEFAULT '{}',
    data_hash   text        NOT NULL CHECK (char_length(data_hash) = 64),
    prev_hash   text        NOT NULL CHECK (char_length(prev_hash) = 64),
    record_hash text        NOT NULL CHECK (char_length(record_hash) = 64),
    PRIMARY KEY (tenant_id, chain, seq, recorded_at)
) PARTITION BY RANGE (recorded_at);

CREATE INDEX entries_id_idx ON entries (tenant_id, id);

CREATE INDEX entries_time_idx ON entries (tenant_id, recorded_at, chain, seq);

CREATE INDEX entries_actor_idx ON entries (tenant_id, actor_id, recorded_at);

CREATE INDEX entries_target_idx ON entries (tenant_id, target_type, target_id, recorded_at);

CREATE INDEX entries_action_idx ON entries (tenant_id, action, recorded_at);

ALTER TABLE entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE entries FORCE ROW LEVEL SECURITY;
CREATE POLICY entries_tenant ON entries
    USING (tenant_id = NULLIF(current_setting('kumi.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('kumi.tenant_id', true), '')::uuid);

-- Only the purge function of the owner deletes, and only inside its own transaction; nothing ever updates or
-- truncates an entry.
-- +goose StatementBegin
CREATE FUNCTION refuse_entry_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' AND current_setting('kiroku.purge', true) = 'on' THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'kiroku: entries are append only, % refused', TG_OP USING ERRCODE = 'insufficient_privilege';
END
$$;
-- +goose StatementEnd

CREATE TRIGGER entries_append_only BEFORE UPDATE OR DELETE ON entries
    FOR EACH ROW EXECUTE FUNCTION refuse_entry_change();
CREATE TRIGGER entries_no_truncate BEFORE TRUNCATE ON entries
    FOR EACH STATEMENT EXECUTE FUNCTION refuse_entry_change();

-- One head per tenant and chain, locked by the ingest: seq follows the commit order without gaps (ADR 18).
CREATE TABLE chain_heads (
    tenant_id        uuid        NOT NULL,
    chain            text        NOT NULL CHECK (chain IN ('change', 'access')),
    last_seq         bigint      NOT NULL CHECK (last_seq >= 0),
    last_hash        text        NOT NULL,
    last_recorded_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, chain)
);

-- The last shape of each aggregate, outside the chain, to compute the next diff; personal fields only as HMAC.
CREATE TABLE target_states (
    tenant_id   uuid        NOT NULL,
    source      text        NOT NULL,
    target_type text        NOT NULL,
    target_id   text        NOT NULL,
    version     bigint      NOT NULL,
    field_values jsonb      NOT NULL DEFAULT '{}',
    personal    jsonb       NOT NULL DEFAULT '{}',
    salt        bytea       NOT NULL,
    updated_at  timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, source, target_type, target_id)
);

-- The erasable label of an actor (an email, a name), joined on read and never hashed.
CREATE TABLE actor_labels (
    tenant_id  uuid        NOT NULL,
    actor_id   text        NOT NULL,
    label      text        NOT NULL CHECK (char_length(label) <= 320),
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, actor_id)
);

CREATE TABLE settings (
    tenant_id       uuid        NOT NULL PRIMARY KEY,
    access_reads    text        NOT NULL CHECK (access_reads IN ('sensitive', 'all', 'none')),
    stream_kinds    text[]      NOT NULL DEFAULT '{}',
    change_hot_days bigint      NOT NULL CHECK (change_hot_days BETWEEN 30 AND 3650),
    access_hot_days bigint      NOT NULL CHECK (access_hot_days BETWEEN 1 AND 395),
    archive_years   bigint      NOT NULL CHECK (archive_years BETWEEN 1 AND 10),
    version         bigint      NOT NULL CHECK (version > 0),
    updated_at      timestamptz NOT NULL
);

CREATE TABLE checkpoints (
    id          uuid        NOT NULL,
    tenant_id   uuid        NOT NULL,
    chain       text        NOT NULL CHECK (chain IN ('change', 'access')),
    seq         bigint      NOT NULL,
    record_hash text        NOT NULL,
    at          timestamptz NOT NULL,
    kid         text        NOT NULL,
    signature   text        NOT NULL,
    created_at  timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id),
    CONSTRAINT checkpoints_day_key UNIQUE (tenant_id, chain, at)
);

CREATE INDEX checkpoints_seq_idx ON checkpoints (tenant_id, chain, seq);

CREATE TABLE archives (
    tenant_id    uuid        NOT NULL,
    chain        text        NOT NULL CHECK (chain IN ('change', 'access')),
    month        timestamptz NOT NULL,
    first_seq    bigint      NOT NULL,
    last_seq     bigint      NOT NULL CHECK (last_seq >= first_seq),
    first_hash   text        NOT NULL,
    last_hash    text        NOT NULL,
    entry_count  bigint      NOT NULL,
    object_key   text        NOT NULL,
    manifest_key text        NOT NULL,
    sha256       text        NOT NULL,
    created_at   timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, chain, month)
);

CREATE TABLE exports (
    id           uuid        NOT NULL,
    tenant_id    uuid        NOT NULL,
    format       text        NOT NULL CHECK (format IN ('csv', 'ndjson')),
    filters      jsonb       NOT NULL DEFAULT '{}',
    status       text        NOT NULL CHECK (status IN ('pending', 'ready', 'failed', 'expired')),
    object_key   text        NOT NULL DEFAULT '',
    size_bytes   bigint      NOT NULL DEFAULT 0,
    entry_count  bigint      NOT NULL DEFAULT 0,
    error        text        NOT NULL DEFAULT '',
    created_at   timestamptz NOT NULL,
    completed_at timestamptz,
    expires_at   timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE INDEX exports_pending_idx ON exports (tenant_id, created_at) WHERE status = 'pending';

CREATE TABLE inbox (
    tenant_id    uuid        NOT NULL,
    consumer     text        NOT NULL,
    event_id     uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, consumer, event_id)
);

CREATE INDEX inbox_processed_at_idx ON inbox (processed_at);

CREATE TABLE outbox (
    id                uuid        PRIMARY KEY,
    tenant_id         uuid        NOT NULL,
    aggregate_type    text        NOT NULL,
    aggregate_id      text        NOT NULL,
    aggregate_version bigint      NOT NULL,
    event_type        text        NOT NULL,
    topic             text        NOT NULL,
    headers           jsonb       NOT NULL DEFAULT '{}',
    payload           bytea       NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now(),
    published_at      timestamptz,
    -- reason: relay retry counter, bounded by the retry policy; the column is the kumi-store outbox schema as is
    -- squawk-ignore prefer-bigint-over-int
    attempts          integer     NOT NULL DEFAULT 0,
    last_error        text
);

CREATE INDEX outbox_pending_idx ON outbox (created_at) WHERE published_at IS NULL;

-- Fail closed (ADR 07, ADR 21): a transaction without a tenant sees and writes nothing.
-- +goose StatementBegin
DO $$
DECLARE
    target text;
    scoped constant text := 'tenant_id = NULLIF(current_setting(''kumi.tenant_id'', true), '''')::uuid';
BEGIN
    FOREACH target IN ARRAY ARRAY['chain_heads', 'target_states', 'actor_labels', 'settings', 'checkpoints', 'archives', 'exports', 'inbox', 'outbox']
    LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', target);
        EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', target);
        EXECUTE format('CREATE POLICY %I ON %I USING (%s) WITH CHECK (%s)', target || '_tenant', target, scoped, scoped);
    END LOOP;
END
$$;
-- +goose StatementEnd

-- ensure_entry_partitions creates the monthly partitions of entries from the month of p_from on, p_months of them.
-- Only the owner runs it: at migrate and from the retention worker.
-- +goose StatementBegin
CREATE FUNCTION ensure_entry_partitions(p_from timestamptz, p_months integer) RETURNS integer
LANGUAGE plpgsql SECURITY INVOKER SET search_path FROM CURRENT AS $$
DECLARE
    first_month timestamptz := date_trunc('month', p_from AT TIME ZONE 'UTC') AT TIME ZONE 'UTC';
    lower_bound timestamptz;
    upper_bound timestamptz;
    name        text;
    created     integer := 0;
BEGIN
    FOR i IN 0 .. p_months - 1 LOOP
        lower_bound := ((first_month AT TIME ZONE 'UTC') + make_interval(months => i)) AT TIME ZONE 'UTC';
        upper_bound := ((first_month AT TIME ZONE 'UTC') + make_interval(months => i + 1)) AT TIME ZONE 'UTC';
        name := 'entries_' || to_char(lower_bound AT TIME ZONE 'UTC', 'YYYY_MM');
        IF to_regclass(quote_ident(current_schema()) || '.' || quote_ident(name)) IS NULL THEN
            EXECUTE format('CREATE TABLE %I PARTITION OF entries FOR VALUES FROM (%L) TO (%L)', name, lower_bound, upper_bound);
            created := created + 1;
        END IF;
    END LOOP;
    RETURN created;
END
$$;
-- +goose StatementEnd

-- purge_entries deletes the expired entries of the tenant of the transaction (ADR 23 section 10): accesses older than
-- p_before, and changes older than p_before only when their month is archived. Only the owner runs it. It filters by
-- the tenant itself, since an owner that is a superuser is not held by row level security.
-- +goose StatementBegin
CREATE FUNCTION purge_entries(p_chain text, p_before timestamptz) RETURNS bigint
LANGUAGE plpgsql SECURITY INVOKER SET search_path FROM CURRENT AS $$
DECLARE
    tenant  uuid := NULLIF(current_setting('kumi.tenant_id', true), '')::uuid;
    deleted bigint;
BEGIN
    IF tenant IS NULL THEN
        RAISE EXCEPTION 'kiroku: purge_entries runs only for the tenant of the transaction';
    END IF;
    PERFORM set_config('kiroku.purge', 'on', true);
    IF p_chain = 'change' THEN
        DELETE FROM entries e
        WHERE e.tenant_id = tenant AND e.chain = 'change' AND e.recorded_at < p_before
          AND EXISTS (SELECT 1 FROM archives a
                      WHERE a.tenant_id = e.tenant_id AND a.chain = 'change' AND e.seq BETWEEN a.first_seq AND a.last_seq);
    ELSIF p_chain = 'access' THEN
        DELETE FROM entries e WHERE e.tenant_id = tenant AND e.chain = 'access' AND e.recorded_at < p_before;
    ELSE
        RAISE EXCEPTION 'kiroku: unknown chain %', p_chain;
    END IF;
    GET DIAGNOSTICS deleted = ROW_COUNT;
    PERFORM set_config('kiroku.purge', 'off', true);
    RETURN deleted;
END
$$;
-- +goose StatementEnd

REVOKE ALL ON FUNCTION ensure_entry_partitions(timestamptz, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION purge_entries(text, timestamptz) FROM PUBLIC;

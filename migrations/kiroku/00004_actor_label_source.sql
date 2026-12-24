-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- Where the name of an actor came from (ADR 27): an audit fact, the directory of the identity provider, which wins, or
-- a request to forget the actor, which is final and keeps the row without a name. source_at is when the directory
-- named the actor.
ALTER TABLE actor_labels
    ADD COLUMN source    text NOT NULL DEFAULT 'fact',
    ADD COLUMN source_at timestamptz;

ALTER TABLE actor_labels ADD CONSTRAINT actor_labels_source_check CHECK (
    (source = 'fact' AND source_at IS NULL)
    OR (source = 'directory' AND source_at IS NOT NULL)
    OR (source = 'forgotten' AND source_at IS NOT NULL AND label = '')
) NOT VALID;
